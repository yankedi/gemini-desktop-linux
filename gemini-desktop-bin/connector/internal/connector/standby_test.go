package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gemini-connector/internal/proto"
	"gemini-connector/internal/rpc"
	"gemini-connector/internal/tools"
)

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func startH2CRemoteServer(t *testing.T, handler http.HandlerFunc) (*rpc.Client, func()) {
	t.Helper()
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Protocols: p,
		Handler:   handler,
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	client, err := rpc.NewClient(rpc.ClientConfig{
		Endpoint:      ln.Addr().String(),
		Insecure:      true,
		TokenProvider: rpc.StaticTokenProvider("tok"),
	})
	if err != nil {
		_ = srv.Close()
		t.Fatal(err)
	}
	return client, func() {
		client.Close()
		_ = srv.Close()
	}
}

func readConnectKey(r *http.Request) (string, bool) {
	f, err := rpc.ReadFrame(r.Body)
	if err != nil {
		return "", false
	}
	var req proto.ExecuteRemoteToolsRequest
	if err := proto.Unmarshal(f, &req); err != nil || req.Connect == nil {
		return "", false
	}
	return req.Connect.SessionRoutingKey, true
}

func writeGRPCFrame(w http.ResponseWriter, msg *proto.ExecuteRemoteToolsResponse) {
	b, _ := proto.Marshal(msg)
	_ = rpc.WriteFrame(w, b)
	if fl, ok := w.(http.Flusher); ok {
		fl.Flush()
	}
}

func TestSessionManagerStandbyPollsNoActiveAndWakesOnRemoteTurn(t *testing.T) {
	var streamSeq atomic.Int32
	var toolRespCount atomic.Int32
	probeCh := make(chan int32, 32)
	wakeRemote := make(chan struct{}, 4)

	client, cleanup := startH2CRemoteServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != rpc.MethodExecuteRemote {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		key, ok := readConnectKey(r)
		if !ok || key != "chat-remote" {
			return
		}
		seq := streamSeq.Add(1)
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)

		// First stream is the local active turn; subsequent streams are standby probes unless wakeRemote fires.
		remoteTurn := seq == 1
		if !remoteTurn {
			select {
			case <-wakeRemote:
				remoteTurn = true
			default:
			}
		}
		probeCh <- seq
		if !remoteTurn {
			writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
				ConnectAck: &proto.RemoteToolConnectResponse{Connected: false},
			})
			w.Header().Set("Grpc-Status", "0")
			return
		}

		writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
			ConnectAck: &proto.RemoteToolConnectResponse{Connected: true},
		})
		if seq > 1 {
			writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
				ConversationID: "chat-remote",
				ToolCall: &proto.ClientFunctionCallArgs{
					FunctionCalls: []*proto.FunctionCall{{Name: "ListDir", ID: "c-remote"}},
				},
			})
			if _, err := rpc.ReadFrame(r.Body); err == nil {
				toolRespCount.Add(1)
			}
		}
		writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
			SessionComplete: &proto.RemoteToolSessionComplete{},
		})
		w.Header().Set("Grpc-Status", "0")
	})
	defer cleanup()

	var endMu sync.Mutex
	var ended []string
	endCh := make(chan string, 8)
	disp := tools.NewDispatcher(tools.Config{Logger: log.New(&bytes.Buffer{}, "", 0)})
	var logBuf bytes.Buffer
	sm := NewSessionManager(SessionManagerConfig{
		Opener:              client.ExecuteRemoteTools,
		DeviceID:            func() string { return "dev-standby" },
		AuthState:           func() (string, uint64, bool) { return "acct-1", 1, true },
		Dispatcher:          disp,
		RemoveGrace:         -1,
		StandbyMaxSessions:  3,
		StandbyPollInterval: 35 * time.Millisecond,
		OnSessionEnd: func(chatID string) {
			endMu.Lock()
			ended = append(ended, chatID)
			endMu.Unlock()
			endCh <- chatID
		},
		Logger: log.New(&logBuf, "", 0),
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		sm.Wait()
	}()

	// Local turn runs and completes.
	sm.SetDesired(ctx, []string{"chat-remote"})
	if got := <-probeCh; got != 1 {
		t.Fatalf("expected initial stream 1, got %d", got)
	}
	select {
	case id := <-endCh:
		if id != "chat-remote" {
			t.Fatalf("unexpected end id %q", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial turn end")
	}

	// Electron clears desired set after turn completion.
	sm.SetDesired(ctx, nil)

	// Wait for at least 2 idle standby ConnectAck:false probes.
	for range 2 {
		select {
		case <-probeCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for idle standby probe")
		}
	}

	// Idle probes must NOT latch sm.failed and must NOT emit OnSessionEnd.
	sm.mu.Lock()
	_, latched := sm.failed["chat-remote"]
	sm.mu.Unlock()
	if latched {
		t.Fatal("standby noActive probe must not latch sm.failed")
	}
	endMu.Lock()
	if len(ended) != 1 {
		endMu.Unlock()
		t.Fatalf("idle standby probes must not emit OnSessionEnd, got %v", ended)
	}
	endMu.Unlock()

	// Trigger two sequential remote turns via standby polling.
	for turn := 1; turn <= 2; turn++ {
		wakeRemote <- struct{}{}
		select {
		case id := <-endCh:
			if id != "chat-remote" {
				t.Fatalf("remote turn %d ended unexpected chat %q", turn, id)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for remote turn %d to complete", turn)
		}
	}

	if got := toolRespCount.Load(); got != 2 {
		t.Fatalf("toolRespCount = %d, want 2", got)
	}
	endMu.Lock()
	endTotal := len(ended)
	endMu.Unlock()
	if endTotal != 3 {
		t.Fatalf("expected 3 OnSessionEnd calls (1 local + 2 remote), got %d (%v)", endTotal, ended)
	}
}

func TestSessionManagerStandbyLRULimitAndPersistence(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "nested", "standby_sessions.json")
	sm := NewSessionManager(SessionManagerConfig{
		DeviceID:            func() string { return "dev-lru" },
		AuthState:           func() (string, uint64, bool) { return "acct-1", 1, true },
		StandbyMaxSessions:  3,
		StandbyPollInterval: time.Hour,
		StandbyStatePath:    statePath,
		Opener: func(ctx context.Context) (*rpc.Stream[*proto.ExecuteRemoteToolsRequest, proto.ExecuteRemoteToolsResponse, *proto.ExecuteRemoteToolsResponse], error) {
			return nil, errors.New("unused")
		},
		Logger: log.New(&bytes.Buffer{}, "", 0),
	})

	// Do not pass a live ctx so SetDesired only updates LRU state + disk.
	sm.SetDesired(nil, []string{"c1"})
	sm.SetDesired(nil, []string{"c2"})
	sm.SetDesired(nil, []string{"c3"})
	sm.SetDesired(nil, []string{"c4"}) // evicts c1
	sm.SetDesired(nil, []string{"c2"}) // promotes c2 to MRU: [c2, c4, c3]

	raw, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read standby state: %v", err)
	}
	info, err := os.Stat(statePath)
	if err != nil {
		t.Fatalf("stat standby state: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("standby state perm = %o, want 0600", perm)
	}
	var parsed standbyStateFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal standby state: %v", err)
	}
	want := []string{"c2", "c4", "c3"}
	if !slices.Equal(parsed.Accounts["acct-1"], want) {
		t.Fatalf("persisted keys = %v, want %v", parsed.Accounts["acct-1"], want)
	}

	// Reload in a fresh SessionManager and verify persisted keys probe on startup.
	probed := make(chan string, 8)
	client, cleanup := startH2CRemoteServer(t, func(w http.ResponseWriter, r *http.Request) {
		key, ok := readConnectKey(r)
		if !ok {
			return
		}
		probed <- key
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)
		writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
			ConnectAck: &proto.RemoteToolConnectResponse{Connected: false},
		})
		w.Header().Set("Grpc-Status", "0")
	})
	defer cleanup()

	sm2 := NewSessionManager(SessionManagerConfig{
		Opener:              client.ExecuteRemoteTools,
		DeviceID:            func() string { return "dev-lru" },
		AuthState:           func() (string, uint64, bool) { return "acct-1", 1, true },
		StandbyMaxSessions:  3,
		StandbyPollInterval: time.Hour,
		StandbyStatePath:    statePath,
		Logger:              log.New(&bytes.Buffer{}, "", 0),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		sm2.Wait()
	}()
	sm2.Reconcile(ctx)

	seen := make(map[string]bool)
	deadline := time.After(2 * time.Second)
	for len(seen) < 3 {
		select {
		case k := <-probed:
			seen[k] = true
		case <-deadline:
			t.Fatalf("timed out waiting for reloaded standby probes; got %v, want %v", seen, want)
		}
	}
	for _, k := range want {
		if !seen[k] {
			t.Fatalf("missing reloaded standby probe for %s (got %v)", k, seen)
		}
	}
}

func TestSessionManagerStandbyPromotionToDesiredNoDuplicate(t *testing.T) {
	t.Run("remotely active standby promotes without duplicate and hands off", func(t *testing.T) {
		var opens atomic.Int32
		connectedCh := make(chan int32, 4)
		complete1 := make(chan struct{})

		client, cleanup := startH2CRemoteServer(t, func(w http.ResponseWriter, r *http.Request) {
			if _, ok := readConnectKey(r); !ok {
				return
			}
			cur := opens.Add(1)
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Set("Trailer", "Grpc-Status")
			w.WriteHeader(http.StatusOK)
			writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
				ConnectAck: &proto.RemoteToolConnectResponse{Connected: true},
			})
			connectedCh <- cur
			if cur == 1 {
				<-complete1
				writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
					SessionComplete: &proto.RemoteToolSessionComplete{},
				})
				w.Header().Set("Grpc-Status", "0")
				return
			}
			<-r.Context().Done()
		})
		defer cleanup()

		statePath := filepath.Join(t.TempDir(), "standby.json")
		if err := os.WriteFile(statePath, []byte(`{"version":1,"accounts":{"acct-1":["chat-promo"]}}`), 0o600); err != nil {
			t.Fatal(err)
		}

		var endMu sync.Mutex
		var ended []string
		sm := NewSessionManager(SessionManagerConfig{
			Opener:              client.ExecuteRemoteTools,
			DeviceID:            func() string { return "dev-promo" },
			AuthState:           func() (string, uint64, bool) { return "acct-1", 1, true },
			RemoveGrace:         50 * time.Millisecond,
			StandbyMaxSessions:  3,
			StandbyPollInterval: time.Hour,
			StandbyStatePath:    statePath,
			OnSessionEnd: func(chatID string) {
				endMu.Lock()
				ended = append(ended, chatID)
				endMu.Unlock()
			},
			Logger: log.New(&bytes.Buffer{}, "", 0),
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer func() {
			cancel()
			sm.Wait()
		}()

		sm.Reconcile(ctx)
		if got := <-connectedCh; got != 1 {
			t.Fatalf("expected initial standby stream 1, got %d", got)
		}

		// Local SetDesired promotes the remotely active standby stream without opening a duplicate.
		sm.SetDesired(ctx, []string{"chat-promo"})
		time.Sleep(100 * time.Millisecond) // longer than RemoveGrace
		if got := opens.Load(); got != 1 {
			t.Fatalf("expected no duplicate stream on promotion, got opens=%d", got)
		}

		// Completing stream 1 must hand off cleanly to stream 2 without calling OnSessionEnd.
		close(complete1)
		select {
		case got := <-connectedCh:
			if got != 2 {
				t.Fatalf("expected handoff stream 2, got %d", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for handoff stream 2")
		}
		endMu.Lock()
		defer endMu.Unlock()
		if len(ended) != 0 {
			t.Fatalf("promotion handoff must not emit OnSessionEnd, got %v", ended)
		}
	})

	t.Run("in-flight idle standby probe promotes to fast desired retry on noActive", func(t *testing.T) {
		var opens atomic.Int32
		probeStarted := make(chan struct{}, 1)
		releaseProbe := make(chan struct{})
		retryCh := make(chan int32, 4)

		client, cleanup := startH2CRemoteServer(t, func(w http.ResponseWriter, r *http.Request) {
			if _, ok := readConnectKey(r); !ok {
				return
			}
			cur := opens.Add(1)
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Set("Trailer", "Grpc-Status")
			w.WriteHeader(http.StatusOK)
			if cur == 1 {
				probeStarted <- struct{}{}
				<-releaseProbe
				writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
					ConnectAck: &proto.RemoteToolConnectResponse{Connected: false},
				})
				w.Header().Set("Grpc-Status", "0")
				return
			}
			retryCh <- cur
			writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
				ConnectAck: &proto.RemoteToolConnectResponse{Connected: true},
			})
			<-r.Context().Done()
		})
		defer cleanup()

		statePath := filepath.Join(t.TempDir(), "standby.json")
		if err := os.WriteFile(statePath, []byte(`{"version":1,"accounts":{"acct-1":["chat-inflight"]}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		sm := NewSessionManager(SessionManagerConfig{
			Opener:              client.ExecuteRemoteTools,
			DeviceID:            func() string { return "dev-promo2" },
			AuthState:           func() (string, uint64, bool) { return "acct-1", 1, true },
			NoActiveRetries:     2,
			NoActiveRetryDelay:  20 * time.Millisecond,
			StandbyMaxSessions:  3,
			StandbyPollInterval: time.Hour,
			StandbyStatePath:    statePath,
			Logger:              log.New(&bytes.Buffer{}, "", 0),
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer func() {
			cancel()
			sm.Wait()
		}()

		sm.Reconcile(ctx)
		<-probeStarted

		// Promote while probe 1 is in-flight; when it receives ConnectAck:false, it must retry quickly.
		sm.SetDesired(ctx, []string{"chat-inflight"})
		close(releaseProbe)

		select {
		case got := <-retryCh:
			if got != 2 {
				t.Fatalf("expected fast retry stream 2, got %d", got)
			}
		case <-time.After(1 * time.Second):
			t.Fatal("timed out waiting for fast desired retry after in-flight probe returned noActive")
		}
	})
}

func TestSessionManagerStandbyAbortAccountClearsMemoryAndDisk(t *testing.T) {
	var acct1Opens atomic.Int32
	acct1Started := make(chan struct{}, 1)
	acct1Cancelled := make(chan struct{}, 1)

	client, cleanup := startH2CRemoteServer(t, func(w http.ResponseWriter, r *http.Request) {
		key, ok := readConnectKey(r)
		if !ok {
			return
		}
		if key == "chat-a1" {
			acct1Opens.Add(1)
			select {
			case acct1Started <- struct{}{}:
			default:
			}
			<-r.Context().Done()
			select {
			case acct1Cancelled <- struct{}{}:
			default:
			}
		}
	})
	defer cleanup()

	statePath := filepath.Join(t.TempDir(), "standby.json")
	if err := os.WriteFile(statePath, []byte(`{"version":1,"accounts":{"acct-1":["chat-a1"],"acct-2":["chat-a2"]}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	sm := NewSessionManager(SessionManagerConfig{
		Opener:              client.ExecuteRemoteTools,
		DeviceID:            func() string { return "dev-abort" },
		AuthState:           func() (string, uint64, bool) { return "acct-1", 1, true },
		StandbyMaxSessions:  3,
		StandbyPollInterval: 30 * time.Millisecond,
		StandbyStatePath:    statePath,
		Logger:              log.New(&bytes.Buffer{}, "", 0),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		sm.Wait()
	}()

	sm.Reconcile(ctx)
	select {
	case <-acct1Started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for acct-1 standby probe")
	}

	sm.AbortAccountAndWait("acct-1")
	select {
	case <-acct1Cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected acct-1 standby probe to be cancelled")
	}

	sm.Reconcile(ctx)
	time.Sleep(80 * time.Millisecond)
	if got := acct1Opens.Load(); got != 1 {
		t.Fatalf("acct-1 must not be probed after AbortAccountAndWait, got opens=%d", got)
	}

	raw, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read standby state: %v", err)
	}
	var parsed standbyStateFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal standby state: %v", err)
	}
	if _, has1 := parsed.Accounts["acct-1"]; has1 {
		t.Fatalf("expected acct-1 removed from disk, got %v", parsed.Accounts)
	}
	if !slices.Equal(parsed.Accounts["acct-2"], []string{"chat-a2"}) {
		t.Fatalf("expected acct-2 preserved on disk, got %v", parsed.Accounts)
	}
}

func TestSessionManagerStandbyTokenRefreshWhenExpired(t *testing.T) {
	probed := make(chan string, 8)
	client, cleanup := startH2CRemoteServer(t, func(w http.ResponseWriter, r *http.Request) {
		key, ok := readConnectKey(r)
		if !ok {
			return
		}
		probed <- key
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)
		writeGRPCFrame(w, &proto.ExecuteRemoteToolsResponse{
			ConnectAck: &proto.RemoteToolConnectResponse{Connected: false},
		})
		w.Header().Set("Grpc-Status", "0")
	})
	defer cleanup()

	var authMu sync.Mutex
	acctKey := "acct-1"
	acctSeq := uint64(1)
	tokenValid := false
	var needTok atomic.Int32

	statePath := filepath.Join(t.TempDir(), "standby.json")
	if err := os.WriteFile(statePath, []byte(`{"version":1,"accounts":{"acct-1":["chat-tok"]}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	sm := NewSessionManager(SessionManagerConfig{
		Opener:   client.ExecuteRemoteTools,
		DeviceID: func() string { return "dev-tok" },
		AuthState: func() (string, uint64, bool) {
			authMu.Lock()
			defer authMu.Unlock()
			return acctKey, acctSeq, tokenValid
		},
		OnNeedToken: func() {
			needTok.Add(1)
		},
		StandbyMaxSessions:  3,
		StandbyPollInterval: time.Hour,
		StandbyStatePath:    statePath,
		Logger:              log.New(&bytes.Buffer{}, "", 0),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		sm.Wait()
	}()

	// Expired token with empty desired + standby entry must trigger OnNeedToken and not probe yet.
	sm.Reconcile(ctx)
	if needTok.Load() < 1 {
		t.Fatal("expected OnNeedToken when standby entry is due and token is expired")
	}
	select {
	case k := <-probed:
		t.Fatalf("unexpected probe while token invalid: %s", k)
	case <-time.After(60 * time.Millisecond):
	}

	// Refreshed token resumes probing.
	authMu.Lock()
	tokenValid = true
	authMu.Unlock()
	sm.Reconcile(ctx)
	select {
	case k := <-probed:
		if k != "chat-tok" {
			t.Fatalf("unexpected probed key %q", k)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for standby probe after token refresh")
	}

	// Signed-out account (acctKey == "") must not trigger OnNeedToken or probe.
	needBefore := needTok.Load()
	authMu.Lock()
	acctKey = ""
	acctSeq++
	tokenValid = false
	sm.standby["acct-1"][0].nextProbeAt = time.Time{}
	authMu.Unlock()
	sm.Reconcile(ctx)
	time.Sleep(60 * time.Millisecond)
	if needTok.Load() != needBefore {
		t.Fatalf("signed-out account must not trigger OnNeedToken (%d -> %d)", needBefore, needTok.Load())
	}
	select {
	case k := <-probed:
		t.Fatalf("unexpected probe while signed out: %s", k)
	default:
	}
}

func TestSessionManagerStandbyErrorBackoffAndNetworkRecovery(t *testing.T) {
	var attempts atomic.Int32
	attemptCh := make(chan int32, 8)
	var endCount atomic.Int32
	var logBuf safeBuffer

	statePath := filepath.Join(t.TempDir(), "standby.json")
	if err := os.WriteFile(statePath, []byte(`{"version":1,"accounts":{"acct-1":["chat-err"]}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	sm := NewSessionManager(SessionManagerConfig{
		DeviceID:  func() string { return "dev-err" },
		AuthState: func() (string, uint64, bool) { return "acct-1", 1, true },
		Opener: func(ctx context.Context) (*rpc.Stream[*proto.ExecuteRemoteToolsRequest, proto.ExecuteRemoteToolsResponse, *proto.ExecuteRemoteToolsResponse], error) {
			cur := attempts.Add(1)
			attemptCh <- cur
			return nil, errors.New("dial failed")
		},
		OnSessionEnd: func(string) {
			endCount.Add(1)
		},
		StandbyMaxSessions:  3,
		StandbyPollInterval: 30 * time.Millisecond,
		StandbyStatePath:    statePath,
		Logger:              log.New(&logBuf, "", 0),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		sm.Wait()
	}()

	sm.Reconcile(ctx)
	if got := <-attemptCh; got != 1 {
		t.Fatalf("expected attempt 1, got %d", got)
	}

	// Wait past several normal poll intervals: error backoff (>=2s) must prevent tight looping.
	time.Sleep(150 * time.Millisecond)
	if got := attempts.Load(); got != 1 {
		t.Fatalf("expected error backoff to suppress immediate retry, got attempts=%d", got)
	}
	if got := endCount.Load(); got != 0 {
		t.Fatalf("standby probe error must not emit OnSessionEnd, got %d", got)
	}
	if !strings.Contains(logBuf.String(), "probe error") {
		t.Fatalf("expected probe error log, got: %s", logBuf.String())
	}

	// Network recovery via RetryFailed must reset standby backoff and probe immediately.
	sm.RetryFailed("env_change")
	select {
	case got := <-attemptCh:
		if got != 2 {
			t.Fatalf("expected immediate retry attempt 2, got %d", got)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for immediate standby retry after RetryFailed")
	}
}
