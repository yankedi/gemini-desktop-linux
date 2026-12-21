package main

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"gemini-connector/internal/proto"
)

func TestParseFlagsAndDefaults(t *testing.T) {
	opts, logFile, err := parseFlags([]string{
		"--session_pipe=/run/user/1000/custom.sock",
		"--parent_pid=1234",
		"--env=staging",
		"--state_dir=" + t.TempDir(),
		"--network_access=never",
		"--enable_network_access_allow_for_chat=true",
		"--enable_vm_coexistence=true",
		"--dev_sign_in=loopback",
		"--no_pause",
		"--session_routing_key=k1, k2",
		"--working_dir=/tmp/a,/tmp/b",
	}, nil)
	if logFile != nil {
		defer logFile.Close()
	}
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if opts.SessionPipe != "/run/user/1000/custom.sock" || opts.ParentPID != 1234 || opts.Env != "staging" {
		t.Fatalf("unexpected basic opts: %#v", opts)
	}
	if opts.NetworkPolicy != proto.NetworkAccessNever || !opts.EnableNetworkAccessAllowChat || !opts.EnableVMCoexistence {
		t.Fatalf("unexpected policy/capability opts: %#v", opts)
	}
	if opts.ToolLogDetail != "off" {
		t.Fatalf("default ToolLogDetail = %q, want %q", opts.ToolLogDetail, "off")
	}
	if len(opts.SessionRoutingKeys) != 2 || len(opts.WorkingDirs) != 2 {
		t.Fatalf("unexpected CSV parsing: keys=%v dirs=%v", opts.SessionRoutingKeys, opts.WorkingDirs)
	}

	for _, detail := range []string{"off", "names", "full"} {
		o, lf, err := parseFlags([]string{"--tool_log_detail=" + detail, "--state_dir=" + t.TempDir()}, nil)
		if lf != nil {
			lf.Close()
		}
		if err != nil || o.ToolLogDetail != detail {
			t.Fatalf("--tool_log_detail=%s -> (%q, %v)", detail, o.ToolLogDetail, err)
		}
	}
	if _, lf, err := parseFlags([]string{"--tool_log_detail=verbose", "--state_dir=" + t.TempDir()}, nil); err == nil {
		if lf != nil {
			lf.Close()
		}
		t.Fatal("expected invalid --tool_log_detail error")
	}
	if _, lf, err := parseFlags([]string{"--network_access=bogus", "--state_dir=" + t.TempDir()}, nil); err == nil {
		if lf != nil {
			lf.Close()
		}
		t.Fatal("expected invalid --network_access error")
	}
	if _, lf, err := parseFlags([]string{"--dev_sign_in=device", "--state_dir=" + t.TempDir()}, nil); err == nil {
		if lf != nil {
			lf.Close()
		}
		t.Fatal("expected invalid --dev_sign_in error")
	}
}

func TestRotatingFileWriterRotationAndMode(t *testing.T) {
	if defaultMaxLogBytes != 10*1024*1024 {
		t.Fatalf("defaultMaxLogBytes = %d, want 10 MiB", defaultMaxLogBytes)
	}
	dir := t.TempDir()
	logPath := filepath.Join(dir, "connector.log")
	w, err := newRotatingFileWriter(logPath, 64)
	if err != nil {
		t.Fatalf("newRotatingFileWriter: %v", err)
	}
	defer w.Close()

	chunk1 := bytes.Repeat([]byte("a"), 40)
	chunk2 := bytes.Repeat([]byte("b"), 40)
	chunk3 := bytes.Repeat([]byte("c"), 70) // single write > maxBytes

	if _, err := w.Write(chunk1); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	if _, err := w.Write(chunk2); err != nil {
		t.Fatalf("write 2: %v", err)
	}

	got1, err := os.ReadFile(logPath + ".1")
	if err != nil || !bytes.Equal(got1, chunk1) {
		t.Fatalf("backup after first rotation = (%q, %v), want %q", got1, err, chunk1)
	}
	gotCur, err := os.ReadFile(logPath)
	if err != nil || !bytes.Equal(gotCur, chunk2) {
		t.Fatalf("active after first rotation = (%q, %v), want %q", gotCur, err, chunk2)
	}
	info, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat active log: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("rotated file perm = %o, want 0600", perm)
	}

	// Single oversized write rotates twice (before write and after write).
	if _, err := w.Write(chunk3); err != nil {
		t.Fatalf("write 3: %v", err)
	}
	got1After, err := os.ReadFile(logPath + ".1")
	if err != nil || !bytes.Equal(got1After, chunk3) {
		t.Fatalf("backup after oversized write = (%d bytes, %v), want %d", len(got1After), err, len(chunk3))
	}
	gotCurAfter, err := os.ReadFile(logPath)
	if err != nil || len(gotCurAfter) != 0 {
		t.Fatalf("expected fresh empty active file after oversized rotation, got %d bytes (%v)", len(gotCurAfter), err)
	}
}

func TestRotatingFileWriterConcurrent(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "connector.log")
	w, err := newRotatingFileWriter(logPath, 256)
	if err != nil {
		t.Fatalf("newRotatingFileWriter: %v", err)
	}
	defer w.Close()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			line := bytes.Repeat([]byte{'0' + byte(id)}, 40)
			line = append(line, '\n')
			for range 25 {
				if _, err := w.Write(line); err != nil {
					t.Errorf("concurrent write failed: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	if _, err := os.Stat(logPath + ".1"); err != nil {
		t.Fatalf("expected rotated backup file: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := w.Write([]byte("after close")); err == nil {
		t.Fatal("expected error writing after Close")
	}
}

func TestLoggerDualWriteToStateDir(t *testing.T) {
	stateDir := t.TempDir()
	opts, logFile, err := parseFlags([]string{"--state_dir=" + stateDir}, nil)
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if logFile == nil {
		t.Fatal("expected non-nil rotating log closer")
	}
	opts.Logger.Print("dual-write-probe")
	_ = logFile.Close()

	raw, err := os.ReadFile(filepath.Join(stateDir, "connector.log"))
	if err != nil {
		t.Fatalf("read connector.log: %v", err)
	}
	if !bytes.Contains(raw, []byte("dual-write-probe")) {
		t.Fatalf("connector.log missing logged line: %q", raw)
	}
}

func TestToolLogDetailEnvOverrideAndPrecedence(t *testing.T) {
	t.Setenv("GEMINI_CONNECTOR_TOOL_LOG", "names")
	o1, lf1, err := parseFlags([]string{"--state_dir=" + t.TempDir()}, nil)
	if lf1 != nil {
		lf1.Close()
	}
	if err != nil || o1.ToolLogDetail != "names" {
		t.Fatalf("env override expected names, got (%q, %v)", o1.ToolLogDetail, err)
	}

	// Explicit CLI flag overrides env var.
	o2, lf2, err := parseFlags([]string{"--tool_log_detail=full", "--state_dir=" + t.TempDir()}, nil)
	if lf2 != nil {
		lf2.Close()
	}
	if err != nil || o2.ToolLogDetail != "full" {
		t.Fatalf("CLI flag must override env var, got (%q, %v)", o2.ToolLogDetail, err)
	}

	// Invalid env var falls back gracefully to "off" without failing startup.
	t.Setenv("GEMINI_CONNECTOR_TOOL_LOG", "bogus")
	o3, lf3, err := parseFlags([]string{"--state_dir=" + t.TempDir()}, nil)
	if lf3 != nil {
		lf3.Close()
	}
	if err != nil || o3.ToolLogDetail != "off" {
		t.Fatalf("invalid env var must fall back to off, got (%q, %v)", o3.ToolLogDetail, err)
	}
}

func TestStandbyFlagsAndEnvPrecedence(t *testing.T) {
	// Defaults.
	oDef, lfDef, err := parseFlags([]string{"--state_dir=" + t.TempDir()}, nil)
	if lfDef != nil {
		lfDef.Close()
	}
	if err != nil || oDef.StandbyMaxSessions != 3 || oDef.StandbyPollInterval != 10*time.Second {
		t.Fatalf("unexpected standby defaults: max=%d interval=%s err=%v", oDef.StandbyMaxSessions, oDef.StandbyPollInterval, err)
	}

	// Env overrides (including 0 -> -1 disable mapping).
	t.Setenv("GEMINI_CONNECTOR_STANDBY_SESSIONS", "0")
	t.Setenv("GEMINI_CONNECTOR_STANDBY_INTERVAL", "5s")
	oEnv, lfEnv, err := parseFlags([]string{"--state_dir=" + t.TempDir()}, nil)
	if lfEnv != nil {
		lfEnv.Close()
	}
	if err != nil || oEnv.StandbyMaxSessions != -1 || oEnv.StandbyPollInterval != 5*time.Second {
		t.Fatalf("unexpected standby env overrides: max=%d interval=%s err=%v", oEnv.StandbyMaxSessions, oEnv.StandbyPollInterval, err)
	}

	// CLI flags override env vars.
	oCLI, lfCLI, err := parseFlags([]string{"--standby_sessions=2", "--standby_poll_interval=15s", "--state_dir=" + t.TempDir()}, nil)
	if lfCLI != nil {
		lfCLI.Close()
	}
	if err != nil || oCLI.StandbyMaxSessions != 2 || oCLI.StandbyPollInterval != 15*time.Second {
		t.Fatalf("CLI flags must override env vars: max=%d interval=%s err=%v", oCLI.StandbyMaxSessions, oCLI.StandbyPollInterval, err)
	}

	// Invalid env vars fall back to defaults without failing startup.
	t.Setenv("GEMINI_CONNECTOR_STANDBY_SESSIONS", "-2")
	t.Setenv("GEMINI_CONNECTOR_STANDBY_INTERVAL", "0s")
	oBadEnv, lfBadEnv, err := parseFlags([]string{"--state_dir=" + t.TempDir()}, nil)
	if lfBadEnv != nil {
		lfBadEnv.Close()
	}
	if err != nil || oBadEnv.StandbyMaxSessions != 3 || oBadEnv.StandbyPollInterval != 10*time.Second {
		t.Fatalf("invalid env vars must fall back to defaults: max=%d interval=%s err=%v", oBadEnv.StandbyMaxSessions, oBadEnv.StandbyPollInterval, err)
	}

	// Invalid CLI flags are rejected.
	if _, lf, err := parseFlags([]string{"--standby_sessions=-1", "--state_dir=" + t.TempDir()}, nil); err == nil {
		if lf != nil {
			lf.Close()
		}
		t.Fatal("expected invalid --standby_sessions error")
	}
	if _, lf, err := parseFlags([]string{"--standby_poll_interval=0s", "--state_dir=" + t.TempDir()}, nil); err == nil {
		if lf != nil {
			lf.Close()
		}
		t.Fatal("expected invalid --standby_poll_interval error")
	}
}
