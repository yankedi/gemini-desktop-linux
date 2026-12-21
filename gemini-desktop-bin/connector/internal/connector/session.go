package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"gemini-connector/internal/proto"
	"gemini-connector/internal/rpc"
	"gemini-connector/internal/tools"
)

const (
	sessionRetryBase = 2 * time.Second
	sessionRetryMax  = 30 * time.Second

	defaultSessionRemoveGrace = 250 * time.Millisecond
	noActiveSessionRetryDelay = 350 * time.Millisecond
	maxNoActiveSessionRetries = 2
	maxToolBatchConcurrency   = 8

	defaultStandbyMaxSessions  = 3
	defaultStandbyPollInterval = 10 * time.Second
	standbyErrorRetryMax       = 60 * time.Second
	standbyStateVersion        = 1

	maxToolLogFieldBytes = 160
	maxToolLogTotalBytes = 512
)

// StreamOpener opens an ExecuteRemoteTools bidirectional stream.
type StreamOpener func(ctx context.Context) (*rpc.Stream[*proto.ExecuteRemoteToolsRequest, proto.ExecuteRemoteToolsResponse, *proto.ExecuteRemoteToolsResponse], error)

type standbyEntry struct {
	key         string
	nextProbeAt time.Time
	retryDelay  time.Duration
	idleLogged  bool
}

type standbyStateFile struct {
	Version  int                 `json:"version"`
	Accounts map[string][]string `json:"accounts"`
}

type managedSession struct {
	key      string
	acctKey  string
	acctSeq  uint64
	startGen uint64
	cancel   context.CancelFunc
	done     chan struct{}

	// Guarded by SessionManager.mu.
	skipEnd        bool
	ended          bool
	chatIDs        map[string]bool
	removeAfter    time.Time
	handoffPending bool
	standby        bool
	wasConnected   bool
}

// SessionManager supervises per-conversation ExecuteRemoteTools streams.
type SessionManager struct {
	opener             StreamOpener
	deviceID           func() string
	authState          func() (acctKey string, acctSeq uint64, valid bool)
	onAuthError        func()
	onNeedToken        func()
	onSessionEnd       func(chatID string)
	dispatcher         *tools.Dispatcher
	folders            *tools.FolderStore
	toolLogDetail      string
	removeGrace        time.Duration
	noActiveRetries    int
	noActiveRetryDelay time.Duration
	standbyMax         int
	standbyInterval    time.Duration
	standbyStatePath   string
	now                func() time.Time
	log                *log.Logger

	saveMu sync.Mutex

	mu              sync.Mutex
	rootCtx         context.Context
	desired         []string
	active          map[string]*managedSession
	failed          map[string]uint64
	keyGen          map[string]uint64
	generation      uint64
	graceTimer      *time.Timer
	graceDeadline   time.Time
	standby         map[string][]*standbyEntry
	standbyTimer    *time.Timer
	standbyDeadline time.Time
	wg              sync.WaitGroup
}

// SessionManagerConfig configures a SessionManager.
type SessionManagerConfig struct {
	Opener              StreamOpener
	DeviceID            func() string
	AuthState           func() (string, uint64, bool)
	OnAuthError         func()
	OnNeedToken         func()
	OnSessionEnd        func(chatID string)
	Dispatcher          *tools.Dispatcher
	Folders             *tools.FolderStore
	ToolLogDetail       string
	RemoveGrace         time.Duration
	NoActiveRetries     int
	NoActiveRetryDelay  time.Duration
	StandbyMaxSessions  int
	StandbyPollInterval time.Duration
	StandbyStatePath    string
	Now                 func() time.Time
	Logger              *log.Logger
}

// NewSessionManager constructs a SessionManager.
func NewSessionManager(cfg SessionManagerConfig) *SessionManager {
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	removeGrace := cfg.RemoveGrace
	if removeGrace == 0 {
		removeGrace = defaultSessionRemoveGrace
	} else if removeGrace < 0 {
		removeGrace = 0
	}
	noActiveRetries := cfg.NoActiveRetries
	if noActiveRetries == 0 {
		noActiveRetries = maxNoActiveSessionRetries
	} else if noActiveRetries < 0 {
		noActiveRetries = 0
	}
	noActiveRetryDelay := cfg.NoActiveRetryDelay
	if noActiveRetryDelay <= 0 {
		noActiveRetryDelay = noActiveSessionRetryDelay
	}
	standbyMax := cfg.StandbyMaxSessions
	standbyInterval := time.Duration(0)
	standbyStatePath := ""
	if standbyMax > 0 {
		standbyInterval = cfg.StandbyPollInterval
		if standbyInterval <= 0 {
			standbyInterval = defaultStandbyPollInterval
		}
		standbyStatePath = strings.TrimSpace(cfg.StandbyStatePath)
	} else {
		standbyMax = 0
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	sm := &SessionManager{
		opener:             cfg.Opener,
		deviceID:           cfg.DeviceID,
		authState:          cfg.AuthState,
		onAuthError:        cfg.OnAuthError,
		onNeedToken:        cfg.OnNeedToken,
		onSessionEnd:       cfg.OnSessionEnd,
		dispatcher:         cfg.Dispatcher,
		folders:            cfg.Folders,
		toolLogDetail:      normalizeToolLogDetail(cfg.ToolLogDetail),
		removeGrace:        removeGrace,
		noActiveRetries:    noActiveRetries,
		noActiveRetryDelay: noActiveRetryDelay,
		standbyMax:         standbyMax,
		standbyInterval:    standbyInterval,
		standbyStatePath:   standbyStatePath,
		now:                nowFn,
		log:                logger,
		active:             make(map[string]*managedSession),
		failed:             make(map[string]uint64),
		keyGen:             make(map[string]uint64),
		standby:            make(map[string][]*standbyEntry),
	}
	if sm.standbyMax > 0 && sm.standbyStatePath != "" {
		sm.loadStandbyState()
	}
	return sm
}

func normalizeToolLogDetail(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "names":
		return "names"
	case "full":
		return "full"
	default:
		return "off"
	}
}

// SetDesired updates the desired list of conversation routing keys and reconciles streams.
func (sm *SessionManager) SetDesired(ctx context.Context, keys []string) {
	acctKey := ""
	if sm.authState != nil {
		acctKey, _, _ = sm.authState()
	}
	now := sm.now()
	var standbySnap map[string][]string

	sm.mu.Lock()
	if ctx != nil && ctx.Err() == nil {
		sm.rootCtx = ctx
	}
	seen := make(map[string]bool, len(keys))
	clean := make([]string, 0, len(keys))
	for _, k := range keys {
		if k == "" || seen[k] {
			continue
		}
		seen[k] = true
		clean = append(clean, k)
	}
	prevSet := make(map[string]bool, len(sm.desired))
	for _, k := range sm.desired {
		prevSet[k] = true
	}
	sameSet := len(clean) > 0 && len(clean) == len(sm.desired)
	if sameSet {
		for _, k := range clean {
			if !prevSet[k] {
				sameSet = false
				break
			}
		}
	}
	sm.desired = clean
	sm.generation++
	if sameSet {
		for _, k := range clean {
			sm.keyGen[k] = sm.generation
			delete(sm.failed, k)
			if sess, ok := sm.active[k]; ok {
				sess.handoffPending = true
			}
		}
	} else {
		for _, k := range clean {
			if !prevSet[k] {
				sm.keyGen[k] = sm.generation
				delete(sm.failed, k)
			}
		}
		for k := range prevSet {
			if !seen[k] {
				delete(sm.failed, k)
				delete(sm.keyGen, k)
			}
		}
	}
	if sm.standbyMax > 0 && acctKey != "" {
		changed := false
		for i := len(clean) - 1; i >= 0; i-- {
			k := clean[i]
			if sameSet || !prevSet[k] {
				if sm.touchStandbyLocked(acctKey, k, now, true) {
					changed = true
				}
			}
		}
		for k := range prevSet {
			if !seen[k] {
				if entry := sm.findStandbyLocked(acctKey, k); entry != nil {
					entry.nextProbeAt = now.Add(sm.standbyInterval)
					entry.retryDelay = 0
					entry.idleLogged = false
				}
			}
		}
		for _, k := range clean {
			if sess, ok := sm.active[k]; ok && sess.standby {
				sess.standby = false
				sess.startGen = sm.keyGen[k]
				sess.handoffPending = true
				sm.log.Printf("[connector] Standby session %s promoted to active desired turn.", k)
			}
		}
		if changed {
			standbySnap = sm.snapshotStandbyLocked()
			sm.log.Printf("[connector] Standby sessions updated (%d): %v", len(sm.standby[acctKey]), sm.standbyKeysLocked(acctKey))
		}
	}
	rctx := sm.rootCtx
	sm.mu.Unlock()

	if standbySnap != nil {
		sm.saveStandbyState(standbySnap)
	}
	if rctx != nil && rctx.Err() == nil {
		sm.Reconcile(rctx)
	}
}

// ReconnectAll cancels all active ExecuteRemoteTools streams without ending their
// chat commands and immediately triggers reconciliation under the root context.
func (sm *SessionManager) ReconnectAll(reason string) {
	now := sm.now()
	sm.mu.Lock()
	count := len(sm.active)
	if count > 0 {
		sm.log.Printf("[connector] Reconnecting %d active session(s) (%s).", count, reason)
	}
	for key, sess := range sm.active {
		sess.skipEnd = true
		sess.cancel()
		delete(sm.active, key)
	}
	sm.scheduleGraceLocked(time.Time{}, time.Time{})
	sm.scheduleStandbyLocked(time.Time{}, time.Time{})
	for _, entries := range sm.standby {
		for _, entry := range entries {
			entry.retryDelay = 0
			entry.nextProbeAt = now
		}
	}
	// Clear terminal failure latches so active desired sessions can recover after env_change.
	clear(sm.failed)
	ctx := sm.rootCtx
	sm.mu.Unlock()

	if ctx != nil && ctx.Err() == nil {
		sm.Reconcile(ctx)
	}
}

// RetryFailed clears terminal failure latches so failed desired sessions can
// recover without tearing down currently healthy active streams.
func (sm *SessionManager) RetryFailed(reason string) {
	now := sm.now()
	sm.mu.Lock()
	count := len(sm.failed)
	standbyReset := 0
	for _, entries := range sm.standby {
		for _, entry := range entries {
			if entry.retryDelay > 0 {
				entry.retryDelay = 0
				entry.nextProbeAt = now
				standbyReset++
			}
		}
	}
	if count == 0 && standbyReset == 0 {
		sm.mu.Unlock()
		return
	}
	if count > 0 || standbyReset > 0 {
		sm.log.Printf("[connector] Retrying %d failed session(s) and %d backed-off standby session(s) (%s).", count, standbyReset, reason)
	}
	clear(sm.failed)
	ctx := sm.rootCtx
	sm.mu.Unlock()

	if ctx != nil && ctx.Err() == nil {
		sm.Reconcile(ctx)
	}
}

// Reconcile starts missing sessions and cancels removed or account-stale sessions.
func (sm *SessionManager) Reconcile(ctx context.Context) {
	if ctx == nil || ctx.Err() != nil {
		return
	}
	devID := ""
	if sm.deviceID != nil {
		devID = sm.deviceID()
	}
	acctKey, acctSeq, tokenValid := "", uint64(0), false
	if sm.authState != nil {
		acctKey, acctSeq, tokenValid = sm.authState()
	}

	now := sm.now()
	var earliestGrace time.Time
	var standbySnap map[string][]string

	sm.mu.Lock()
	sm.rootCtx = ctx
	desiredSet := make(map[string]bool, len(sm.desired))
	for _, k := range sm.desired {
		desiredSet[k] = true
	}

	var endedChatIDs []string
	for key, sess := range sm.active {
		hardDrop := devID == "" || acctKey == "" || sess.acctKey != acctKey || sess.acctSeq != acctSeq
		if hardDrop {
			sess.removeAfter = time.Time{}
			if sess.standby && !sess.wasConnected {
				sess.skipEnd = true
			}
			sess.cancel()
			delete(sm.active, key)
			endedChatIDs = append(endedChatIDs, sm.markEndedLocked(sess)...)
			continue
		}
		if desiredSet[key] {
			if sess.standby {
				if sm.isActivelyDesiredLocked(key) {
					sess.standby = false
					sess.startGen = sm.keyGen[key]
					sess.handoffPending = true
					sm.log.Printf("[connector] Standby session %s promoted to active desired turn.", key)
				}
				continue
			}
			if !sess.removeAfter.IsZero() {
				sm.log.Printf("[connector] Session %s preserved across adjacent turn.", key)
				sess.removeAfter = time.Time{}
				sess.handoffPending = true
			}
			continue
		}
		if sess.standby {
			continue
		}
		if sm.removeGrace <= 0 {
			sess.removeAfter = time.Time{}
			sess.cancel()
			delete(sm.active, key)
			if entry := sm.findStandbyLocked(sess.acctKey, key); entry != nil {
				entry.nextProbeAt = now.Add(sm.standbyInterval)
				entry.retryDelay = 0
				entry.idleLogged = false
			}
			endedChatIDs = append(endedChatIDs, sm.markEndedLocked(sess)...)
			continue
		}
		if sess.removeAfter.IsZero() {
			sess.removeAfter = now.Add(sm.removeGrace)
			sm.log.Printf("[connector] Session %s deferred removal for %s.", key, sm.removeGrace)
		}
		if !now.Before(sess.removeAfter) {
			sess.removeAfter = time.Time{}
			sess.cancel()
			delete(sm.active, key)
			if entry := sm.findStandbyLocked(sess.acctKey, key); entry != nil {
				entry.nextProbeAt = now.Add(sm.standbyInterval)
				entry.retryDelay = 0
				entry.idleLogged = false
			}
			endedChatIDs = append(endedChatIDs, sm.markEndedLocked(sess)...)
			continue
		}
		if earliestGrace.IsZero() || sess.removeAfter.Before(earliestGrace) {
			earliestGrace = sess.removeAfter
		}
	}
	sm.scheduleGraceLocked(now, earliestGrace)

	if sm.standbyMax > 0 && acctKey != "" {
		changed := false
		for i := len(sm.desired) - 1; i >= 0; i-- {
			if sm.ensureStandbyLocked(acctKey, sm.desired[i], now) {
				changed = true
			}
		}
		if changed {
			standbySnap = sm.snapshotStandbyLocked()
			sm.log.Printf("[connector] Standby sessions updated (%d): %v", len(sm.standby[acctKey]), sm.standbyKeysLocked(acctKey))
		}
	}

	if devID != "" && tokenValid && ctx.Err() == nil {
		for _, key := range sm.desired {
			if _, exists := sm.active[key]; exists {
				continue
			}
			curGen := sm.keyGen[key]
			if failedGen, hasFailed := sm.failed[key]; hasFailed && failedGen == curGen {
				continue
			}
			sessCtx, cancel := context.WithCancel(ctx)
			sess := &managedSession{
				key:      key,
				acctKey:  acctKey,
				acctSeq:  acctSeq,
				startGen: curGen,
				cancel:   cancel,
				done:     make(chan struct{}),
			}
			sm.active[key] = sess
			sm.wg.Add(1)
			go sm.runLoop(sessCtx, sess, devID)
		}
	}

	standbyNeedsToken := false
	if sm.standbyMax > 0 {
		var earliestStandby time.Time
		if devID != "" && acctKey != "" {
			for _, entry := range sm.standby[acctKey] {
				if _, exists := sm.active[entry.key]; exists {
					continue
				}
				if sm.isActivelyDesiredLocked(entry.key) {
					continue
				}
				if !now.Before(entry.nextProbeAt) {
					if tokenValid {
						if ctx.Err() == nil {
							sessCtx, cancel := context.WithCancel(ctx)
							sess := &managedSession{
								key:      entry.key,
								acctKey:  acctKey,
								acctSeq:  acctSeq,
								startGen: sm.keyGen[entry.key],
								cancel:   cancel,
								done:     make(chan struct{}),
								standby:  true,
							}
							sm.active[entry.key] = sess
							sm.wg.Add(1)
							go sm.runLoop(sessCtx, sess, devID)
						}
					} else {
						standbyNeedsToken = true
						retryWait := sm.standbyInterval
						if retryWait > time.Second {
							retryWait = time.Second
						}
						candidate := now.Add(retryWait)
						if earliestStandby.IsZero() || candidate.Before(earliestStandby) {
							earliestStandby = candidate
						}
					}
				} else {
					if earliestStandby.IsZero() || entry.nextProbeAt.Before(earliestStandby) {
						earliestStandby = entry.nextProbeAt
					}
				}
			}
		}
		sm.scheduleStandbyLocked(now, earliestStandby)
	}

	needToken := (len(sm.desired) > 0 || standbyNeedsToken) && devID != "" && !tokenValid
	if len(endedChatIDs) > 0 {
		sm.wg.Add(1)
	}
	sm.mu.Unlock()

	if standbySnap != nil {
		sm.saveStandbyState(standbySnap)
	}
	if needToken && sm.onNeedToken != nil {
		sm.onNeedToken()
	}
	if len(endedChatIDs) > 0 {
		defer sm.wg.Done()
		sm.notifySessionEnds(endedChatIDs)
	}
}

func (sm *SessionManager) scheduleGraceLocked(now, deadline time.Time) {
	if deadline.IsZero() {
		if sm.graceTimer != nil {
			sm.graceTimer.Stop()
			sm.graceTimer = nil
		}
		sm.graceDeadline = time.Time{}
		return
	}
	if sm.graceTimer != nil && deadline.Equal(sm.graceDeadline) {
		return
	}
	if sm.graceTimer != nil {
		sm.graceTimer.Stop()
	}
	wait := deadline.Sub(now)
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	sm.graceDeadline = deadline
	var timer *time.Timer
	timer = time.AfterFunc(wait, func() {
		sm.mu.Lock()
		if sm.graceTimer == timer {
			sm.graceTimer = nil
			sm.graceDeadline = time.Time{}
		}
		rctx := sm.rootCtx
		sm.mu.Unlock()
		if rctx != nil && rctx.Err() == nil {
			sm.Reconcile(rctx)
		}
	})
	sm.graceTimer = timer
}

func (sm *SessionManager) scheduleStandbyLocked(now, deadline time.Time) {
	if deadline.IsZero() {
		if sm.standbyTimer != nil {
			sm.standbyTimer.Stop()
			sm.standbyTimer = nil
		}
		sm.standbyDeadline = time.Time{}
		return
	}
	if sm.standbyTimer != nil && deadline.Equal(sm.standbyDeadline) {
		return
	}
	if sm.standbyTimer != nil {
		sm.standbyTimer.Stop()
	}
	wait := deadline.Sub(now)
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	sm.standbyDeadline = deadline
	var timer *time.Timer
	timer = time.AfterFunc(wait, func() {
		sm.mu.Lock()
		if sm.standbyTimer == timer {
			sm.standbyTimer = nil
			sm.standbyDeadline = time.Time{}
		}
		rctx := sm.rootCtx
		sm.mu.Unlock()
		if rctx != nil && rctx.Err() == nil {
			sm.Reconcile(rctx)
		}
	})
	sm.standbyTimer = timer
}

func (sm *SessionManager) isDesiredLocked(key string) bool {
	return slices.Contains(sm.desired, key)
}

func (sm *SessionManager) isActivelyDesiredLocked(key string) bool {
	if !sm.isDesiredLocked(key) {
		return false
	}
	if failedGen, ok := sm.failed[key]; ok && failedGen == sm.keyGen[key] {
		return false
	}
	return true
}

func (sm *SessionManager) findStandbyLocked(acctKey, key string) *standbyEntry {
	for _, entry := range sm.standby[acctKey] {
		if entry.key == key {
			return entry
		}
	}
	return nil
}

func (sm *SessionManager) touchStandbyLocked(acctKey, key string, now time.Time, resetTimer bool) bool {
	if sm.standbyMax <= 0 || acctKey == "" || key == "" {
		return false
	}
	entries := sm.standby[acctKey]
	prevKeys := make([]string, len(entries))
	for i, e := range entries {
		prevKeys[i] = e.key
	}
	var target *standbyEntry
	next := make([]*standbyEntry, 0, min(len(entries)+1, sm.standbyMax))
	for _, e := range entries {
		if e.key == key {
			target = e
			break
		}
	}
	isNew := target == nil
	if isNew {
		target = &standbyEntry{key: key}
	}
	if isNew || resetTimer {
		target.nextProbeAt = now.Add(sm.standbyInterval)
		target.retryDelay = 0
		target.idleLogged = false
	}
	next = append(next, target)
	for _, e := range entries {
		if e.key == key {
			continue
		}
		if len(next) >= sm.standbyMax {
			break
		}
		next = append(next, e)
	}
	sm.standby[acctKey] = next
	if len(next) != len(prevKeys) {
		return true
	}
	for i, e := range next {
		if e.key != prevKeys[i] {
			return true
		}
	}
	return false
}

func (sm *SessionManager) ensureStandbyLocked(acctKey, key string, now time.Time) bool {
	if sm.findStandbyLocked(acctKey, key) != nil {
		return false
	}
	return sm.touchStandbyLocked(acctKey, key, now, true)
}

func (sm *SessionManager) standbyKeysLocked(acctKey string) []string {
	entries := sm.standby[acctKey]
	keys := make([]string, len(entries))
	for i, e := range entries {
		keys[i] = e.key
	}
	return keys
}

func (sm *SessionManager) snapshotStandbyLocked() map[string][]string {
	snap := make(map[string][]string, len(sm.standby))
	for acct, entries := range sm.standby {
		if len(entries) == 0 {
			continue
		}
		keys := make([]string, len(entries))
		for i, e := range entries {
			keys[i] = e.key
		}
		snap[acct] = keys
	}
	return snap
}

func (sm *SessionManager) loadStandbyState() {
	raw, err := os.ReadFile(sm.standbyStatePath)
	if err != nil {
		if !os.IsNotExist(err) {
			sm.log.Printf("[connector] Warning: failed to read standby state %s: %v", sm.standbyStatePath, err)
		}
		return
	}
	var parsed standbyStateFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		sm.log.Printf("[connector] Warning: ignoring corrupt standby state %s: %v", sm.standbyStatePath, err)
		return
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	for acct, keys := range parsed.Accounts {
		acct = strings.TrimSpace(acct)
		if acct == "" {
			continue
		}
		seen := make(map[string]bool, len(keys))
		var entries []*standbyEntry
		for _, k := range keys {
			k = strings.TrimSpace(k)
			if k == "" || seen[k] {
				continue
			}
			seen[k] = true
			entries = append(entries, &standbyEntry{key: k})
			if len(entries) >= sm.standbyMax {
				break
			}
		}
		if len(entries) > 0 {
			sm.standby[acct] = entries
		}
	}
}

func (sm *SessionManager) saveStandbyState(snap map[string][]string) {
	if sm.standbyStatePath == "" {
		return
	}
	sm.saveMu.Lock()
	defer sm.saveMu.Unlock()

	if snap == nil {
		snap = map[string][]string{}
	}
	payload := standbyStateFile{
		Version:  standbyStateVersion,
		Accounts: snap,
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		sm.log.Printf("[connector] Warning: failed to marshal standby state: %v", err)
		return
	}
	if err := os.MkdirAll(filepath.Dir(sm.standbyStatePath), 0o700); err != nil {
		sm.log.Printf("[connector] Warning: failed to create standby state dir: %v", err)
		return
	}
	tmp := sm.standbyStatePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		sm.log.Printf("[connector] Warning: failed to write standby state %s: %v", sm.standbyStatePath, err)
		return
	}
	if err := os.Rename(tmp, sm.standbyStatePath); err != nil {
		sm.log.Printf("[connector] Warning: failed to save standby state %s: %v", sm.standbyStatePath, err)
	}
}

func (sm *SessionManager) earliestStandbyLocked(acctKey string) time.Time {
	if sm.standbyMax <= 0 || acctKey == "" {
		return time.Time{}
	}
	var earliest time.Time
	now := sm.now()
	for _, entry := range sm.standby[acctKey] {
		if _, exists := sm.active[entry.key]; exists {
			continue
		}
		if sm.isActivelyDesiredLocked(entry.key) {
			continue
		}
		candidate := entry.nextProbeAt
		if candidate.IsZero() {
			candidate = now
		}
		if earliest.IsZero() || candidate.Before(earliest) {
			earliest = candidate
		}
	}
	return earliest
}

func (sm *SessionManager) markEndedLocked(sess *managedSession) []string {
	if sess.skipEnd || sess.ended {
		return nil
	}
	sess.ended = true
	ids := []string{sess.key}
	for id := range sess.chatIDs {
		if id != "" && id != sess.key {
			ids = append(ids, id)
		}
	}
	return ids
}

func (sm *SessionManager) notifySessionEnds(chatIDs []string) {
	for _, chatID := range chatIDs {
		if sm.onSessionEnd != nil {
			sm.onSessionEnd(chatID)
		} else if sm.dispatcher != nil && sm.dispatcher.Commands != nil {
			sm.dispatcher.Commands.TerminateChat(chatID)
		}
	}
}

func (sm *SessionManager) recordChatID(sess *managedSession, chatID string) {
	if chatID == "" || chatID == sess.key {
		return
	}
	sm.mu.Lock()
	if sess.chatIDs == nil {
		sess.chatIDs = make(map[string]bool)
	}
	sess.chatIDs[chatID] = true
	sm.mu.Unlock()
}

// AbortAccountAndWait cancels all active sessions and clears standby sessions
// belonging to accountKey, waiting for aborted goroutines to finish (bounded by a 5s safety timeout).
func (sm *SessionManager) AbortAccountAndWait(accountKey string) {
	if accountKey == "" {
		return
	}
	sm.mu.Lock()
	standbyChanged := false
	var standbySnap map[string][]string
	if len(sm.standby[accountKey]) > 0 {
		delete(sm.standby, accountKey)
		standbyChanged = true
		standbySnap = sm.snapshotStandbyLocked()
		sm.log.Printf("[connector] Cleared standby sessions for account.")
	}
	if len(sm.standby) == 0 {
		sm.scheduleStandbyLocked(time.Time{}, time.Time{})
	}
	var targets []*managedSession
	var endedChatIDs []string
	for key, sess := range sm.active {
		if sess.acctKey != accountKey {
			continue
		}
		sess.removeAfter = time.Time{}
		if sess.standby && !sess.wasConnected {
			sess.skipEnd = true
		}
		sess.cancel()
		delete(sm.active, key)
		endedChatIDs = append(endedChatIDs, sm.markEndedLocked(sess)...)
		targets = append(targets, sess)
	}
	if len(endedChatIDs) > 0 {
		sm.wg.Add(1)
	}
	sm.mu.Unlock()

	if standbyChanged {
		sm.saveStandbyState(standbySnap)
	}
	if len(endedChatIDs) > 0 {
		sm.notifySessionEnds(endedChatIDs)
		sm.wg.Done()
	}

	if len(targets) == 0 {
		return
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for _, sess := range targets {
		select {
		case <-sess.done:
		case <-timer.C:
			sm.log.Printf("[connector] Timed out waiting for aborted session %s during account clear.", sess.key)
			return
		}
	}
}

// Wait blocks until all active session loops exit.
func (sm *SessionManager) Wait() {
	sm.wg.Wait()
	sm.mu.Lock()
	sm.scheduleGraceLocked(time.Time{}, time.Time{})
	sm.scheduleStandbyLocked(time.Time{}, time.Time{})
	sm.mu.Unlock()
}

func (sm *SessionManager) runLoop(ctx context.Context, sess *managedSession, devID string) {
	defer sm.wg.Done()
	defer close(sess.done)
	handoff := false
	defer func() {
		sm.mu.Lock()
		if cur, ok := sm.active[sess.key]; ok && cur == sess {
			delete(sm.active, sess.key)
		}
		if sess.standby && !sess.wasConnected {
			sess.skipEnd = true
		}
		endedChatIDs := sm.markEndedLocked(sess)
		rctx := sm.rootCtx
		reconcileNow := handoff && sm.isActivelyDesiredLocked(sess.key)
		if sm.standbyMax > 0 && sess.acctKey != "" && rctx != nil && rctx.Err() == nil {
			sm.scheduleStandbyLocked(sm.now(), sm.earliestStandbyLocked(sess.acctKey))
		}
		sm.mu.Unlock()
		sm.notifySessionEnds(endedChatIDs)
		if reconcileNow && rctx != nil && rctx.Err() == nil {
			go sm.Reconcile(rctx)
		}
	}()

	backoff := sessionRetryBase
	noActiveAttempts := 0
	for {
		if ctx.Err() != nil {
			return
		}
		completed, connected, noActive, err := sm.runSingleStream(ctx, sess, devID)
		if completed {
			sm.mu.Lock()
			if sess.handoffPending && sm.isActivelyDesiredLocked(sess.key) {
				sess.skipEnd = true
				handoff = true
				sm.log.Printf("[connector] Session %s completed while follow-up turn is desired; handing off to new stream.", sess.key)
			} else {
				if !sess.standby {
					sm.failed[sess.key] = sess.startGen
				}
				if sess.standby && !sess.wasConnected {
					sess.skipEnd = true
				}
				if entry := sm.findStandbyLocked(sess.acctKey, sess.key); entry != nil {
					entry.retryDelay = 0
					entry.idleLogged = false
					entry.nextProbeAt = sm.now().Add(sm.standbyInterval)
				}
			}
			sm.mu.Unlock()
			return
		}
		if noActive {
			sm.mu.Lock()
			isStandby := sess.standby
			if isStandby {
				if !sess.wasConnected {
					sess.skipEnd = true
				}
				if entry := sm.findStandbyLocked(sess.acctKey, sess.key); entry != nil {
					entry.retryDelay = 0
					entry.nextProbeAt = sm.now().Add(sm.standbyInterval)
					if !entry.idleLogged {
						entry.idleLogged = true
						sm.log.Printf("[connector] Standby session %s idle; polling every %s for remote turns.", sess.key, sm.standbyInterval)
					}
				}
				sm.mu.Unlock()
				return
			}
			sm.mu.Unlock()

			noActiveAttempts++
			if noActiveAttempts <= sm.noActiveRetries {
				sm.log.Printf("[connector] Session %s server reports no active session (attempt %d/%d); retrying in %s.", sess.key, noActiveAttempts, sm.noActiveRetries, sm.noActiveRetryDelay)
				select {
				case <-ctx.Done():
					return
				case <-time.After(sm.noActiveRetryDelay):
				}
				continue
			}
			sm.log.Printf("[connector] Session %s server reports no active session; closing.", sess.key)
			sm.mu.Lock()
			sm.failed[sess.key] = sess.startGen
			if entry := sm.findStandbyLocked(sess.acctKey, sess.key); entry != nil {
				entry.retryDelay = 0
				entry.idleLogged = false
				entry.nextProbeAt = sm.now().Add(sm.standbyInterval)
			}
			sm.mu.Unlock()
			return
		}
		if ctx.Err() != nil {
			return
		}
		sm.mu.Lock()
		standbyIdle := sess.standby && !sess.wasConnected
		sm.mu.Unlock()
		if standbyIdle {
			if err != nil && rpc.IsAuthError(err) && sm.onAuthError != nil {
				sm.onAuthError()
			}
			sm.mu.Lock()
			sess.skipEnd = true
			if entry := sm.findStandbyLocked(sess.acctKey, sess.key); entry != nil {
				var delay time.Duration
				if err == nil {
					entry.retryDelay = 0
					delay = sm.standbyInterval
				} else {
					base := sm.standbyInterval
					if base < sessionRetryBase {
						base = sessionRetryBase
					}
					maxBackoff := standbyErrorRetryMax
					if maxBackoff < sm.standbyInterval {
						maxBackoff = sm.standbyInterval
					}
					next := entry.retryDelay * 2
					if next == 0 {
						next = base
					}
					if next > maxBackoff {
						next = maxBackoff
					}
					entry.retryDelay = next
					delay = next
					entry.idleLogged = false
					sm.log.Printf("[connector] Standby session %s probe error: %v (retrying in %s).", sess.key, err, delay)
				}
				entry.nextProbeAt = sm.now().Add(delay)
			}
			sm.mu.Unlock()
			return
		}
		if connected {
			backoff = sessionRetryBase
			noActiveAttempts = 0
		}
		if err != nil {
			sm.log.Printf("[connector] Session %s stream error: %v", sess.key, err)
			if rpc.IsAuthError(err) && sm.onAuthError != nil {
				sm.onAuthError()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > sessionRetryMax {
			backoff = sessionRetryMax
		}
	}
}

func (sm *SessionManager) runSingleStream(ctx context.Context, sess *managedSession, devID string) (terminal bool, connected bool, noActive bool, err error) {
	sm.mu.Lock()
	isStandby := sess.standby
	sm.mu.Unlock()

	stream, err := sm.opener(ctx)
	if err != nil {
		return false, false, false, fmt.Errorf("open ExecuteRemoteTools stream: %w", err)
	}
	defer stream.Close()

	if err := stream.Send(&proto.ExecuteRemoteToolsRequest{
		Connect: &proto.RemoteToolConnectRequest{
			SessionRoutingKey: sess.key,
			DeviceID:          devID,
		},
	}); err != nil {
		return false, false, false, fmt.Errorf("send connect: %w", err)
	}
	if !isStandby {
		sm.log.Printf("[connector] Session %s connected. Waiting for tool calls...", sess.key)
	}

	for {
		resp, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				if !isStandby || connected {
					sm.log.Printf("[connector] Session %s server closed the stream.", sess.key)
				}
				return false, connected, false, nil
			}
			return false, connected, false, fmt.Errorf("recv: %w", err)
		}

		if resp.ConnectAck != nil {
			if !resp.ConnectAck.Connected {
				if !isStandby {
					sm.log.Printf("[connector] Session %s ConnectAck: connected=%v", sess.key, resp.ConnectAck.Connected)
				}
				return false, connected, true, nil
			}
			var standbySnap map[string][]string
			sm.mu.Lock()
			sess.wasConnected = true
			wasStandby := sess.standby
			if wasStandby {
				changed := sm.touchStandbyLocked(sess.acctKey, sess.key, sm.now(), false)
				if entry := sm.findStandbyLocked(sess.acctKey, sess.key); entry != nil {
					entry.retryDelay = 0
					entry.idleLogged = false
				}
				if changed {
					standbySnap = sm.snapshotStandbyLocked()
				}
			}
			sm.mu.Unlock()
			if standbySnap != nil {
				sm.saveStandbyState(standbySnap)
			}
			if wasStandby {
				sm.log.Printf("[connector] Standby session %s activated by remote turn (ConnectAck: connected=true). Waiting for tool calls...", sess.key)
			} else {
				sm.log.Printf("[connector] Session %s ConnectAck: connected=true", sess.key)
			}
			connected = true
		}

		if resp.ToolCall != nil && len(resp.ToolCall.FunctionCalls) > 0 {
			sm.log.Printf("[connector] ToolCall received: %d call(s)", len(resp.ToolCall.FunctionCalls))
			chatID := resp.ConversationID
			if chatID == "" {
				chatID = sess.key
			} else {
				sm.recordChatID(sess, chatID)
			}

			execCtx := tools.ExecContext{
				ChatID:     chatID,
				AccountKey: sess.acctKey,
			}
			responses := sm.executeFunctionCalls(ctx, execCtx, resp.ToolCall.FunctionCalls)

			if err := stream.Send(&proto.ExecuteRemoteToolsRequest{
				ToolResult: &proto.ClientFunctionCallResult{
					FunctionResponses: responses,
				},
			}); err != nil {
				return false, connected, false, fmt.Errorf("send tool result: %w", err)
			}
			sm.log.Printf("[connector] ToolResult sent (%d response(s)).", len(responses))
		}

		if resp.SessionComplete != nil {
			sm.log.Printf("[connector] Session %s SessionComplete.", sess.key)
			return true, connected, false, nil
		}
	}
}

func (sm *SessionManager) executeFunctionCalls(ctx context.Context, execCtx tools.ExecContext, calls []*proto.FunctionCall) []*proto.FunctionResponse {
	valid := make([]*proto.FunctionCall, 0, len(calls))
	for _, fc := range calls {
		if fc != nil {
			valid = append(valid, fc)
		}
	}
	if len(valid) == 0 {
		return nil
	}

	runOne := func(fc *proto.FunctionCall) *proto.FunctionResponse {
		var args map[string]any
		if fc.Args != nil {
			args = fc.Args.AsMap()
		}
		tr := sm.dispatcher.Dispatch(ctx, execCtx, fc.Name, args)
		sm.logToolExecution(fc.Name, args, tr.Data, tr.Attachments)

		rs, convErr := proto.RobinStructFromMap(tr.Data)
		if convErr != nil {
			rs, _ = proto.RobinStructFromMap(map[string]any{"error": convErr.Error()})
		}
		return &proto.FunctionResponse{
			Name:        fc.Name,
			ID:          fc.ID,
			Response:    rs,
			Attachments: toolAttachmentsToProto(tr.Attachments),
		}
	}

	if len(valid) == 1 {
		return []*proto.FunctionResponse{runOne(valid[0])}
	}

	responses := make([]*proto.FunctionResponse, len(valid))
	for i := 0; i < len(valid); {
		if !tools.IsParallelSafeTool(valid[i].Name) {
			responses[i] = runOne(valid[i])
			i++
			continue
		}
		j := i + 1
		for j < len(valid) && tools.IsParallelSafeTool(valid[j].Name) {
			j++
		}
		runLen := j - i
		if runLen == 1 {
			responses[i] = runOne(valid[i])
		} else {
			workers := runLen
			if workers > maxToolBatchConcurrency {
				workers = maxToolBatchConcurrency
			}
			sem := make(chan struct{}, workers)
			var wg sync.WaitGroup
			for idx := i; idx < j; idx++ {
				wg.Add(1)
				go func(pos int, fc *proto.FunctionCall) {
					defer wg.Done()
					sem <- struct{}{}
					defer func() { <-sem }()
					responses[pos] = runOne(fc)
				}(idx, valid[idx])
			}
			wg.Wait()
		}
		i = j
	}
	return responses
}

func toolAttachmentsToProto(atts []tools.ToolAttachment) []*proto.UserQueryAttachment {
	if len(atts) == 0 {
		return nil
	}
	out := make([]*proto.UserQueryAttachment, 0, len(atts))
	for _, att := range atts {
		src := att.FileSource
		if src == proto.FileSourceUnspecified {
			src = proto.FileSourceToolGenerated
		}
		if att.BlobID != "" {
			ft := att.FileType
			if ft == proto.FileTypeUnknown {
				ft = tools.MimeToBlobFileType(att.MimeType)
			}
			out = append(out, &proto.UserQueryAttachment{
				Name: att.Name,
				Blob: &proto.AttachmentBlob{
					BlobID:     att.BlobID,
					FileType:   ft,
					MimeType:   att.MimeType,
					FileSource: src,
					CacheKey:   att.CacheKey,
				},
			})
		} else if len(att.RawBytes) > 0 {
			out = append(out, &proto.UserQueryAttachment{
				Name: att.Name,
				FileRawContents: &proto.FileRawContents{
					FileBytes:  att.RawBytes,
					MimeType:   att.MimeType,
					FileSource: src,
				},
			})
		}
	}
	return out
}

func formatAttachmentSummary(atts []tools.ToolAttachment) string {
	if len(atts) == 0 {
		return ""
	}
	parts := make([]string, 0, len(atts))
	for _, att := range atts {
		if att.BlobID != "" {
			parts = append(parts, fmt.Sprintf("%s %s blob=%s", att.Name, att.MimeType, att.BlobID))
		} else {
			parts = append(parts, fmt.Sprintf("%s %s inline=%dB", att.Name, att.MimeType, len(att.RawBytes)))
		}
	}
	return fmt.Sprintf(" attachments=%d [%s]", len(atts), strings.Join(parts, ", "))
}

func (sm *SessionManager) logToolExecution(name string, args, result map[string]any, atts []tools.ToolAttachment) {
	attSummary := formatAttachmentSummary(atts)
	switch sm.toolLogDetail {
	case "names":
		sm.log.Printf("[connector]   -> %s%s", name, attSummary)
	case "full":
		sm.log.Printf("[connector]   -> %s args=%s result=%s%s", name, formatSanitizedToolMap(args), formatSanitizedToolMap(result), attSummary)
	}
}

func formatSanitizedToolMap(m map[string]any) string {
	if len(m) == 0 {
		return "{}"
	}
	sanitized := sanitizeToolValue("", m)
	b, err := json.Marshal(sanitized)
	if err != nil {
		return "{}"
	}
	if len(b) > maxToolLogTotalBytes {
		return truncateUTF8(string(b), maxToolLogTotalBytes) + "...(truncated)"
	}
	return string(b)
}

func sanitizeToolValue(key string, v any) any {
	if isSensitiveToolKey(key) {
		return "[REDACTED]"
	}
	switch x := v.(type) {
	case nil, bool, int, int64, float64:
		return x
	case string:
		if looksLikeSecretValue(x) {
			return "[REDACTED]"
		}
		if len(x) > maxToolLogFieldBytes {
			return truncateUTF8(x, maxToolLogFieldBytes) + fmt.Sprintf("...(%d bytes)", len(x))
		}
		return x
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = sanitizeToolValue(k, val)
		}
		return out
	case []any:
		const maxSliceItems = 16
		limit := len(x)
		if limit > maxSliceItems {
			limit = maxSliceItems
		}
		out := make([]any, 0, limit+1)
		for i := range limit {
			out = append(out, sanitizeToolValue(key, x[i]))
		}
		if len(x) > maxSliceItems {
			out = append(out, fmt.Sprintf("...(%d more)", len(x)-maxSliceItems))
		}
		return out
	case []string:
		const maxSliceItems = 16
		limit := len(x)
		if limit > maxSliceItems {
			limit = maxSliceItems
		}
		out := make([]any, 0, limit+1)
		for i := range limit {
			out = append(out, sanitizeToolValue(key, x[i]))
		}
		if len(x) > maxSliceItems {
			out = append(out, fmt.Sprintf("...(%d more)", len(x)-maxSliceItems))
		}
		return out
	default:
		s := fmt.Sprint(x)
		if looksLikeSecretValue(s) {
			return "[REDACTED]"
		}
		if len(s) > maxToolLogFieldBytes {
			return truncateUTF8(s, maxToolLogFieldBytes) + fmt.Sprintf("...(%d bytes)", len(s))
		}
		return s
	}
}

func isSensitiveToolKey(key string) bool {
	if key == "" {
		return false
	}
	lower := strings.ToLower(key)
	for _, pat := range []string{
		"token",
		"secret",
		"password",
		"passwd",
		"authorization",
		"cookie",
		"credential",
		"api_key",
		"apikey",
		"private_key",
		"auth_key",
		"access_key",
		"bearer",
	} {
		if strings.Contains(lower, pat) {
			return true
		}
	}
	return false
}

func looksLikeSecretValue(s string) bool {
	trimmed := strings.TrimSpace(s)
	lower := strings.ToLower(trimmed)
	for _, prefix := range []string{
		"bearer ",
		"ya29.",
		"1//",
		"gocspx-",
		"sk-",
		"ghp_",
		"glpat-",
		"-----begin ",
	} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
