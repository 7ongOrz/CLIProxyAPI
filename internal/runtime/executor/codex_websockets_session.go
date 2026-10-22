package executor

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

type codexWebsocketSessionStore struct {
	mu       sync.Mutex
	sessions map[string]*codexWebsocketSession
}

var globalCodexWebsocketSessionStore = &codexWebsocketSessionStore{
	sessions: make(map[string]*codexWebsocketSession),
}

type websocketConnectionCloser struct {
	conn *websocket.Conn
	once sync.Once
	err  error
}

func newWebsocketConnectionCloser(conn *websocket.Conn) *websocketConnectionCloser {
	if conn == nil {
		return nil
	}
	return &websocketConnectionCloser{conn: conn}
}

func (c *websocketConnectionCloser) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	c.once.Do(func() {
		c.err = c.conn.Close()
	})
	return c.err
}

type codexWebsocketSession struct {
	sessionInstructions helps.CodexInstructionChain
	sessionID           string
	ephemeral           bool

	reqMu sync.Mutex

	connMu                    sync.Mutex
	conn                      *websocket.Conn
	connCloser                *websocketConnectionCloser
	wsURL                     string
	authID                    string
	proxyURL                  string
	useSIWC                   bool
	connCfg                   *config.Config
	multiAgentV2OptimizedConn *websocket.Conn
	pendingHandshakeHeaders   http.Header
	lifecycle                 cliproxyexecutor.ExecutionLifecycle

	writeMu sync.Mutex

	activeMu        sync.Mutex
	activeCh        chan codexWebsocketRead
	activeConn      *websocket.Conn
	activeDone      chan struct{}
	activeClosedCh  chan codexWebsocketRead
	activeClosedErr error
	sessionErr      error

	responseStateConn *websocket.Conn
	terminalErr       error
	// Presence marks a terminal response; the value is its optional effort update.
	terminalResponseIDs map[string]string
	// activeResponseID is the newest response known to run, or to have run,
	// on responseStateConn. The read loop sets it on response.created and on
	// the terminal event of that same response, before the payload is
	// delivered downstream. activeResponseTerminal then tells an interrupt
	// snapshot that the turn already ended even while its read channel is
	// still awaiting teardown. A duplex socket may also reject a queued
	// create while another response runs; only the matching id ends the
	// active response. An empty id means no response.created was seen yet.
	activeResponseID       string
	activeResponseTerminal bool
	duplexPendingCreates   int
	duplexUnackSteers      int
	duplexAcceptedSteers   map[string]codexDuplexAcceptedSteer
	duplexWaitingParent    string
	interruptAckHandler    func([]byte)

	upstreamGeneration           uint64
	upstreamDisconnectGeneration uint64
	upstreamDisconnectCh         chan error
	upstreamDisconnectErrMu      sync.RWMutex
	upstreamDisconnectErrConn    *websocket.Conn
	upstreamDisconnectErr        error

	lastEventMu   sync.Mutex
	lastEventConn *websocket.Conn
	lastEventType string
}

type codexDuplexAcceptedSteer struct {
	parent      string
	successorID string
}

type codexWebsocketRead struct {
	conn    *websocket.Conn
	payload []byte
	err     error
}

type websocketUpstreamDisconnectEvent struct {
	cause      error
	generation uint64
}

func (e websocketUpstreamDisconnectEvent) Error() string {
	if e.cause == nil {
		return "upstream websocket disconnected"
	}
	return e.cause.Error()
}

func (e websocketUpstreamDisconnectEvent) Unwrap() error {
	return e.cause
}

func (e websocketUpstreamDisconnectEvent) UpstreamDisconnectGeneration() uint64 {
	return e.generation
}

type codexWebsocketUpstreamResetError struct {
	cause error
}

func (e codexWebsocketUpstreamResetError) Error() string {
	if e.cause == nil {
		return "codex websockets executor: upstream websocket reset"
	}
	return fmt.Sprintf("codex websockets executor: upstream websocket reset: %v", e.cause)
}

func (e codexWebsocketUpstreamResetError) Unwrap() error { return e.cause }

func (s *codexWebsocketSession) resetActiveTurnStateLocked() {
	s.activeResponseID = ""
	s.activeResponseTerminal = false
	s.duplexPendingCreates = 0
	s.duplexUnackSteers = 0
	s.duplexAcceptedSteers = nil
	s.duplexWaitingParent = ""
}

func (s *codexWebsocketSession) activate(conn *websocket.Conn) chan codexWebsocketRead {
	// Bind the reader while the session still owns the connection. A lifecycle
	// can end between the handshake and this turn's first write.
	s.connMu.Lock()
	defer s.connMu.Unlock()
	s.activeMu.Lock()
	defer s.activeMu.Unlock()

	var err error
	switch {
	case s.sessionErr != nil:
		err = s.sessionErr
	case s.responseStateConn == conn && s.terminalErr != nil:
		err = s.terminalErr
	case s.conn != conn:
		err = fmt.Errorf("websockets executor: connection closed before reader activation")
	}
	if err != nil {
		ch := make(chan codexWebsocketRead, 1)
		ch <- codexWebsocketRead{conn: conn, err: err}
		close(ch)
		return ch
	}

	if s.activeDone != nil {
		close(s.activeDone)
	}
	s.activeClosedCh = nil
	s.activeClosedErr = nil
	s.resetActiveTurnStateLocked()
	s.activeConn = conn
	s.activeCh = make(chan codexWebsocketRead, 4096)
	s.activeDone = make(chan struct{})
	return s.activeCh
}

func (s *codexWebsocketSession) activateCodex(conn *websocket.Conn) chan codexWebsocketRead {
	ch := s.activate(conn)
	if s.hasActiveReader(conn) {
		extendCodexWebsocketReadDeadline(conn)
	}
	return ch
}

func (s *codexWebsocketSession) hasActiveReader(conn *websocket.Conn) bool {
	if s == nil || conn == nil {
		return false
	}
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	return s.activeConn == conn && s.activeCh != nil
}

func (s *codexWebsocketSession) hasActiveTurnLocked(conn *websocket.Conn) bool {
	if s.activeConn != conn || s.activeCh == nil {
		return false
	}
	if !s.activeResponseTerminal {
		return true
	}
	if s.duplexPendingCreates > 0 || s.duplexUnackSteers > 0 {
		return true
	}
	for _, accepted := range s.duplexAcceptedSteers {
		if accepted.successorID == "" && accepted.parent != s.duplexWaitingParent {
			return true
		}
	}
	return false
}

func (s *codexWebsocketSession) hasActiveTurn(conn *websocket.Conn) bool {
	if s == nil || conn == nil {
		return false
	}
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	return s.hasActiveTurnLocked(conn)
}

func (s *codexWebsocketSession) beginDuplexCreate(conn *websocket.Conn) (startedFromIdle bool) {
	if s == nil || conn == nil {
		return false
	}
	s.activeMu.Lock()
	startedFromIdle = !s.hasActiveTurnLocked(conn)
	if s.activeConn == conn && s.activeCh != nil {
		s.duplexPendingCreates++
	}
	s.activeMu.Unlock()
	return startedFromIdle
}

func (s *codexWebsocketSession) beginDuplexSteer(conn *websocket.Conn) (startedFromIdle bool) {
	if s == nil || conn == nil {
		return false
	}
	s.activeMu.Lock()
	startedFromIdle = !s.hasActiveTurnLocked(conn)
	if s.activeConn == conn && s.activeCh != nil {
		s.duplexUnackSteers++
	}
	s.activeMu.Unlock()
	return startedFromIdle
}

func (s *codexWebsocketSession) clearDuplexWaitingParent(conn *websocket.Conn) {
	if s == nil || conn == nil {
		return
	}
	s.activeMu.Lock()
	if s.activeConn == conn && s.activeCh != nil {
		s.duplexWaitingParent = ""
	}
	s.activeMu.Unlock()
}

func (s *codexWebsocketSession) bindResponseState(conn *websocket.Conn) {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.responseStateConn != conn {
		s.responseStateConn = conn
		s.terminalErr = nil
		s.terminalResponseIDs = make(map[string]string)
		s.interruptAckHandler = nil
	}
}

// The first turn sent on a socket owns its handshake, including a transcript replay.
func (s *codexWebsocketSession) takeHandshakeHeaders(conn *websocket.Conn) http.Header {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.conn != conn {
		return nil
	}
	headers := s.pendingHandshakeHeaders
	s.pendingHandshakeHeaders = nil
	return headers
}

func (s *codexWebsocketSession) activeForConn(conn *websocket.Conn) (chan codexWebsocketRead, <-chan struct{}) {
	if s == nil || conn == nil {
		return nil, nil
	}
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.activeConn != conn {
		return nil, nil
	}
	return s.activeCh, s.activeDone
}

func (s *codexWebsocketSession) clearActive(conn *websocket.Conn, ch chan codexWebsocketRead) {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.activeClosedCh == ch {
		s.activeClosedCh = nil
		s.activeClosedErr = nil
	}
	if s.activeConn == conn && s.activeCh == ch {
		s.finishActiveReadLocked(nil)
	}
}

// A full queue still drains its payloads before readPayload returns the error.
func (s *codexWebsocketSession) finishActiveReadLocked(err error) {
	if err != nil {
		s.activeClosedCh = s.activeCh
		s.activeClosedErr = err
		select {
		case s.activeCh <- codexWebsocketRead{conn: s.activeConn, err: err}:
		default:
		}
	}
	s.activeCh = nil
	s.activeConn = nil
	s.resetActiveTurnStateLocked()
	close(s.activeDone)
	s.activeDone = nil
}

func (s *codexWebsocketSession) activeDoneFor(ch chan codexWebsocketRead) <-chan struct{} {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.activeCh != ch {
		return nil
	}
	return s.activeDone
}

func (s *codexWebsocketSession) closedActiveErrorFor(ch chan codexWebsocketRead) error {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.sessionErr != nil {
		return s.sessionErr
	}
	if s.activeClosedCh == ch {
		return s.activeClosedErr
	}
	return fmt.Errorf("websocket session read channel inactive")
}

func (s *codexWebsocketSession) sessionError() error {
	if s == nil {
		return nil
	}
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	return s.sessionErr
}

func (s *codexWebsocketSession) endSessionReads(err error) {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	s.sessionErr = err
	if s.activeCh != nil {
		s.finishActiveReadLocked(err)
	}
}

func (s *codexWebsocketSession) closeActiveReadForConn(conn *websocket.Conn, err error) bool {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	// Readers joining after the disconnect see the same cause as the active reader.
	if s.responseStateConn == conn && s.terminalErr == nil {
		s.terminalErr = err
	}
	if s.activeConn != conn || s.activeCh == nil {
		return false
	}
	s.finishActiveReadLocked(err)
	return true
}

const codexWebsocketWriteChunkSize = 32 * 1024

var (
	testWebsocketWritePayloadHook func(conn *websocket.Conn)
	testWebsocketWriteChunkHook   func(chunkIndex int, totalChunks int)
)

func (s *codexWebsocketSession) writeMessage(conn *websocket.Conn, payload []byte, renewReadDeadline bool) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	// A new Codex turn gets a full idle window on both sides of a large write.
	if renewReadDeadline {
		extendCodexWebsocketReadDeadline(conn)
	}
	err := writeWebsocketTextMessage(conn, payload)
	if renewReadDeadline && err == nil {
		extendCodexWebsocketReadDeadline(conn)
	}
	return err
}

func writeWebsocketTextMessage(conn *websocket.Conn, payload []byte) error {
	if testWebsocketWritePayloadHook != nil {
		testWebsocketWritePayloadHook(conn)
	}
	if len(payload) <= codexWebsocketWriteChunkSize {
		return conn.WriteMessage(websocket.TextMessage, payload)
	}
	w, errNext := conn.NextWriter(websocket.TextMessage)
	if errNext != nil {
		return errNext
	}
	totalChunks := (len(payload) + codexWebsocketWriteChunkSize - 1) / codexWebsocketWriteChunkSize
	for i := 0; i < len(payload); i += codexWebsocketWriteChunkSize {
		end := i + codexWebsocketWriteChunkSize
		if end > len(payload) {
			end = len(payload)
		}
		chunkIdx := i / codexWebsocketWriteChunkSize
		if testWebsocketWriteChunkHook != nil {
			testWebsocketWriteChunkHook(chunkIdx, totalChunks)
		}
		if _, errWrite := w.Write(payload[i:end]); errWrite != nil {
			_ = w.Close()
			return errWrite
		}
	}
	return w.Close()
}

func (s *codexWebsocketSession) setMultiAgentV2Optimized(conn *websocket.Conn, optimized bool) {
	if s == nil || conn == nil {
		return
	}
	s.connMu.Lock()
	if s.conn == conn {
		if optimized {
			s.multiAgentV2OptimizedConn = conn
		} else {
			s.multiAgentV2OptimizedConn = nil
		}
	}
	s.connMu.Unlock()
}

func (s *codexWebsocketSession) isMultiAgentV2Optimized(conn *websocket.Conn) bool {
	if s == nil || conn == nil {
		return false
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	return s.conn == conn && s.multiAgentV2OptimizedConn == conn
}

func (s *codexWebsocketSession) parentEffort(id string) string {
	if s == nil || id == "" {
		return ""
	}
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	return s.terminalResponseIDs[id]
}

func (s *codexWebsocketSession) inheritEffort(reporter *helps.UsageReporter, body []byte) string {
	parent := strings.TrimSpace(ojson.GetBytesNoCopy(body, "previous_response_id").String())
	return reporter.InheritCodexEffort(s.parentEffort(parent))
}

func (s *codexWebsocketSession) rememberEffort(payload []byte, update string) {
	if s == nil || update == "" {
		return
	}
	id := ojson.GetBytesNoCopy(payload, "response.id").String()
	s.activeMu.Lock()
	// Only the read loop can mark a response terminal. Do not retain the event buffer.
	if _, terminal := s.terminalResponseIDs[id]; terminal {
		s.terminalResponseIDs[strings.Clone(id)] = update
	}
	s.activeMu.Unlock()
}

func (s *codexWebsocketSession) configureConn(conn *websocket.Conn) {
	if s == nil || conn == nil {
		return
	}
	s.bindResponseState(conn)
	s.resetUpstreamDisconnectError(conn)
	conn.SetPingHandler(func(appData string) error {
		sessionID := ""
		if s != nil {
			sessionID = s.sessionID
		}
		sessionKind := sessionObjectKind(s)
		log.Debugf("codex websockets: upstream ping received session=%s session_object=%s ping_bytes=%d", sessionID, sessionKind, len(appData))
		log.Debugf("codex websockets: upstream pong write started session=%s session_object=%s", sessionID, sessionKind)
		if s.hasActiveTurn(conn) {
			extendCodexWebsocketReadDeadline(conn)
		}
		start := time.Now()
		// Gorilla websocket allows concurrent WriteControl with WriteMessage.
		// Avoid writeMu here so keepalive pongs are not starved by long payload writes.
		errPong := conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(10*time.Second))
		if errPong != nil {
			log.Warnf("codex websockets: upstream pong write failed session=%s session_object=%s duration=%v err=%v", sessionID, sessionKind, time.Since(start), errPong)
		} else {
			log.Debugf("codex websockets: upstream pong replied session=%s session_object=%s duration=%v", sessionID, sessionKind, time.Since(start))
		}
		return errPong
	})
	conn.SetPongHandler(func(string) error {
		if s.hasActiveTurn(conn) {
			extendCodexWebsocketReadDeadline(conn)
		}
		return nil
	})
	defaultCloseHandler := conn.CloseHandler()
	conn.SetCloseHandler(func(code int, text string) error {
		s.setUpstreamDisconnectError(conn, &websocket.CloseError{Code: code, Text: text})
		return defaultCloseHandler(code, text)
	})
}

// The request lock serializes binds. A rejected binding must release its
// socket before the caller can hand the session to the next turn.
func (s *codexWebsocketSession) bindExecutionLifecycle(lifecycle cliproxyexecutor.ExecutionLifecycle, conn *websocket.Conn, closer *websocketConnectionCloser) error {
	if lifecycle == nil {
		return nil
	}
	if s.ephemeral {
		// The conductor owns the attempt until it receives the result.
		return cliproxyexecutor.BindExecutionResource(cliproxyexecutor.Options{ExecutionLifecycle: lifecycle}, closer)
	}

	s.connMu.Lock()
	if s.conn != conn || s.connCloser != closer {
		s.connMu.Unlock()
		return fmt.Errorf("codex websockets executor: websocket connection changed during lifecycle bind")
	}
	previous := s.lifecycle
	if previous == lifecycle {
		s.connMu.Unlock()
		return nil
	}
	s.lifecycle = lifecycle
	s.connMu.Unlock()
	if previous != nil {
		defer previous.End("target_replaced")
	}

	if errBind := lifecycle.Bind(func() error {
		return s.closeBoundLifecycle(lifecycle)
	}); errBind != nil {
		s.connMu.Lock()
		if s.conn == conn {
			s.lifecycle = nil
			s.clearConnectionLocked()
		}
		s.connMu.Unlock()
		if errClose := closer.Close(); errClose != nil {
			log.Errorf("websockets executor: close lifecycle bind failure connection error: %v", errClose)
		}
		return errBind
	}
	if retained, ok := lifecycle.(interface{ Retain() }); ok {
		retained.Retain()
	}

	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.conn != conn || s.lifecycle != lifecycle {
		return fmt.Errorf("codex websockets executor: websocket connection closed during lifecycle bind")
	}
	return nil
}

func (s *codexWebsocketSession) closeBoundLifecycle(lifecycle cliproxyexecutor.ExecutionLifecycle) error {
	s.connMu.Lock()
	if s.lifecycle != lifecycle {
		s.connMu.Unlock()
		go lifecycle.End("connection_closed")
		return nil
	}
	conn := s.conn
	closer := s.connCloser
	s.lifecycle = nil
	s.clearConnectionLocked()
	s.connMu.Unlock()

	s.closeActiveReadForConn(conn, fmt.Errorf("websockets executor: execution lifecycle ended"))
	var errClose error
	if closer != nil {
		errClose = closer.Close()
	}
	go lifecycle.End("connection_closed")
	return errClose
}

// Recovery can retain the execution lifecycle across several upstream sockets.
func (s *codexWebsocketSession) clearConnectionLocked() {
	s.conn = nil
	s.connCloser = nil
	s.connCfg = nil
	s.multiAgentV2OptimizedConn = nil
	s.pendingHandshakeHeaders = nil
}

func websocketSessionTargetChanged(sess *codexWebsocketSession, authID string, wsURL string, proxyURL string, useSIWC ...bool) bool {
	if sess == nil {
		return false
	}

	sess.connMu.Lock()
	defer sess.connMu.Unlock()
	if strings.TrimSpace(sess.authID) == "" && strings.TrimSpace(sess.wsURL) == "" {
		return false
	}
	return !websocketSessionTargetMatches(sess, authID, wsURL, proxyURL, useSIWC...)
}

func existingWebsocketSessionConn(sess *codexWebsocketSession, authID string, wsURL string, proxyURL string, useSIWC ...bool) (*websocket.Conn, *websocketConnectionCloser) {
	if sess == nil {
		return nil, nil
	}
	sess.connMu.Lock()
	conn := sess.conn
	closer := sess.connCloser
	matches := conn != nil && closer != nil && websocketSessionTargetMatches(sess, authID, wsURL, proxyURL, useSIWC...)
	sess.connMu.Unlock()
	if !matches || sess.upstreamDisconnectError(conn) != nil {
		return nil, nil
	}
	return conn, closer
}

func (s *codexWebsocketSession) effectiveConfig(authID string, fallback *config.Config) *config.Config {
	if s == nil {
		return fallback
	}
	s.connMu.Lock()
	sameConn := s.conn != nil && strings.TrimSpace(s.authID) == strings.TrimSpace(authID)
	cfg := s.connCfg
	s.connMu.Unlock()
	if sameConn {
		return cfg
	}
	return fallback
}

func websocketSessionTargetMatches(sess *codexWebsocketSession, authID string, wsURL string, proxyURL string, useSIWC ...bool) bool {
	if len(useSIWC) > 0 && sess.useSIWC != useSIWC[0] {
		return false
	}
	return strings.TrimSpace(sess.authID) == strings.TrimSpace(authID) &&
		strings.TrimSpace(sess.wsURL) == strings.TrimSpace(wsURL) &&
		strings.TrimSpace(sess.proxyURL) == strings.TrimSpace(proxyURL)
}

func detachMismatchedWebsocketSessionConn(sess *codexWebsocketSession, authID string, wsURL string, proxyURL string, useSIWC ...bool) (*websocket.Conn, *websocketConnectionCloser, string, string, cliproxyexecutor.ExecutionLifecycle) {
	if sess == nil {
		return nil, nil, "", "", nil
	}

	sess.connMu.Lock()
	defer sess.connMu.Unlock()
	conn := sess.conn
	if conn == nil || websocketSessionTargetMatches(sess, authID, wsURL, proxyURL, useSIWC...) {
		return nil, nil, "", "", nil
	}

	previousAuthID := sess.authID
	previousWSURL := sess.wsURL
	lifecycle := sess.lifecycle
	closer := sess.connCloser
	sess.lifecycle = nil
	sess.clearConnectionLocked()
	sess.useSIWC = false
	return conn, closer, previousAuthID, previousWSURL, lifecycle
}

func (s *codexWebsocketSession) setLastEventType(conn *websocket.Conn, eventType string) {
	if s == nil || conn == nil || eventType == "" {
		return
	}
	s.lastEventMu.Lock()
	if s.lastEventConn == conn {
		s.lastEventType = eventType
	}
	s.lastEventMu.Unlock()
}

func (s *codexWebsocketSession) getLastEventType(conn *websocket.Conn) string {
	if s == nil || conn == nil {
		return ""
	}
	s.lastEventMu.Lock()
	defer s.lastEventMu.Unlock()
	if s.lastEventConn != conn {
		return ""
	}
	return s.lastEventType
}

func newEphemeralCodexWebsocketSession() *codexWebsocketSession {
	return &codexWebsocketSession{
		sessionID:            "",
		ephemeral:            true,
		upstreamDisconnectCh: make(chan error, 1),
	}
}

func (s *codexWebsocketSession) resetUpstreamDisconnectError(conn *websocket.Conn) {
	if s == nil || conn == nil {
		return
	}
	s.upstreamDisconnectErrMu.Lock()
	s.upstreamDisconnectErrConn = conn
	s.upstreamDisconnectErr = nil
	s.upstreamDisconnectErrMu.Unlock()

	s.lastEventMu.Lock()
	s.lastEventConn = conn
	s.lastEventType = ""
	s.lastEventMu.Unlock()
}

func (s *codexWebsocketSession) setUpstreamDisconnectError(conn *websocket.Conn, err error) {
	if s == nil || conn == nil || err == nil {
		return
	}
	s.upstreamDisconnectErrMu.Lock()
	if s.upstreamDisconnectErrConn == conn && s.upstreamDisconnectErr == nil {
		s.upstreamDisconnectErr = err
	}
	s.upstreamDisconnectErrMu.Unlock()
}

func (s *codexWebsocketSession) upstreamDisconnectError(conn *websocket.Conn) error {
	if s == nil || conn == nil {
		return nil
	}
	s.upstreamDisconnectErrMu.RLock()
	defer s.upstreamDisconnectErrMu.RUnlock()
	if s.upstreamDisconnectErrConn != conn {
		return nil
	}
	return s.upstreamDisconnectErr
}

func (s *codexWebsocketSession) queueUpstreamDisconnectLocked(err error, generation uint64) {
	if s == nil || s.upstreamDisconnectCh == nil {
		return
	}
	event := websocketUpstreamDisconnectEvent{cause: err, generation: generation}
	select {
	case s.upstreamDisconnectCh <- event:
		return
	default:
	}
	// A queued event can belong to an inactive connection; retain the latest disconnect.
	select {
	case <-s.upstreamDisconnectCh:
	default:
	}
	s.upstreamDisconnectCh <- event
}

func executionSessionIDFromOptions(opts cliproxyexecutor.Options) string {
	if len(opts.Metadata) == 0 {
		return ""
	}
	raw, ok := opts.Metadata[cliproxyexecutor.ExecutionSessionMetadataKey]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []byte:
		return strings.TrimSpace(string(v))
	default:
		return ""
	}
}

// Persistent sessions serialize turns. HTTP fallback releases the turn before
// starting the HTTP request and shares that release with deferred cleanup.
func (e *CodexWebsocketsExecutor) acquireRequestSession(opts cliproxyexecutor.Options) (*codexWebsocketSession, func(error)) {
	sessionID := executionSessionIDFromOptions(opts)
	if sessionID == "" {
		return newEphemeralCodexWebsocketSession(), func(error) {}
	}
	sess := e.getOrCreateSession(sessionID)
	sess.reqMu.Lock()
	var release sync.Once
	return sess, func(result error) {
		release.Do(func() {
			// A dropped socket keeps Home alive through delivery and reconnect.
			// Only a transcript replay needs the selection beyond this turn.
			var finished cliproxyexecutor.ExecutionLifecycle
			sess.connMu.Lock()
			if sess.conn == nil && !cliproxyexecutor.IsUpstreamWebsocketReplayRequired(result) {
				finished, sess.lifecycle = sess.lifecycle, nil
			}
			sess.connMu.Unlock()
			if finished != nil {
				finished.End("upstream_disconnected")
			}
			sess.reqMu.Unlock()
		})
	}
}

func (e *CodexWebsocketsExecutor) getOrCreateSession(sessionID string) *codexWebsocketSession {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}
	if e == nil {
		return nil
	}
	store := e.store
	if store == nil {
		store = globalCodexWebsocketSessionStore
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.sessions == nil {
		store.sessions = make(map[string]*codexWebsocketSession)
	}
	if sess, ok := store.sessions[sessionID]; ok && sess != nil {
		return sess
	}
	sess := &codexWebsocketSession{
		sessionID:            sessionID,
		upstreamDisconnectCh: make(chan error, 1),
	}
	store.sessions[sessionID] = sess
	return sess
}

func (e *CodexWebsocketsExecutor) UpstreamDisconnectChan(sessionID string) <-chan error {
	sess := e.getOrCreateSession(sessionID)
	if sess == nil {
		return nil
	}
	return sess.upstreamDisconnectCh
}

func (e *CodexWebsocketsExecutor) UpstreamDisconnectGeneration(sessionID string) uint64 {
	sess := e.getOrCreateSession(sessionID)
	if sess == nil {
		return 0
	}
	sess.connMu.Lock()
	defer sess.connMu.Unlock()
	return sess.upstreamDisconnectGeneration
}

func (e *CodexWebsocketsExecutor) UpstreamGeneration(sessionID string) uint64 {
	sessionID = strings.TrimSpace(sessionID)
	if e == nil || sessionID == "" {
		return 0
	}
	store := e.store
	if store == nil {
		store = globalCodexWebsocketSessionStore
	}
	store.mu.Lock()
	sess := store.sessions[sessionID]
	store.mu.Unlock()
	if sess == nil {
		return 0
	}
	sess.connMu.Lock()
	generation := sess.upstreamGeneration
	sess.connMu.Unlock()
	return generation
}

func (e *CodexWebsocketsExecutor) DropUpstreamSession(sessionID string, reason string) {
	sessionID = strings.TrimSpace(sessionID)
	if e == nil || sessionID == "" {
		return
	}
	store := e.store
	if store == nil {
		store = globalCodexWebsocketSessionStore
	}
	store.mu.Lock()
	sess := store.sessions[sessionID]
	store.mu.Unlock()
	if sess == nil {
		return
	}
	sess.connMu.Lock()
	conn := sess.conn
	sess.connMu.Unlock()
	if conn == nil {
		return
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "upstream_session_dropped"
	}
	sess.dropUpstreamConn(e.Identifier(), conn, reason, nil, wsDropQuiet)
}

func (e *CodexWebsocketsExecutor) ensureUpstreamConn(ctx context.Context, auth *cliproxyauth.Auth, sess *codexWebsocketSession, authID string, wsURL string, headers http.Header, useSIWC bool) (*websocket.Conn, *websocketConnectionCloser, *http.Response, bool, error) {
	if errSession := sess.sessionError(); errSession != nil {
		return nil, nil, nil, false, errSession
	}
	proxyURL := executionProxyURL(ctx, sess.effectiveConfig(authID, e.cfg), auth)
	if staleConn, staleCloser, staleAuthID, staleWSURL, staleLifecycle := detachMismatchedWebsocketSessionConn(sess, authID, wsURL, proxyURL, useSIWC); staleConn != nil {
		sess.connMu.Lock()
		sess.upstreamGeneration++
		sess.connMu.Unlock()
		sess.logDisconnected(e.Identifier(), staleConn, staleAuthID, staleWSURL, "target_changed", nil)
		if staleCloser != nil {
			if errClose := staleCloser.Close(); errClose != nil {
				log.Errorf("codex websockets executor: close stale websocket error: %v", errClose)
			}
		}
		if staleLifecycle != nil {
			staleLifecycle.End("target_changed")
		}
	}

	sess.connMu.Lock()
	conn := sess.conn
	closer := sess.connCloser
	sess.connMu.Unlock()
	if conn != nil {
		logCodexWebsocketConnectedWithReused(sess, sess.sessionID, authID, wsURL, true)
		return conn, closer, nil, false, nil
	}

	dialProxyURL := executionProxyURL(ctx, e.cfg, auth)
	conn, closer, resp, errDial := e.dialCodexWebsocket(ctx, auth, wsURL, headers)
	if errDial != nil {
		return nil, closer, resp, false, errDial
	}

	sess.connMu.Lock()
	if errSession := sess.sessionError(); errSession != nil {
		sess.connMu.Unlock()
		if errClose := closer.Close(); errClose != nil {
			log.Errorf("codex websockets executor: close websocket error: %v", errClose)
		}
		closeHTTPResponseBody(resp, "codex websockets executor: closed session handshake")
		return nil, nil, nil, false, errSession
	}
	if sess.conn != nil && websocketSessionTargetMatches(sess, authID, wsURL, dialProxyURL, useSIWC) {
		previous := sess.conn
		previousCloser := sess.connCloser
		sess.connMu.Unlock()
		if errClose := closer.Close(); errClose != nil {
			log.Errorf("codex websockets executor: close websocket error: %v", errClose)
		}
		logCodexWebsocketConnectedWithReused(sess, sess.sessionID, authID, wsURL, true)
		return previous, previousCloser, nil, false, nil
	}
	sess.conn = conn
	sess.connCloser = closer
	sess.pendingHandshakeHeaders = resp.Header.Clone()
	sess.connCfg = e.cfg
	sess.multiAgentV2OptimizedConn = nil
	sess.wsURL = wsURL
	sess.authID = authID
	sess.proxyURL = dialProxyURL
	sess.useSIWC = useSIWC
	sess.connMu.Unlock()

	sess.configureConn(conn)
	go e.readUpstreamLoop(sess, conn)
	logCodexWebsocketConnectedWithReused(sess, sess.sessionID, authID, wsURL, false)
	return conn, closer, resp, true, nil
}

func (e *CodexWebsocketsExecutor) readUpstreamLoop(sess *codexWebsocketSession, conn *websocket.Conn) {
	if e == nil || sess == nil || conn == nil {
		return
	}
	for {
		extendCodexWebsocketReadDeadline(conn)
		msgType, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			if shouldRetryCodexWebsocketSend(mapCodexWebsocketReadError(errRead)) {
				errRead = codexWebsocketUpstreamResetError{cause: errRead}
			}
			sess.dropUpstreamConn(e.Identifier(), conn, "upstream_disconnected", errRead, wsDropReadError)
			return
		}
		if msgType == websocket.BinaryMessage {
			errBinary := fmt.Errorf("codex websockets executor: unexpected binary message")
			sess.dropUpstreamConn(e.Identifier(), conn, "unexpected_binary", errBinary, wsDropReadError)
			return
		}
		if msgType != websocket.TextMessage {
			continue
		}

		payload = bytes.TrimSpace(payload)
		if len(payload) > 0 {
			eventType := strings.Clone(helps.CodexResponseEventType(payload))
			if eventType != "" {
				sess.setLastEventType(conn, eventType)
			}
			// Control acknowledgements belong to the connection: a response terminal
			// event can arrive first and finish its per-response forwarding channel.
			if eventType == "response.interrupt.accepted" || eventType == "response.interrupt.failed" {
				sess.activeMu.Lock()
				var acknowledge func([]byte)
				if sess.responseStateConn == conn {
					acknowledge = sess.interruptAckHandler
				}
				sess.activeMu.Unlock()
				if acknowledge != nil {
					acknowledge(payload)
					continue
				}
			}
			// Track the running response before delivery: downstream may
			// still be processing this turn after its active read channel is
			// cleared, and interrupts arriving after the completion must not
			// forward while teardown is still pending. Terminal events only
			// end their own response; a duplex socket can reject a queued
			// create while another response is still running.
			//
			// Failure events (error, response.failed) use the duplex
			// attribution shapes: an explicit response id (response.id or
			// top-level response_id) ends only that response, while an
			// id-less failure ends the running one. Success terminals only
			// carry response.id, and one without an id is left unattributed,
			// as before.
			responseID := strings.Clone(ojson.GetBytesNoCopy(payload, "response.id").String())
			if eventType == "response.created" {
				parent := strings.Clone(ojson.GetBytesNoCopy(payload, "response.previous_response_id").String())
				sess.activeMu.Lock()
				if sess.responseStateConn == conn && sess.activeConn == conn && sess.activeCh != nil {
					if parent == "" {
						parent = sess.activeResponseID
					}
					if responseID != "" {
						sess.activeResponseID = responseID
						sess.activeResponseTerminal = false
					}
					if sess.duplexPendingCreates > 0 {
						sess.duplexPendingCreates--
					}
					sess.duplexWaitingParent = ""
					for id, accepted := range sess.duplexAcceptedSteers {
						if accepted.parent == parent && accepted.successorID == "" {
							accepted.successorID = responseID
							sess.duplexAcceptedSteers[id] = accepted
						}
					}
				}
				sess.activeMu.Unlock()
			} else if strings.HasPrefix(eventType, "response.steer.") {
				steerID := strings.Clone(ojson.GetBytesNoCopy(payload, "steer.id").String())
				steerParent := strings.Clone(ojson.GetBytesNoCopy(payload, "steer.previous_response_id").String())
				sess.activeMu.Lock()
				if sess.responseStateConn == conn && sess.activeConn == conn && sess.activeCh != nil {
					if steerParent == "" {
						steerParent = sess.activeResponseID
					}
					switch eventType {
					case "response.steer.accepted":
						if sess.duplexUnackSteers > 0 {
							sess.duplexUnackSteers--
						}
						if sess.duplexAcceptedSteers == nil {
							sess.duplexAcceptedSteers = make(map[string]codexDuplexAcceptedSteer)
						}
						sess.duplexAcceptedSteers[steerID] = codexDuplexAcceptedSteer{parent: steerParent}
					case "response.steer.failed":
						if _, accepted := sess.duplexAcceptedSteers[steerID]; accepted {
							delete(sess.duplexAcceptedSteers, steerID)
						} else if sess.duplexUnackSteers > 0 {
							sess.duplexUnackSteers--
						}
					case "response.steer.pending":
						sess.duplexWaitingParent = steerParent
					}
				}
				sess.activeMu.Unlock()
			} else if isTerminalEvent(eventType) {
				failure := eventType == "error" || eventType == "response.failed"
				if failure && responseID == "" {
					responseID = strings.Clone(ojson.GetBytesNoCopy(payload, "response_id").String())
				}
				if responseID != "" || failure {
					sess.activeMu.Lock()
					if sess.responseStateConn == conn {
						runningActive := sess.activeResponseID != "" && !sess.activeResponseTerminal
						terminalID := responseID
						if terminalID == "" && runningActive {
							// Id-less failure: the running response ended.
							terminalID = sess.activeResponseID
						}
						if terminalID != "" && eventType != "error" {
							// Match the pre-existing terminal-ID recording,
							// which never covered error events.
							sess.terminalResponseIDs[terminalID] = ""
						}
						if runningActive && terminalID != "" && sess.activeResponseID == terminalID {
							sess.activeResponseTerminal = true
						} else if failure {
							if sess.duplexPendingCreates > 0 {
								sess.duplexPendingCreates--
							} else if sess.activeResponseID == "" {
								sess.activeResponseTerminal = true
							}
						}
						if terminalID != "" {
							for id, accepted := range sess.duplexAcceptedSteers {
								if accepted.successorID == terminalID {
									delete(sess.duplexAcceptedSteers, id)
								}
							}
						}
					}
					sess.activeMu.Unlock()
				}
			}
		}

		ch, done := sess.activeForConn(conn)
		if ch == nil {
			continue
		}
		select {
		case ch <- codexWebsocketRead{conn: conn, payload: payload}:
		case <-done:
		}
	}
}

type websocketDropMode uint8

const (
	wsDropNotifyDownstream websocketDropMode = iota
	wsDropQuiet
	wsDropForRecovery
	wsDropReadError
)

func (sess *codexWebsocketSession) dropUpstreamConn(provider string, conn *websocket.Conn, reason string, err error, mode websocketDropMode) {
	if sess == nil || conn == nil {
		return
	}

	sess.connMu.Lock()
	if sess.conn != conn {
		sess.connMu.Unlock()
		return
	}
	authID := sess.authID
	wsURL := sess.wsURL
	closer := sess.connCloser
	sess.clearConnectionLocked()
	// Detach even when a queued completion lets the caller finish before reading the error.
	// Readers observe the new generation under connMu before reusing the session.
	notify := mode == wsDropNotifyDownstream
	keepLifecycle := mode == wsDropForRecovery
	if !keepLifecycle {
		closeErr := err
		if closeErr == nil {
			closeErr = fmt.Errorf("%s websockets executor: upstream connection dropped: %s", provider, reason)
		}
		hadReader := sess.closeActiveReadForConn(conn, closeErr)
		if mode == wsDropReadError {
			if hadReader {
				// Home cancels the turn when its lifecycle ends. Let the reader
				// deliver queued frames and the read result in order.
				keepLifecycle = true
			} else {
				_, reset := err.(codexWebsocketUpstreamResetError)
				notify = !reset
			}
		}
	}
	if notify {
		sess.upstreamDisconnectGeneration++
		sess.queueUpstreamDisconnectLocked(err, sess.upstreamDisconnectGeneration)
	} else {
		sess.upstreamGeneration++
	}
	var lifecycle cliproxyexecutor.ExecutionLifecycle
	if !keepLifecycle {
		lifecycle = sess.lifecycle
		sess.lifecycle = nil
	}
	sess.connMu.Unlock()
	sess.logDisconnected(provider, conn, authID, wsURL, reason, err)
	if closer != nil {
		if errClose := closer.Close(); errClose != nil {
			log.Errorf("%s websockets executor: close websocket error: %v", provider, errClose)
		}
	}
	if lifecycle != nil {
		lifecycle.End(reason)
	}
}

func (e *CodexWebsocketsExecutor) sessionStore() *codexWebsocketSessionStore {
	if e == nil {
		return nil
	}
	if e.store != nil {
		return e.store
	}
	return globalCodexWebsocketSessionStore
}

func (e *CodexWebsocketsExecutor) SharesExecutionSessionsWith(other cliproxyauth.ProviderExecutor) bool {
	if e == nil || other == nil {
		return false
	}
	store := e.sessionStore()
	if store == nil {
		return false
	}
	switch next := other.(type) {
	case *CodexWebsocketsExecutor:
		return next != nil && store == next.sessionStore()
	case *CodexAutoExecutor:
		return next != nil && next.wsExec != nil && store == next.wsExec.sessionStore()
	default:
		return false
	}
}

func (e *CodexWebsocketsExecutor) CloseAuthExecutionSessions(authID string) {
	if e == nil {
		return
	}
	closeCodexWebsocketSessionsInStoreForAuthID(e.sessionStore(), authID, "auth_removed")
}

func (e *CodexWebsocketsExecutor) CloseExecutionSession(sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if e == nil {
		return
	}
	if sessionID == "" {
		return
	}
	if sessionID == cliproxyauth.CloseAllExecutionSessionsID {
		e.closeAllExecutionSessions("executor_shutdown")
		return
	}

	store := e.sessionStore()
	store.mu.Lock()
	sess := store.sessions[sessionID]
	delete(store.sessions, sessionID)
	store.mu.Unlock()

	sess.close(e.Identifier(), "session_closed")
}

func (e *CodexWebsocketsExecutor) closeAllExecutionSessions(reason string) {
	if e == nil {
		return
	}

	store := e.store
	if store == nil {
		store = globalCodexWebsocketSessionStore
	}
	store.mu.Lock()
	sessions := make([]*codexWebsocketSession, 0, len(store.sessions))
	for sessionID, sess := range store.sessions {
		delete(store.sessions, sessionID)
		if sess != nil {
			sessions = append(sessions, sess)
		}
	}
	store.mu.Unlock()

	for i := range sessions {
		sessions[i].close(e.Identifier(), reason)
	}
}

func (sess *codexWebsocketSession) close(provider, reason string) {
	if sess == nil {
		return
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "session_closed"
	}
	sess.endSessionReads(fmt.Errorf("%s websockets executor: execution session closed", provider))

	sess.connMu.Lock()
	conn := sess.conn
	authID := sess.authID
	wsURL := sess.wsURL
	lifecycle := sess.lifecycle
	closer := sess.connCloser
	sess.lifecycle = nil
	sess.clearConnectionLocked()
	sess.connMu.Unlock()

	if conn != nil {
		sess.logDisconnected(provider, conn, authID, wsURL, reason, nil)
		if closer != nil {
			if errClose := closer.Close(); errClose != nil {
				log.Errorf("%s websockets executor: close websocket error: %v", provider, errClose)
			}
		}
	}
	if lifecycle != nil {
		lifecycle.End(reason)
	}
}

func sessionObjectKind(sess *codexWebsocketSession) string {
	if sess == nil {
		return "none"
	}
	if strings.TrimSpace(sess.sessionID) != "" {
		return "persistent"
	}
	return "ephemeral"
}

func logCodexWebsocketConnectedWithReused(sess *codexWebsocketSession, sessionID string, authID string, wsURL string, reused bool) {
	sessionStr := strings.TrimSpace(sessionID)
	sessionKind := sessionObjectKind(sess)
	if reused {
		log.Infof("codex websockets: upstream connected session=%s auth=%s url=%s session_object=%s reused=true", sessionStr, strings.TrimSpace(authID), strings.TrimSpace(wsURL), sessionKind)
		return
	}
	log.Infof("codex websockets: upstream connected session=%s auth=%s url=%s session_object=%s reused=false", sessionStr, strings.TrimSpace(authID), strings.TrimSpace(wsURL), sessionKind)
}

func isTerminalEvent(eventType string) bool {
	switch eventType {
	case "response.completed", "response.done", "response.incomplete", "response.failed", "error":
		return true
	default:
		return false
	}
}

func (sess *codexWebsocketSession) logDisconnected(provider string, conn *websocket.Conn, authID, wsURL, reason string, err error) {
	lastEvent := sess.getLastEventType(conn)
	sessionStr := strings.TrimSpace(sess.sessionID)
	sessionKind := sessionObjectKind(sess)
	terminalStatus := isTerminalEvent(lastEvent)
	if err != nil {
		if lastEvent != "" {
			log.Infof("%s websockets: upstream disconnected session=%s auth=%s url=%s session_object=%s reason=%s last_event=%s is_terminal=%t err=%v", provider, sessionStr, strings.TrimSpace(authID), strings.TrimSpace(wsURL), sessionKind, strings.TrimSpace(reason), lastEvent, terminalStatus, err)
			return
		}
		log.Infof("%s websockets: upstream disconnected session=%s auth=%s url=%s session_object=%s reason=%s is_terminal=false err=%v", provider, sessionStr, strings.TrimSpace(authID), strings.TrimSpace(wsURL), sessionKind, strings.TrimSpace(reason), err)
		return
	}
	if lastEvent != "" {
		log.Infof("%s websockets: upstream disconnected session=%s auth=%s url=%s session_object=%s reason=%s last_event=%s is_terminal=%t", provider, sessionStr, strings.TrimSpace(authID), strings.TrimSpace(wsURL), sessionKind, strings.TrimSpace(reason), lastEvent, terminalStatus)
		return
	}
	log.Infof("%s websockets: upstream disconnected session=%s auth=%s url=%s session_object=%s reason=%s is_terminal=false", provider, sessionStr, strings.TrimSpace(authID), strings.TrimSpace(wsURL), sessionKind, strings.TrimSpace(reason))
}

// CloseCodexWebsocketSessionsForAuthID closes all active Codex upstream websocket sessions
// associated with the supplied auth ID.
func CloseCodexWebsocketSessionsForAuthID(authID string, reason string) {
	closeCodexWebsocketSessionsInStoreForAuthID(globalCodexWebsocketSessionStore, authID, reason)
}

func closeCodexWebsocketSessionsInStoreForAuthID(store *codexWebsocketSessionStore, authID string, reason string) {
	authID = strings.TrimSpace(authID)
	if authID == "" || store == nil {
		return
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "auth_removed"
	}

	type sessionItem struct {
		sessionID string
		sess      *codexWebsocketSession
	}

	store.mu.Lock()
	items := make([]sessionItem, 0, len(store.sessions))
	for sessionID, sess := range store.sessions {
		items = append(items, sessionItem{sessionID: sessionID, sess: sess})
	}
	store.mu.Unlock()

	matches := make([]sessionItem, 0)
	for i := range items {
		sess := items[i].sess
		if sess == nil {
			continue
		}
		sess.connMu.Lock()
		sessAuthID := strings.TrimSpace(sess.authID)
		sess.connMu.Unlock()
		if sessAuthID == authID {
			matches = append(matches, items[i])
		}
	}
	if len(matches) == 0 {
		return
	}

	toClose := make([]*codexWebsocketSession, 0, len(matches))
	store.mu.Lock()
	for i := range matches {
		current, ok := store.sessions[matches[i].sessionID]
		if !ok || current == nil || current != matches[i].sess {
			continue
		}
		delete(store.sessions, matches[i].sessionID)
		toClose = append(toClose, current)
	}
	store.mu.Unlock()

	for i := range toClose {
		toClose[i].close("codex", reason)
	}
}
