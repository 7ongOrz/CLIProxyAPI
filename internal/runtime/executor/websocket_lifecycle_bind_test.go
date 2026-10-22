package executor

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestCodexWebsocketSessionBindsSameLifecycleAndConnectionOnce(t *testing.T) {
	conn := &websocket.Conn{}
	closer := newWebsocketConnectionCloser(conn)
	sess := &codexWebsocketSession{conn: conn, connCloser: closer}
	lifecycle := &trackedWebsocketLifecycle{}

	if errBind := sess.bindExecutionLifecycle(lifecycle, conn, closer); errBind != nil {
		t.Fatalf("first bindExecutionLifecycle() error = %v", errBind)
	}
	if errBind := sess.bindExecutionLifecycle(lifecycle, conn, closer); errBind != nil {
		t.Fatalf("second bindExecutionLifecycle() error = %v", errBind)
	}
	if got := lifecycle.binds.Load(); got != 1 {
		t.Fatalf("lifecycle Bind calls = %d, want 1 for the same lifecycle and connection", got)
	}
}

func TestCodexWebsocketSessionLifecycleClosesRecoveredConnection(t *testing.T) {
	server, _ := newWebsocketTargetServer(t)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn1, physical1 := newCloseCountingWebsocketConn(t, wsURL)
	closer1 := newWebsocketConnectionCloser(conn1)
	sess := &codexWebsocketSession{
		sessionID:  "recovered-lifecycle",
		conn:       conn1,
		connCloser: closer1,
		authID:     "auth-a",
		wsURL:      wsURL,
	}
	lifecycle := &trackedWebsocketLifecycle{}
	if errBind := sess.bindExecutionLifecycle(lifecycle, conn1, closer1); errBind != nil {
		t.Fatalf("bind first connection: %v", errBind)
	}

	sess.dropUpstreamConn("codex", conn1, "test_recovery", errors.New("connection reset"), wsDropForRecovery)
	if got := physical1.closes.Load(); got != 1 {
		t.Fatalf("first physical websocket closes = %d, want 1", got)
	}

	conn2, physical2 := newCloseCountingWebsocketConn(t, wsURL)
	closer2 := newWebsocketConnectionCloser(conn2)
	sess.connMu.Lock()
	sess.conn = conn2
	sess.connCloser = closer2
	sess.connMu.Unlock()
	if errBind := sess.bindExecutionLifecycle(lifecycle, conn2, closer2); errBind != nil {
		t.Fatalf("bind recovered connection: %v", errBind)
	}
	if got := lifecycle.binds.Load(); got != 1 {
		t.Fatalf("lifecycle Bind calls = %d, want 1 across recovered connections", got)
	}

	lifecycle.End("test_complete")
	if got := physical2.closes.Load(); got != 1 {
		t.Fatalf("recovered physical websocket closes = %d, want 1", got)
	}
	late := sess.activate(conn2)
	if sess.hasActiveReader(conn2) {
		t.Fatal("ended lifecycle accepted a new reader")
	}
	if _, err := sess.readPayload(t.Context(), conn2, late); err == nil {
		t.Fatal("late activation must return a connection error")
	}
	sess.connMu.Lock()
	defer sess.connMu.Unlock()
	if sess.conn != nil || sess.connCloser != nil || sess.lifecycle != nil {
		t.Fatalf("closed session state = conn:%v closer:%v lifecycle:%v, want detached", sess.conn, sess.connCloser, sess.lifecycle)
	}
}

func TestCodexWebsocketLifecycleEndReleasesActiveReader(t *testing.T) {
	server, _ := newWebsocketTargetServer(t)
	defer server.Close()
	conn, _ := newCloseCountingWebsocketConn(t, "ws"+strings.TrimPrefix(server.URL, "http"))
	closer := newWebsocketConnectionCloser(conn)
	sess := &codexWebsocketSession{conn: conn, connCloser: closer}
	t.Cleanup(func() { sess.close("codex", "test_complete") })
	lifecycle := &trackedWebsocketLifecycle{}
	if errBind := sess.bindExecutionLifecycle(lifecycle, conn, closer); errBind != nil {
		t.Fatalf("bind lifecycle: %v", errBind)
	}
	readCh := sess.activate(conn)
	_, activeDone := sess.activeForConn(conn)
	readerDone := make(chan struct{})
	executor := NewCodexWebsocketsExecutor(nil)
	go func() {
		defer close(readerDone)
		executor.readUpstreamLoop(sess, conn)
	}()

	lifecycle.End("execution_drained")
	select {
	case <-readerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream reader remained active after lifecycle ended")
	}
	select {
	case <-activeDone:
	default:
		t.Fatal("execution reader remained blocked after lifecycle closed its connection")
	}
	_, errRead := sess.readPayload(t.Context(), conn, readCh)
	if errRead == nil {
		t.Fatal("closed lifecycle must return a terminal read error")
	}
	var reset codexWebsocketUpstreamResetError
	if errors.As(errRead, &reset) {
		t.Fatalf("lifecycle termination returned a recoverable upstream reset: %v", errRead)
	}
}

func TestCodexWebsocketLifecycleReplacementPreservesActiveReader(t *testing.T) {
	server, _ := newWebsocketTargetServer(t)
	defer server.Close()
	conn, physical := newCloseCountingWebsocketConn(t, "ws"+strings.TrimPrefix(server.URL, "http"))
	closer := newWebsocketConnectionCloser(conn)
	sess := &codexWebsocketSession{conn: conn, connCloser: closer}
	t.Cleanup(func() { sess.close("codex", "test_complete") })
	previous := &trackedWebsocketLifecycle{}
	if errBind := sess.bindExecutionLifecycle(previous, conn, closer); errBind != nil {
		t.Fatalf("bind previous lifecycle: %v", errBind)
	}
	readCh := sess.activate(conn)
	_, activeDone := sess.activeForConn(conn)
	current := &trackedWebsocketLifecycle{}
	if errBind := sess.bindExecutionLifecycle(current, conn, closer); errBind != nil {
		t.Fatalf("bind current lifecycle: %v", errBind)
	}
	if activeCh, _ := sess.activeForConn(conn); activeCh != readCh {
		t.Fatal("lifecycle replacement must preserve the active reader")
	}
	select {
	case <-activeDone:
		t.Fatal("previous lifecycle ended the current reader")
	default:
	}
	if got := physical.closes.Load(); got != 0 {
		t.Fatalf("physical websocket closes after replacement = %d, want 0", got)
	}

	current.End("execution_drained")
	select {
	case <-activeDone:
	default:
		t.Fatal("current lifecycle must release its reader")
	}
	if got := physical.closes.Load(); got != 1 {
		t.Fatalf("physical websocket closes after drain = %d, want 1", got)
	}
}

func TestCodexWebsocketConnectionErrorKeepsSessionRecoverable(t *testing.T) {
	previous, peer := newTestWebsocketPair(t)
	sess := &codexWebsocketSession{conn: previous, connCloser: newWebsocketConnectionCloser(previous)}
	sess.configureConn(previous)
	_ = peer.Close()
	NewCodexWebsocketsExecutor(nil).readUpstreamLoop(sess, previous)

	current, _ := newTestWebsocketPair(t)
	sess.conn = current
	sess.connCloser = newWebsocketConnectionCloser(current)
	sess.configureConn(current)
	readCh := sess.activateCodex(current)
	if ch, _ := sess.activeForConn(current); ch != readCh {
		t.Fatal("replacement connection inherited a stale error")
	}
	sess.close("codex", "test_close")
	if _, err := sess.readPayload(t.Context(), current, readCh); err == nil || !strings.Contains(err.Error(), "execution session closed") {
		t.Fatalf("read error after session close = %v", err)
	}
}
