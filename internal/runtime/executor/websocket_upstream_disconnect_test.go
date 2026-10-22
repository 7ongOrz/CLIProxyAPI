package executor

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func newTestWebsocketPair(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()
	connected := make(chan *websocket.Conn, 1)
	var upgrader websocket.Upgrader
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		connected <- conn
	}))
	t.Cleanup(server.Close)
	conn, _, errDial := websocket.DefaultDialer.Dial("ws"+server.URL[len("http"):], nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	peer := <-connected
	t.Cleanup(func() {
		_ = conn.Close()
		_ = peer.Close()
	})
	return conn, peer
}

func TestWebsocketActivationAfterUpstreamDisconnect(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*codexWebsocketSession, *websocket.Conn)
		readLoop  func(*codexWebsocketSession, *websocket.Conn)
	}{
		{"codex", (*codexWebsocketSession).configureConn, NewCodexWebsocketsExecutor(nil).readUpstreamLoop},
		{"xai", configureXAIWebsocketConn, NewXAIWebsocketsExecutor(nil).readUpstreamLoop},
	} {
		for _, queue := range []string{"idle", "buffered", "full"} {
			t.Run(tc.name+"/"+queue, func(t *testing.T) {
				conn, peer := newTestWebsocketPair(t)
				sess := &codexWebsocketSession{conn: conn, connCloser: newWebsocketConnectionCloser(conn)}
				tc.configure(sess, conn)
				lifecycle := &trackedWebsocketLifecycle{}
				if err := sess.bindExecutionLifecycle(lifecycle, conn, sess.connCloser); err != nil {
					t.Fatal(err)
				}
				defer lifecycle.End("test_complete")

				var active chan codexWebsocketRead
				queued := 0
				switch queue {
				case "buffered":
					active = sess.activate(conn)
					queued = 1
				case "full":
					active = sess.activate(conn)
					queued = cap(active)
				}
				for range queued {
					active <- codexWebsocketRead{conn: conn, payload: []byte("queued")}
				}

				_ = peer.Close()
				done := make(chan struct{})
				go func() {
					tc.readLoop(sess, conn)
					close(done)
				}()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("upstream disconnect blocked the reader loop")
				}
				if sess.conn != nil {
					t.Fatal("disconnected socket is still attached")
				}
				if active == nil {
					if lifecycle.ends.Load() != 1 {
						t.Fatal("idle disconnect kept the Home selection")
					}
				} else if lifecycle.ends.Load() != 0 {
					t.Fatal("disconnect ended the Home selection before queued frames were delivered")
				}
				late := sess.activate(conn)
				if sess.hasActiveReader(conn) {
					t.Fatal("disconnected socket accepted a new reader")
				}
				_, disconnectErr := sess.readPayload(t.Context(), conn, late)
				if disconnectErr == nil {
					t.Fatal("expected the upstream disconnect error")
				}
				if tc.name == "codex" {
					if sess.upstreamGeneration != 1 {
						t.Fatalf("generation after reset = %d, want 1", sess.upstreamGeneration)
					}
					var reset codexWebsocketUpstreamResetError
					if !errors.As(disconnectErr, &reset) {
						t.Fatalf("expected a recoverable upstream reset, got %v", disconnectErr)
					}
				}

				if active == nil {
					return
				}
				for range queued {
					payload, errRead := sess.readPayload(t.Context(), conn, active)
					if errRead != nil || string(payload) != "queued" {
						t.Fatalf("queued read = %q, %v", payload, errRead)
					}
				}
				if _, errRead := sess.readPayload(t.Context(), conn, active); !errors.Is(errRead, disconnectErr) {
					t.Fatalf("error after draining = %v, want %v", errRead, disconnectErr)
				}
			})
		}
	}
}
