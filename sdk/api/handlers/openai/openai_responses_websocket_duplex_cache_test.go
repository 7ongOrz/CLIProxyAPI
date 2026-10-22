package openai

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

func TestForwardResponsesWebsocketToolCacheOwnership(t *testing.T) {
	for _, tc := range []struct {
		name, originator string
		duplex           bool
		want             []string
	}{
		{"generic", "", false, []string{"done", "snapshot"}},
		{"codex", "codex-tui", false, []string{"done"}},
		{"duplex", "", true, nil},
		{"codex duplex", "codex-tui", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
			result := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
				if err != nil {
					result <- err
					return
				}
				defer func() { _ = conn.Close() }()
				ctx, _ := gin.CreateTestContext(w)
				ctx.Request = r
				var cache responsesWebsocketToolCache
				turn := cache.beginTurn(false)
				data := make(chan []byte, 6)
				data <- []byte(`{"type":"response.created","response":{"id":"r1"}}`)
				data <- []byte(`{"type":"response.output_item.added","item":{"type":"function_call","call_id":"pending","name":"shell","arguments":""}}`)
				data <- []byte(`{"type":"response.output_item.done","item":{"type":"function_call","call_id":"done","name":"shell","arguments":"{}"}}`)
				data <- []byte(`{"type":"response.completed","response":{"id":"r1","output":[{"type":"function_call","call_id":"snapshot","name":"shell","arguments":"{}"}]}}`)
				data <- []byte(`{"type":"response.created","response":{"id":"r2"}}`)
				data <- []byte(`{"type":"response.completed","response":{"id":"r2","output":[{"type":"function_call","call_id":"later","name":"shell","arguments":"{}"}]}}`)
				close(data)
				_, _, _, err = h.forwardResponsesWebsocket(ctx, newResponsesWebsocketWriter(conn), func(...interface{}) {}, data, nil, nil, newInMemoryWebsocketTimelineLog(), t.Name(), responsesWebsocketForwardOptions{
					duplexStream: func() bool { return tc.duplex }, toolCacheTurn: turn,
				})
				if err != nil && !errors.Is(err, websocket.ErrCloseSent) {
					result <- err
					return
				}
				var calls []string
				for _, key := range turn.calls.order {
					calls = append(calls, key.callID)
				}
				if !slices.Equal(calls, tc.want) {
					result <- fmt.Errorf("repair cache retained %v, want %v", calls, tc.want)
					return
				}
				result <- nil
			}))
			defer server.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), http.Header{"Originator": {tc.originator}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			for {
				if _, _, err = readResponsesWebsocketTestMessage(t, conn); err != nil {
					break
				}
			}
			if err = <-result; err != nil {
				t.Fatal(err)
			}
		})
	}
}
