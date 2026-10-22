package openai

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/MoeForge/moego/base64"
	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	requestlogging "github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	codexexecutor "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v8/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executionregistry"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

type homeResponsesWebsocketDispatcher struct {
	calls        atomic.Int32
	authForModel func(string) *coreauth.Auth
}

func (*homeResponsesWebsocketDispatcher) HeartbeatOK() bool { return true }

func (d *homeResponsesWebsocketDispatcher) RPopAuth(_ context.Context, model string, _ string, _ http.Header, _ int) ([]byte, error) {
	d.calls.Add(1)
	auth := &coreauth.Auth{
		ID:       "home-responses-websocket-auth",
		Provider: "codex",
		Status:   coreauth.StatusActive,
		Attributes: map[string]string{
			"websockets": "true",
		},
	}
	if d.authForModel != nil {
		auth = d.authForModel(model)
	}
	return json.Marshal(auth)
}

func (*homeResponsesWebsocketDispatcher) AbortAmbiguousDispatch() {}

type homeResponsesWebsocketExecutor struct {
	calls              atomic.Int32
	metadata           []map[string]any
	payloads           [][]byte
	lifecycle          coreexecutor.ExecutionLifecycle
	dropCalls          int
	endLifecycleOnDrop bool
	mu                 sync.Mutex
	provider           string
	responses          [][]byte
}

func (e *homeResponsesWebsocketExecutor) Identifier() string {
	if e != nil && strings.TrimSpace(e.provider) != "" {
		return strings.TrimSpace(e.provider)
	}
	return "codex"
}

func (*homeResponsesWebsocketExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *homeResponsesWebsocketExecutor) ExecuteStream(_ context.Context, _ *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	call := int(e.calls.Add(1))
	e.mu.Lock()
	e.metadata = append(e.metadata, maps.Clone(opts.Metadata))
	e.payloads = append(e.payloads, bytes.Clone(req.Payload))
	payload := []byte(`{"type":"response.completed","response":{"id":"home-response","output":[]}}`)
	if len(e.responses) >= call {
		payload = e.responses[call-1]
	}
	e.lifecycle = opts.ExecutionLifecycle
	e.mu.Unlock()
	lifecycle, ok := opts.ExecutionLifecycle.(interface{ Retain() })
	if ok {
		lifecycle.Retain()
	}
	chunks := make(chan coreexecutor.StreamChunk, 1)
	chunks <- coreexecutor.StreamChunk{Payload: payload}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *homeResponsesWebsocketExecutor) DropUpstreamSession(_ string, reason string) {
	e.mu.Lock()
	e.dropCalls++
	lifecycle := e.lifecycle
	endLifecycle := e.endLifecycleOnDrop
	e.mu.Unlock()
	if endLifecycle && lifecycle != nil {
		lifecycle.End(reason)
	}
}

func (*homeResponsesWebsocketExecutor) Refresh(context.Context, *coreauth.Auth) (*coreauth.Auth, error) {
	return nil, errors.New("not implemented")
}

func (*homeResponsesWebsocketExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (*homeResponsesWebsocketExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func TestResponsesWebsocketHomeSelectedAuthCallbackPinsAndReusesFirstSelection(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const modelName = "home-control-plane-only-model"
	dispatcher := &homeResponsesWebsocketDispatcher{}
	executor := &homeResponsesWebsocketExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(&internalconfig.Config{Home: internalconfig.HomeConfig{Enabled: true}})
	manager.PublishHomeDispatch(dispatcher, executionregistry.New(), 1)
	manager.RegisterExecutor(executor)

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Errorf("close websocket: %v", errClose)
		}
	}()

	requests := []string{
		`{"type":"response.create","model":"` + modelName + `","input":[]}`,
		`{"type":"response.create","model":"` + modelName + `","input":[]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket request %d: %v", index+1, errWrite)
		}
		_, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read websocket response %d: %v", index+1, errRead)
		}
		if got := ojson.GetBytesNoCopy(payload, "type").String(); got != wsEventTypeCompleted {
			t.Fatalf("response %d type = %q, want %q: %s", index+1, got, wsEventTypeCompleted, payload)
		}
		if index == 0 {
			executor.mu.Lock()
			firstMetadata := maps.Clone(executor.metadata[0])
			executor.mu.Unlock()
			sessionID, _ := firstMetadata[coreexecutor.ExecutionSessionMetadataKey].(string)
			if _, ok := manager.GetExecutionSessionAuthByID(sessionID, "home-responses-websocket-auth"); !ok {
				t.Fatal("first selected-auth callback did not stage the session runtime auth")
			}
		}
	}

	executor.mu.Lock()
	metadata := append([]map[string]any(nil), executor.metadata...)
	executor.mu.Unlock()
	if len(metadata) != 2 {
		t.Fatalf("executor metadata calls = %d, want 2", len(metadata))
	}
	if got := metadata[1][coreexecutor.PinnedAuthMetadataKey]; got != "home-responses-websocket-auth" {
		t.Fatalf("second turn pinned auth metadata = %#v, want home selected auth (first metadata: %#v, second metadata: %#v)", got, metadata[0], metadata[1])
	}
	if got := dispatcher.calls.Load(); got != 1 {
		t.Fatalf("Home RPOP calls = %d, want 1 after selected-auth callback pin", got)
	}
	if got := executor.calls.Load(); got != 2 {
		t.Fatalf("executor calls = %d, want 2", got)
	}
}

func TestResponsesWebsocketHomeCompactKeepsPinnedUpstreamSession(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const modelName = "home-compact-pinned-model"
	dispatcher := &homeResponsesWebsocketDispatcher{}
	executor := &homeResponsesWebsocketExecutor{endLifecycleOnDrop: true}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(&internalconfig.Config{Home: internalconfig.HomeConfig{Enabled: true}})
	manager.PublishHomeDispatch(dispatcher, executionregistry.New(), 1)
	manager.RegisterExecutor(executor)

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()

	requests := []string{
		`{"type":"response.create","model":"` + modelName + `","input":[]}`,
		`{"type":"response.create","model":"` + modelName + `","previous_response_id":"home-response","input":[{"type":"context_compaction","encrypted_content":"summary"},{"type":"message","id":"msg-2"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket request %d: %v", index+1, errWrite)
		}
		_, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read websocket response %d: %v", index+1, errRead)
		}
		if got := ojson.GetBytes(payload, "type").String(); got != wsEventTypeCompleted {
			t.Fatalf("response %d type = %q, want %q: %s", index+1, got, wsEventTypeCompleted, payload)
		}
	}

	executor.mu.Lock()
	payloads := make([][]byte, len(executor.payloads))
	for index := range executor.payloads {
		payloads[index] = bytes.Clone(executor.payloads[index])
	}
	dropCalls := executor.dropCalls
	executor.mu.Unlock()
	if dropCalls != 0 {
		t.Fatalf("upstream drop calls = %d, want 0 for pinned Home compact", dropCalls)
	}
	if got := dispatcher.calls.Load(); got != 1 {
		t.Fatalf("Home RPOP calls = %d, want 1", got)
	}
	if len(payloads) != 2 {
		t.Fatalf("executor payload count = %d, want 2", len(payloads))
	}
	if got := ojson.GetBytes(payloads[1], "input.0.type").String(); got != "context_compaction" {
		t.Fatalf("compact input.0.type = %q, want context_compaction: %s", got, payloads[1])
	}
	if ojson.GetBytes(payloads[1], "previous_response_id").Exists() {
		t.Fatalf("compact replacement retained previous_response_id: %s", payloads[1])
	}
}

func TestResponsesWebsocketHomeProviderRouteRejectsUnsupportedCompactionReplay(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const sourceModel = "home-route-source"
	const targetModel = "claude-provider-route-target"
	dispatcher := &homeResponsesWebsocketDispatcher{
		authForModel: func(model string) *coreauth.Auth {
			if model == targetModel {
				return &coreauth.Auth{ID: "home-route-claude", Provider: "claude", Status: coreauth.StatusActive}
			}
			return &coreauth.Auth{
				ID:         "home-route-codex",
				Provider:   "codex",
				Status:     coreauth.StatusActive,
				Attributes: map[string]string{"websockets": "true"},
			}
		},
	}
	codexExecutor := &homeResponsesWebsocketExecutor{}
	claudeExecutor := &websocketDirectCaptureExecutor{provider: "claude"}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(&internalconfig.Config{Home: internalconfig.HomeConfig{Enabled: true}})
	manager.PublishHomeDispatch(dispatcher, executionregistry.New(), 1)
	manager.RegisterExecutor(codexExecutor)
	manager.RegisterExecutor(claudeExecutor)

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketProviderRouteHost{})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"input":[]}`, sourceModel))
	if errWrite := conn.WriteMessage(websocket.TextMessage, firstRequest); errWrite != nil {
		t.Fatalf("write first websocket request: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read first websocket response: %v", errRead)
	}

	routedRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"previous_response_id":"home-response","route_to_claude":true,"input":[{"type":"context_compaction","encrypted_content":"summary"},{"type":"message","id":"msg-routed"}]}`, sourceModel))
	if errWrite := conn.WriteMessage(websocket.TextMessage, routedRequest); errWrite != nil {
		t.Fatalf("write routed websocket request: %v", errWrite)
	}
	_, response, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read routed websocket response: %v", errRead)
	}
	if got := ojson.GetBytes(response, "type").String(); got != wsEventTypeError {
		t.Fatalf("routed response type = %q, want %q: %s", got, wsEventTypeError, response)
	}
	if !strings.Contains(ojson.GetBytes(response, "error.message").String(), "does not support compacted transcript replay") {
		t.Fatalf("routed compact error = %s", response)
	}

	payloads := claudeExecutor.Payloads()
	if len(payloads) != 0 {
		t.Fatalf("Claude received unsupported compact replay: %s", payloads[0])
	}
	codexExecutor.mu.Lock()
	codexDropCalls := codexExecutor.dropCalls
	codexExecutor.mu.Unlock()
	if codexDropCalls != 0 {
		t.Fatalf("Codex drop calls = %d, want 0 for routed Claude compact", codexDropCalls)
	}
}

func TestWebsocketReplayCloseRequiresTypedSignal(t *testing.T) {
	matched, payload := websocketClosePayloadForUpstreamError(coreexecutor.NewUpstreamWebsocketReplayRequiredError())
	if !matched || len(payload) == 0 {
		t.Fatalf("typed replay signal matched=%t payload_len=%d, want close payload", matched, len(payload))
	}
	if matched, _ := websocketClosePayloadForUpstreamError(&coreexecutor.WebsocketTranscriptReplayError{Reason: "read_error"}); matched {
		t.Fatal("transcript recovery requested a full HTTP replay")
	}
	spoofed := websocketPinnedFailoverStatusError{
		status: http.StatusUpgradeRequired,
		msg:    `{"error":{"code":"upstream_http_replay_required"}}`,
	}
	if matched, _ := websocketClosePayloadForUpstreamError(spoofed); matched {
		t.Fatal("untyped upstream error spoofed replay close")
	}
}

func TestResponsesWebsocketRequestRequiresCurrentUpstream(t *testing.T) {
	cases := []struct {
		name    string
		payload string
		want    bool
	}{
		{name: "incremental create", payload: `{"type":"response.create","previous_response_id":"resp-1","input":[]}`, want: true},
		{name: "append", payload: `{"type":"response.append","input":[]}`, want: true},
		{name: "full create", payload: `{"type":"response.create","input":[]}`, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := responsesWebsocketRequestRequiresCurrentUpstream([]byte(tc.payload)); got != tc.want {
				t.Fatalf("responsesWebsocketRequestRequiresCurrentUpstream() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestResponsesWebsocketNativePassthroughRequiresImmediatelyPreviousAuth(t *testing.T) {
	if !responsesWebsocketNativePassthroughAllowed(responsesWebsocketUpstreamModeWS, true, "auth-a", "auth-a") {
		t.Fatal("matching immediate websocket auth did not allow native passthrough")
	}
	if responsesWebsocketNativePassthroughAllowed(responsesWebsocketUpstreamModeWS, true, "auth-a", "auth-b") {
		t.Fatal("restored auth from an older provider session allowed native passthrough")
	}
	if responsesWebsocketNativePassthroughAllowed(responsesWebsocketUpstreamModeHTTP, true, "auth-a", "auth-a") {
		t.Fatal("HTTP mode allowed native websocket passthrough")
	}
}

func TestResponsesWebsocketWriterMirrorsUpstreamMessageTooBig(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		reason string
	}{
		{
			name: "raw close error",
			err: &websocket.CloseError{
				Code: websocket.CloseMessageTooBig,
				Text: "message too big",
			},
			reason: "message too big",
		},
		{
			name: "mapped stream error",
			err: websocketPinnedFailoverStatusError{
				status: http.StatusRequestEntityTooLarge,
				msg:    `{"error":{"message":"upstream websocket message too big","code":"message_too_big"}}`,
			},
			reason: "upstream websocket message too big",
		},
		{
			name: "multibyte reason stays valid",
			err: &websocket.CloseError{
				Code: websocket.CloseMessageTooBig,
				Text: strings.Repeat("🙂", 31),
			},
			reason: strings.Repeat("🙂", 30),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			serverErr := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
				if err != nil {
					serverErr <- err
					return
				}
				defer func() { _ = conn.Close() }()
				matched, errWrite := newResponsesWebsocketWriter(conn).closeForUpstreamError(tt.err)
				if !matched && errWrite == nil {
					errWrite = errors.New("message-too-big error did not match")
				}
				serverErr <- errWrite
			}))
			defer server.Close()

			wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
			conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				t.Fatalf("dial websocket: %v", err)
			}
			defer func() { _ = conn.Close() }()

			if err = conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatalf("set read deadline: %v", err)
			}
			_, _, err = conn.ReadMessage()
			var closeErr *websocket.CloseError
			if !errors.As(err, &closeErr) {
				t.Fatalf("expected websocket close error, got %v", err)
			}
			if closeErr.Code != websocket.CloseMessageTooBig {
				t.Fatalf("expected close code 1009, got %d", closeErr.Code)
			}
			if closeErr.Text != tt.reason {
				t.Fatalf("expected close reason %q, got %q", tt.reason, closeErr.Text)
			}
			if err = <-serverErr; err != nil {
				t.Fatalf("close server websocket: %v", err)
			}
		})
	}
}

func TestResponsesWebsocketGenericDisconnectDoesNotWaitForActiveDataWriter(t *testing.T) {
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		writer := newResponsesWebsocketWriter(conn)

		writer.writeMu.Lock()
		closeDone := make(chan struct{})
		go func() {
			writer.closeForUpstreamDisconnect(&websocket.CloseError{
				Code: websocket.CloseAbnormalClosure,
				Text: "unexpected EOF",
			}, nil)
			close(closeDone)
		}()

		select {
		case <-closeDone:
			writer.writeMu.Unlock()
			serverErrCh <- nil
		case <-time.After(time.Second):
			writer.writeMu.Unlock()
			serverErrCh <- errors.New("generic disconnect waited behind active data writer")
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err = conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, _, err = conn.ReadMessage(); err == nil {
		t.Fatal("client read succeeded, want connection closure")
	}
	if errServer := <-serverErrCh; errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestTruncateWebsocketCloseReason(t *testing.T) {
	tests := []struct {
		name     string
		reason   string
		maxBytes int
		want     string
	}{
		{
			name:     "non-positive limit",
			reason:   "message too big",
			maxBytes: 0,
			want:     "",
		},
		{
			name:     "short valid reason unchanged",
			reason:   "message too big",
			maxBytes: wsCloseReasonMaxBytes,
			want:     "message too big",
		},
		{
			name:     "long ascii reason",
			reason:   strings.Repeat("x", 1<<20),
			maxBytes: wsCloseReasonMaxBytes,
			want:     strings.Repeat("x", wsCloseReasonMaxBytes),
		},
		{
			name:     "long invalid reason",
			reason:   strings.Repeat("\xff", 1<<20),
			maxBytes: wsCloseReasonMaxBytes,
			want:     strings.Repeat("�", wsCloseReasonMaxBytes/utf8.RuneLen(utf8.RuneError)),
		},
		{
			name:     "multibyte rune does not fit",
			reason:   "ab🙂cd",
			maxBytes: 5,
			want:     "ab",
		},
		{
			name:     "invalid bytes become replacement runes",
			reason:   string([]byte{'a', 0xff, 0xfe, 'b'}),
			maxBytes: 8,
			want:     "a��b",
		},
		{
			name:     "invalid replacement does not cross limit",
			reason:   string([]byte{'a', 'b', 0xff, 'c'}),
			maxBytes: 4,
			want:     "ab",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := truncateWebsocketCloseReason(tt.reason, tt.maxBytes)
			if got != tt.want {
				t.Fatalf("truncateWebsocketCloseReason() = %q, want %q", got, tt.want)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("truncateWebsocketCloseReason() returned invalid UTF-8: %q", got)
			}
			if tt.maxBytes > 0 && len(got) > tt.maxBytes {
				t.Fatalf("truncateWebsocketCloseReason() returned %d bytes, limit %d", len(got), tt.maxBytes)
			}
		})
	}
}

func TestForwardResponsesWebsocketMirrorsMappedMessageTooBig(t *testing.T) {
	gin.SetMode(gin.TestMode)

	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r
		data := make(chan []byte)
		errCh := make(chan *interfaces.ErrorMessage, 1)
		errCh <- &interfaces.ErrorMessage{
			StatusCode: http.StatusRequestEntityTooLarge,
			Error: websocketPinnedFailoverStatusError{
				status: http.StatusRequestEntityTooLarge,
				msg:    `{"error":{"message":"upstream websocket message too big","code":"message_too_big"}}`,
			},
		}

		h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
		_, errMsg, _, errForward := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
		)
		if errMsg == nil || errMsg.StatusCode != http.StatusRequestEntityTooLarge {
			serverErrCh <- fmt.Errorf("forward error message = %#v, want status %d", errMsg, http.StatusRequestEntityTooLarge)
			return
		}
		if !errors.Is(errForward, websocket.ErrCloseSent) {
			serverErrCh <- fmt.Errorf("forward error = %v, want %v", errForward, websocket.ErrCloseSent)
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if err = conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	_, _, err = conn.ReadMessage()
	var closeErr *websocket.CloseError
	if !errors.As(err, &closeErr) {
		t.Fatalf("expected websocket close error, got %v", err)
	}
	if closeErr.Code != websocket.CloseMessageTooBig {
		t.Fatalf("close code = %d, want %d", closeErr.Code, websocket.CloseMessageTooBig)
	}
	if err = <-serverErrCh; err != nil {
		t.Fatalf("server error: %v", err)
	}
}

func TestForwardResponsesWebsocketMirrorsPayloadMessageTooBig(t *testing.T) {
	gin.SetMode(gin.TestMode)

	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r
		data := make(chan []byte, 1)
		errCh := make(chan *interfaces.ErrorMessage)
		data <- []byte(`{"type":"error","status":413,"error":{"message":"upstream websocket message too big","code":"message_too_big"}}`)
		close(data)
		close(errCh)

		h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
		_, errMsg, _, errForward := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
		)
		if errMsg == nil || errMsg.StatusCode != http.StatusRequestEntityTooLarge {
			serverErrCh <- fmt.Errorf("forward error message = %#v, want status %d", errMsg, http.StatusRequestEntityTooLarge)
			return
		}
		if !errors.Is(errForward, websocket.ErrCloseSent) {
			serverErrCh <- fmt.Errorf("forward error = %v, want %v", errForward, websocket.ErrCloseSent)
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if err = conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	_, _, err = conn.ReadMessage()
	var closeErr *websocket.CloseError
	if !errors.As(err, &closeErr) {
		t.Fatalf("expected websocket close error, got %v", err)
	}
	if closeErr.Code != websocket.CloseMessageTooBig {
		t.Fatalf("close code = %d, want %d", closeErr.Code, websocket.CloseMessageTooBig)
	}
	if err = <-serverErrCh; err != nil {
		t.Fatalf("server error: %v", err)
	}
}

type websocketCaptureExecutor struct {
	mu          sync.Mutex
	streamCalls int
	payloads    [][]byte
	responses   [][]byte
	authIDs     []string
}

type websocketProviderCaptureExecutor struct {
	provider string
	websocketCaptureExecutor
}

type websocketPrewarmRetryExecutor struct {
	websocketProviderCaptureExecutor
	failFirst bool
}

func (e *websocketPrewarmRetryExecutor) ExecuteStream(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	if e.failFirst && e.streamCalls == 0 {
		e.streamCalls++
		e.payloads = append(e.payloads, bytes.Clone(req.Payload))
		chunks := make(chan coreexecutor.StreamChunk, 1)
		chunks <- coreexecutor.StreamChunk{Err: websocketPinnedFailoverStatusError{status: http.StatusBadRequest, msg: "retry diagnostic"}}
		close(chunks)
		return &coreexecutor.StreamResult{Chunks: chunks}, nil
	}
	return e.websocketCaptureExecutor.ExecuteStream(ctx, auth, req, opts)
}

type websocketProviderRouteHost struct{}

func (*websocketProviderRouteHost) HasModelRouters() bool { return true }

func (*websocketProviderRouteHost) RouteModel(_ context.Context, req pluginapi.ModelRouteRequest) (pluginapi.ModelRouteResponse, bool) {
	for _, provider := range []string{"xai", "codex", "claude", "kimi", "meta", "openai-compatibility", "openai-compatible-custom"} {
		if ojson.GetBytes(req.Body, "route_to_"+provider).Bool() {
			return pluginapi.ModelRouteResponse{
				Handled:     true,
				TargetKind:  pluginapi.ModelRouteTargetProvider,
				Target:      provider,
				TargetModel: provider + "-provider-route-target",
			}, true
		}
	}
	return pluginapi.ModelRouteResponse{}, false
}

func readResponsesWebsocketTestMessage(t *testing.T, conn *websocket.Conn) (int, []byte, error) {
	t.Helper()
	if conn == nil {
		t.Fatal("websocket connection is nil")
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set websocket read deadline: %v", err)
	}
	msgType, payload, err := conn.ReadMessage()
	_ = conn.SetReadDeadline(time.Time{})
	return msgType, payload, err
}

func sendResponsesWebsocketTestPrewarm(t *testing.T, conn *websocket.Conn, request string) string {
	t.Helper()
	if err := conn.WriteMessage(websocket.TextMessage, []byte(request)); err != nil {
		t.Fatal(err)
	}
	_, created, err := readResponsesWebsocketTestMessage(t, conn)
	if err != nil || ojson.GetBytesNoCopy(created, "type").String() != "response.created" {
		t.Fatalf("warmup creation = %s, err = %v", created, err)
	}
	parent := ojson.GetBytesNoCopy(created, "response.id").String()
	_, completed, err := readResponsesWebsocketTestMessage(t, conn)
	if err != nil || ojson.GetBytesNoCopy(completed, "type").String() != wsEventTypeCompleted ||
		ojson.GetBytesNoCopy(completed, "response.id").String() != parent || !strings.HasPrefix(parent, "resp_prewarm_") {
		t.Fatalf("warmup completion for %q = %s, err = %v", parent, completed, err)
	}
	if ojson.GetBytesNoCopy(completed, "response.output").Raw != "[]" || ojson.GetBytesNoCopy(completed, "response.usage.total_tokens").Int() != 0 {
		t.Fatalf("unexpected output or usage from local prewarm: %s", completed)
	}
	return parent
}

func receiveResponsesWebsocketTestError(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server result")
		return nil
	}
}

func newResponsesWebsocketProviderTestConn(
	t *testing.T,
	codexExecutor coreauth.ProviderExecutor,
	xaiExecutor coreauth.ProviderExecutor,
	suffix string,
) (*websocket.Conn, string, string) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(codexExecutor)
	manager.RegisterExecutor(xaiExecutor)
	codexModel := "codex-" + suffix
	xaiModel := "xai-" + suffix
	auths := []*coreauth.Auth{
		{
			ID:         "auth-" + codexModel,
			Provider:   "codex",
			Status:     coreauth.StatusActive,
			Attributes: map[string]string{"websockets": "true"},
		},
		{
			ID:         "auth-" + xaiModel,
			Provider:   "xai",
			Status:     coreauth.StatusActive,
			Attributes: map[string]string{"websockets": "true"},
		},
	}
	for _, auth := range auths {
		if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("Register %s auth: %v", auth.Provider, errRegister)
		}
		model := codexModel
		if auth.Provider == "xai" {
			model = xaiModel
		}
		registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: model}})
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			registry.GetGlobalRegistry().UnregisterClient(auth.ID)
		}
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, codexModel, xaiModel
}

func readResponsesWebsocketTestEvent(t *testing.T, conn *websocket.Conn, want string) []byte {
	t.Helper()
	_, payload, err := readResponsesWebsocketTestMessage(t, conn)
	if err != nil {
		t.Fatalf("read %s: %v", want, err)
	}
	if got := ojson.GetBytesNoCopy(payload, "type").String(); got != want {
		t.Fatalf("response type = %q, want %q: %s", got, want, payload)
	}
	return payload
}

func sendResponsesWebsocketTestRequest(t *testing.T, conn *websocket.Conn, request string, events ...string) []byte {
	t.Helper()
	if err := conn.WriteMessage(websocket.TextMessage, []byte(request)); err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		readResponsesWebsocketTestEvent(t, conn, event)
	}
	return readResponsesWebsocketTestEvent(t, conn, wsEventTypeCompleted)
}

func waitResponsesWebsocketReadyForDisconnect(t *testing.T, conn *websocket.Conn) <-chan error {
	t.Helper()
	pongCh := make(chan struct{}, 1)
	conn.SetPongHandler(func(appData string) error {
		if appData == "disconnect-ready" {
			pongCh <- struct{}{}
		}
		return nil
	})
	readErrCh := make(chan error, 1)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	go func() {
		_, _, errRead := conn.ReadMessage()
		readErrCh <- errRead
	}()
	if errWrite := conn.WriteControl(websocket.PingMessage, []byte("disconnect-ready"), time.Now().Add(time.Second)); errWrite != nil {
		t.Fatalf("write readiness ping: %v", errWrite)
	}
	select {
	case <-pongCh:
	case errRead := <-readErrCh:
		t.Fatalf("websocket closed before disconnect: %v", errRead)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for readiness pong")
	}
	return readErrCh
}

type websocketCompactionCaptureExecutor struct {
	websocketCaptureExecutor
	compactPayload []byte
	dropReasons    []string
}

type orderedWebsocketSelector struct {
	mu     sync.Mutex
	order  []string
	cursor int
}

func (s *orderedWebsocketSelector) Pick(_ context.Context, _ string, _ string, _ coreexecutor.Options, auths []*coreauth.Auth) (*coreauth.Auth, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(auths) == 0 {
		return nil, errors.New("no auth available")
	}
	for len(s.order) > 0 && s.cursor < len(s.order) {
		authID := strings.TrimSpace(s.order[s.cursor])
		s.cursor++
		for _, auth := range auths {
			if auth != nil && auth.ID == authID {
				return auth, nil
			}
		}
	}
	for _, auth := range auths {
		if auth != nil {
			return auth, nil
		}
	}
	return nil, errors.New("no auth available")
}

type websocketAuthCaptureExecutor struct {
	mu      sync.Mutex
	authIDs []string
}

type websocketPinnedFailoverExecutor struct {
	mu         sync.Mutex
	failStatus int
	authIDs    []string
	calls      map[string]int
	payloads   map[string][][]byte
}

type websocketBootstrapFallbackExecutor struct {
	mu       sync.Mutex
	authIDs  []string
	payloads map[string][][]byte
}

type websocketDirectCaptureExecutor struct {
	mu                        sync.Mutex
	provider                  string
	streamItems               bool
	failStatus                int
	failWebsocketStatus       int
	authIDs                   []string
	callerScopes              []string
	models                    []string
	payloads                  [][]byte
	downstreamWebsocket       []bool
	requiredUpstreamWebsocket []bool
	started                   chan struct{}
	release                   <-chan struct{}
	done                      chan struct{}
	doneOnce                  sync.Once
}

type websocketCanonicalRollbackExecutor struct {
	mu       sync.Mutex
	payloads [][]byte
	calls    int
	// failErr overrides the default second-call failure when set.
	failErr error
}

type websocketReplayAttempt struct {
	chunks []coreexecutor.StreamChunk
	err    error
}

type websocketGenerationReplayExecutor struct {
	websocketCaptureExecutor
	generation uint64
	attempts   []websocketReplayAttempt
}

type websocketGenerationDropExecutor struct {
	*websocketGenerationReplayExecutor
	dropCalls int
}

type websocketPinnedFailoverStatusError struct {
	status int
	msg    string
}

func (e websocketPinnedFailoverStatusError) Error() string { return e.msg }

func (e websocketPinnedFailoverStatusError) StatusCode() int { return e.status }

func (e *websocketGenerationReplayExecutor) Identifier() string { return "codex" }

func (e *websocketGenerationReplayExecutor) UpstreamGeneration(string) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.generation
}

func (e *websocketGenerationReplayExecutor) BumpGeneration() {
	e.mu.Lock()
	e.generation++
	e.mu.Unlock()
}

func (e *websocketGenerationDropExecutor) DropUpstreamSession(string, string) {
	e.mu.Lock()
	e.generation++
	e.dropCalls++
	e.mu.Unlock()
}

func (e *websocketGenerationDropExecutor) DropCalls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.dropCalls
}

func (e *websocketGenerationReplayExecutor) ExecuteStream(_ context.Context, _ *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	e.mu.Lock()
	index := len(e.payloads)
	e.payloads = append(e.payloads, bytes.Clone(req.Payload))
	e.mu.Unlock()

	if index >= len(e.attempts) {
		return nil, fmt.Errorf("unexpected upstream attempt %d", index+1)
	}
	attempt := e.attempts[index]
	if attempt.err != nil {
		return nil, attempt.err
	}
	chunks := make(chan coreexecutor.StreamChunk, len(attempt.chunks))
	for _, chunk := range attempt.chunks {
		chunks <- chunk
	}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func websocketReplaySuccess(n int) websocketReplayAttempt {
	item := fmt.Sprintf(`{"type":"message","role":"assistant","id":"out-%d","content":[{"type":"output_text","text":"ok"}]}`, n)
	return websocketReplayAttempt{chunks: []coreexecutor.StreamChunk{
		{Payload: []byte(`{"type":"response.output_item.done","output_index":0,"item":` + item + `}`)},
		{Payload: []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp-%d","output":[%s]}}`, n, item))},
	}}
}

func (e *websocketGenerationReplayExecutor) Payloads() [][]byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([][]byte, len(e.payloads))
	for i := range e.payloads {
		out[i] = bytes.Clone(e.payloads[i])
	}
	return out
}

func newResponsesWebsocketReplayTestConn(t *testing.T, executor coreauth.ProviderExecutor) *websocket.Conn {
	t.Helper()
	gin.SetMode(gin.TestMode)
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-codex",
		Provider:   executor.Identifier(),
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{
		"User-Agent": []string{"codex_cli_rs/1.0"},
		"Session-Id": []string{t.Name()},
	})
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	t.Cleanup(func() {
		if errClose := conn.Close(); errClose != nil {
			t.Errorf("close websocket: %v", errClose)
		}
	})
	return conn
}

func (e *websocketBootstrapFallbackExecutor) Identifier() string { return "test-provider" }

func (e *websocketBootstrapFallbackExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketBootstrapFallbackExecutor) ExecuteStream(_ context.Context, auth *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	authID := ""
	if auth != nil {
		authID = auth.ID
	}

	e.mu.Lock()
	if e.payloads == nil {
		e.payloads = make(map[string][][]byte)
	}
	e.authIDs = append(e.authIDs, authID)
	e.payloads[authID] = append(e.payloads[authID], bytes.Clone(req.Payload))
	e.mu.Unlock()

	chunks := make(chan coreexecutor.StreamChunk, 1)
	if authID == "auth-ws" {
		chunks <- coreexecutor.StreamChunk{Err: websocketPinnedFailoverStatusError{
			status: http.StatusUpgradeRequired,
			msg:    `{"error":{"message":"websocket bootstrap failed","type":"server_error","code":"ws_failed"}}`,
		}}
		close(chunks)
		return &coreexecutor.StreamResult{Chunks: chunks}, nil
	}

	chunks <- coreexecutor.StreamChunk{Payload: []byte(`{"type":"response.completed","response":{"id":"resp-http","output":[{"type":"message","id":"out-http"}]}}`)}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *websocketBootstrapFallbackExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *websocketBootstrapFallbackExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketBootstrapFallbackExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func (e *websocketBootstrapFallbackExecutor) AuthIDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.authIDs...)
}

func (e *websocketBootstrapFallbackExecutor) Payloads(authID string) [][]byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	src := e.payloads[authID]
	out := make([][]byte, len(src))
	for i := range src {
		out[i] = bytes.Clone(src[i])
	}
	return out
}

func (e *websocketDirectCaptureExecutor) Identifier() string {
	if e != nil && strings.TrimSpace(e.provider) != "" {
		return strings.TrimSpace(e.provider)
	}
	return "codex"
}

func (e *websocketDirectCaptureExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketDirectCaptureExecutor) ExecuteStream(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	authID := ""
	if auth != nil {
		authID = auth.ID
	}
	downstreamWebsocket := coreexecutor.DownstreamWebsocket(ctx)
	e.mu.Lock()
	e.authIDs = append(e.authIDs, authID)
	if opts.WebsocketCallerScope != nil {
		e.callerScopes = append(e.callerScopes, *opts.WebsocketCallerScope)
	}
	e.models = append(e.models, req.Model)
	e.payloads = append(e.payloads, bytes.Clone(req.Payload))
	e.downstreamWebsocket = append(e.downstreamWebsocket, downstreamWebsocket)
	e.requiredUpstreamWebsocket = append(e.requiredUpstreamWebsocket, coreexecutor.RequiredUpstreamWebsocket(ctx))
	count := len(e.payloads)
	failStatus := e.failStatus
	if downstreamWebsocket && e.failWebsocketStatus > 0 {
		failStatus = e.failWebsocketStatus
	}
	started := e.started
	release := e.release
	e.mu.Unlock()

	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if release != nil {
		<-release
	}

	chunks := make(chan coreexecutor.StreamChunk, 2)
	if failStatus > 0 {
		chunks <- coreexecutor.StreamChunk{Err: websocketPinnedFailoverStatusError{
			status: failStatus,
			msg:    `{"error":{"message":"routed provider failed","type":"authentication_error","code":"invalid_api_key"}}`,
		}}
		close(chunks)
		return &coreexecutor.StreamResult{Chunks: chunks}, nil
	}
	responseID := fmt.Sprintf("resp-%d", count)
	output := fmt.Sprintf(`[{"type":"message","id":"out-%d"}]`, count)
	if e.streamItems {
		chunks <- coreexecutor.StreamChunk{Payload: []byte(fmt.Sprintf(`{"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"out-%d"}}`, count))}
		output = "[]"
	}
	chunks <- coreexecutor.StreamChunk{Payload: []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"output":%s}}`, responseID, output))}
	close(chunks)
	if count >= 2 && e.done != nil {
		e.doneOnce.Do(func() {
			close(e.done)
		})
	}
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *websocketDirectCaptureExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *websocketDirectCaptureExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketDirectCaptureExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func (e *websocketDirectCaptureExecutor) Payloads() [][]byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([][]byte, len(e.payloads))
	for i := range e.payloads {
		out[i] = bytes.Clone(e.payloads[i])
	}
	return out
}

func (e *websocketDirectCaptureExecutor) AuthIDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.authIDs...)
}

func (e *websocketDirectCaptureExecutor) Models() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.models...)
}

func (e *websocketDirectCaptureExecutor) RequiredUpstreamWebsocketFlags() []bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]bool(nil), e.requiredUpstreamWebsocket...)
}

func (e *websocketDirectCaptureExecutor) DownstreamWebsocketFlags() []bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]bool(nil), e.downstreamWebsocket...)
}

func (e *websocketCanonicalRollbackExecutor) Identifier() string { return "xai" }

func (e *websocketCanonicalRollbackExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketCanonicalRollbackExecutor) ExecuteStream(_ context.Context, _ *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	e.mu.Lock()
	e.calls++
	call := e.calls
	e.payloads = append(e.payloads, bytes.Clone(req.Payload))
	failErr := e.failErr
	e.mu.Unlock()

	chunks := make(chan coreexecutor.StreamChunk, 1)
	if call == 2 {
		if failErr == nil {
			failErr = websocketPinnedFailoverStatusError{
				status: http.StatusBadRequest,
				msg:    `{"error":{"message":"bad turn","type":"invalid_request_error","code":"invalid_request"}}`,
			}
		}
		chunks <- coreexecutor.StreamChunk{Err: failErr}
		close(chunks)
		return &coreexecutor.StreamResult{Chunks: chunks}, nil
	}
	chunks <- coreexecutor.StreamChunk{Payload: []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp-%d","output":[{"type":"message","id":"out-%d"}]}}`, call, call))}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *websocketCanonicalRollbackExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *websocketCanonicalRollbackExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketCanonicalRollbackExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func (e *websocketCanonicalRollbackExecutor) Payloads() [][]byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([][]byte, len(e.payloads))
	for i := range e.payloads {
		out[i] = bytes.Clone(e.payloads[i])
	}
	return out
}

type websocketUpstreamDisconnectExecutor struct {
	mu                    sync.Mutex
	provider              string
	subscribed            chan string
	sessions              map[string]chan error
	generations           map[string]uint64
	payloads              [][]byte
	nextDisconnectReady   chan<- struct{}
	nextDisconnectRelease <-chan struct{}
}

type websocketUpstreamDisconnectTestEvent struct {
	cause      error
	generation uint64
	ready      chan<- struct{}
	release    <-chan struct{}
}

func (e websocketUpstreamDisconnectTestEvent) Error() string {
	if e.cause == nil {
		return "upstream websocket disconnected"
	}
	return e.cause.Error()
}

func (e websocketUpstreamDisconnectTestEvent) Unwrap() error {
	return e.cause
}

func (e websocketUpstreamDisconnectTestEvent) UpstreamDisconnectGeneration() uint64 {
	if e.ready != nil {
		select {
		case e.ready <- struct{}{}:
		default:
		}
	}
	if e.release != nil {
		<-e.release
	}
	return e.generation
}

func (e *websocketUpstreamDisconnectExecutor) Identifier() string {
	if provider := strings.TrimSpace(e.provider); provider != "" {
		return provider
	}
	return "codex"
}

func (e *websocketUpstreamDisconnectExecutor) UpstreamDisconnectChan(sessionID string) <-chan error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}
	e.mu.Lock()
	if e.sessions == nil {
		e.sessions = make(map[string]chan error)
	}
	ch, ok := e.sessions[sessionID]
	if !ok {
		ch = make(chan error, 1)
		e.sessions[sessionID] = ch
	}
	subscribed := e.subscribed
	e.mu.Unlock()

	if subscribed != nil {
		select {
		case subscribed <- sessionID:
		default:
		}
	}
	return ch
}

func (e *websocketUpstreamDisconnectExecutor) UpstreamDisconnectGeneration(sessionID string) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.generations[strings.TrimSpace(sessionID)]
}

func (e *websocketUpstreamDisconnectExecutor) DelayNextDisconnect(ready chan<- struct{}, release <-chan struct{}) {
	e.mu.Lock()
	e.nextDisconnectReady = ready
	e.nextDisconnectRelease = release
	e.mu.Unlock()
}

func (e *websocketUpstreamDisconnectExecutor) TriggerDisconnect(sessionID string, err error) bool {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return false
	}
	e.mu.Lock()
	ch := e.sessions[sessionID]
	if e.generations == nil {
		e.generations = make(map[string]uint64)
	}
	e.generations[sessionID]++
	event := websocketUpstreamDisconnectTestEvent{
		cause:      err,
		generation: e.generations[sessionID],
		ready:      e.nextDisconnectReady,
		release:    e.nextDisconnectRelease,
	}
	e.nextDisconnectReady = nil
	e.nextDisconnectRelease = nil
	e.mu.Unlock()
	if ch == nil {
		return false
	}
	select {
	case ch <- event:
		return true
	default:
	}
	select {
	case <-ch:
	default:
	}
	select {
	case ch <- event:
		return true
	default:
		return false
	}
}

func (e *websocketUpstreamDisconnectExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketUpstreamDisconnectExecutor) ExecuteStream(_ context.Context, _ *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	e.mu.Lock()
	e.payloads = append(e.payloads, bytes.Clone(req.Payload))
	e.mu.Unlock()
	chunks := make(chan coreexecutor.StreamChunk, 1)
	chunks <- coreexecutor.StreamChunk{Payload: []byte(`{"type":"response.completed","response":{"id":"resp-upstream","output":[{"type":"message","id":"out-upstream"}]}}`)}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *websocketUpstreamDisconnectExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *websocketUpstreamDisconnectExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketUpstreamDisconnectExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func (e *websocketUpstreamDisconnectExecutor) Payloads() [][]byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([][]byte, len(e.payloads))
	for i := range e.payloads {
		out[i] = bytes.Clone(e.payloads[i])
	}
	return out
}

func (e *websocketAuthCaptureExecutor) Identifier() string { return "test-provider" }

func (e *websocketAuthCaptureExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketAuthCaptureExecutor) ExecuteStream(_ context.Context, auth *coreauth.Auth, _ coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	e.mu.Lock()
	if auth != nil {
		e.authIDs = append(e.authIDs, auth.ID)
	}
	e.mu.Unlock()

	chunks := make(chan coreexecutor.StreamChunk, 1)
	chunks <- coreexecutor.StreamChunk{Payload: []byte(`{"type":"response.completed","response":{"id":"resp-upstream","output":[{"type":"message","id":"out-1"}]}}`)}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *websocketAuthCaptureExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *websocketAuthCaptureExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketAuthCaptureExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func (e *websocketAuthCaptureExecutor) AuthIDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.authIDs...)
}

func (e *websocketPinnedFailoverExecutor) Identifier() string { return "xai" }

func (e *websocketPinnedFailoverExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketPinnedFailoverExecutor) ExecuteStream(_ context.Context, auth *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	authID := ""
	if auth != nil {
		authID = auth.ID
	}

	e.mu.Lock()
	if e.calls == nil {
		e.calls = make(map[string]int)
	}
	if e.payloads == nil {
		e.payloads = make(map[string][][]byte)
	}
	e.authIDs = append(e.authIDs, authID)
	e.calls[authID]++
	call := e.calls[authID]
	e.payloads[authID] = append(e.payloads[authID], bytes.Clone(req.Payload))
	e.mu.Unlock()

	if authID == "auth-a" && call == 2 {
		chunks := make(chan coreexecutor.StreamChunk, 1)
		chunks <- coreexecutor.StreamChunk{Err: websocketPinnedFailoverStatusError{
			status: e.failStatus,
			msg:    fmt.Sprintf(`{"error":{"message":"credential failed","status":%d}}`, e.failStatus),
		}}
		close(chunks)
		return &coreexecutor.StreamResult{Chunks: chunks}, nil
	}

	chunks := make(chan coreexecutor.StreamChunk, 1)
	chunks <- coreexecutor.StreamChunk{Payload: []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp-%s-%d","output":[{"type":"message","id":"out-%s-%d"}]}}`, authID, call, authID, call))}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *websocketPinnedFailoverExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *websocketPinnedFailoverExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketPinnedFailoverExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func (e *websocketPinnedFailoverExecutor) AuthIDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.authIDs...)
}

func (e *websocketPinnedFailoverExecutor) Payloads(authID string) [][]byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	src := e.payloads[authID]
	out := make([][]byte, len(src))
	for i := range src {
		out[i] = bytes.Clone(src[i])
	}
	return out
}

func (e *websocketCaptureExecutor) Identifier() string { return "test-provider" }

func (e *websocketProviderCaptureExecutor) Identifier() string {
	if e != nil && strings.TrimSpace(e.provider) != "" {
		return strings.TrimSpace(e.provider)
	}
	return "test-provider"
}

func (e *websocketCaptureExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketCaptureExecutor) ExecuteStream(_ context.Context, auth *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.streamCalls++
	e.payloads = append(e.payloads, bytes.Clone(req.Payload))
	if auth != nil {
		e.authIDs = append(e.authIDs, auth.ID)
	}
	payload := []byte(`{"type":"response.completed","response":{"id":"resp-upstream","output":[{"type":"message","id":"out-1"}]}}`)
	if len(e.responses) >= e.streamCalls {
		payload = e.responses[e.streamCalls-1]
	}
	chunks := make(chan coreexecutor.StreamChunk, 1)
	chunks <- coreexecutor.StreamChunk{Payload: payload}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *websocketCaptureExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *websocketCaptureExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketCaptureExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func (*websocketCompactionCaptureExecutor) Identifier() string {
	return "codex"
}

func (e *websocketCompactionCaptureExecutor) Execute(_ context.Context, _ *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (coreexecutor.Response, error) {
	e.mu.Lock()
	e.compactPayload = bytes.Clone(req.Payload)
	e.mu.Unlock()
	if opts.Alt != "responses/compact" {
		return coreexecutor.Response{}, fmt.Errorf("unexpected non-compact execute alt: %q", opts.Alt)
	}
	return coreexecutor.Response{Payload: []byte(`{"id":"cmp-1","object":"response.compaction"}`)}, nil
}

func (e *websocketCompactionCaptureExecutor) DropUpstreamSession(_ string, reason string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.dropReasons = append(e.dropReasons, strings.TrimSpace(reason))
}

func TestNormalizeResponsesWebsocketRequestCreate(t *testing.T) {
	raw := []byte(`{"type":"response.create","model":"test-model","stream":false,"input":[{"type":"message","id":"msg-1"}]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, nil, nil, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytesNoCopy(normalized, "type").Exists() {
		t.Fatalf("normalized create request must not include type field")
	}
	if !ojson.GetBytesNoCopy(normalized, "stream").Bool() {
		t.Fatalf("normalized create request must force stream=true")
	}
	if ojson.GetBytesNoCopy(normalized, "model").String() != "test-model" {
		t.Fatalf("unexpected model: %s", ojson.GetBytesNoCopy(normalized, "model").String())
	}
}

func TestNormalizeResponseSubsequentRequestBoundsTranscriptAllocations(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("allocation budgets are not meaningful with race detector instrumentation")
	}

	makeInput := func(count int, role string) string {
		var input strings.Builder
		input.WriteByte('[')
		content := strings.Repeat("x", 1024)
		for index := 0; index < count; index++ {
			if index > 0 {
				input.WriteByte(',')
			}
			fmt.Fprintf(&input, `{"type":"message","role":%q,"id":"%s-%d","content":%q}`, role, role, index, content)
		}
		input.WriteByte(']')
		return input.String()
	}

	lastRequest := []byte(`{"model":"test-model","stream":true,"input":` + makeInput(128, "user") + `}`)
	lastResponseOutput := []byte(makeInput(64, "assistant"))
	raw := []byte(`{"type":"response.create","input":[{"type":"message","role":"user","id":"user-next","content":"continue"}]}`)
	inputBytes := len(lastRequest) + len(lastResponseOutput) + len(raw)

	result := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for index := 0; index < b.N; index++ {
			normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, false)
			if errMsg != nil {
				b.Fatalf("unexpected error: %v", errMsg.Error)
			}
			runtime.KeepAlive(normalized)
			runtime.KeepAlive(responsesWebsocketSnapshotWithoutCompactionTriggers(normalized))
		}
	})

	const maxAllocationMultiple = 14
	maxAllocatedBytes := int64(inputBytes * maxAllocationMultiple)
	t.Logf("normalization allocated %d bytes per operation for %d input bytes", result.AllocedBytesPerOp(), inputBytes)
	if allocatedBytes := result.AllocedBytesPerOp(); allocatedBytes > maxAllocatedBytes {
		t.Fatalf("normalizing %d input bytes allocated %d bytes per operation, want at most %d", inputBytes, allocatedBytes, maxAllocatedBytes)
	}
}

func TestResponsesWebsocketFallbackTurnBoundsTranscriptAllocations(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("allocation budgets are not meaningful with race detector instrumentation")
	}

	makeInput := func(count int, role string) string {
		var input strings.Builder
		input.WriteByte('[')
		content := strings.Repeat("x", 1024)
		for index := 0; index < count; index++ {
			if index > 0 {
				input.WriteByte(',')
			}
			fmt.Fprintf(&input, `{"type":"message","role":%q,"id":"%s-%d","content":%q}`, role, role, index, content)
		}
		input.WriteByte(']')
		return input.String()
	}

	lastRequest := []byte(`{"model":"test-model","stream":true,"input":` + makeInput(128, "user") + `}`)
	lastResponseOutput := []byte(makeInput(64, "assistant"))
	raw := []byte(`{"type":"response.create","input":[{"type":"message","role":"user","id":"user-next","content":"continue"}]}`)
	inputBytes := len(lastRequest) + len(lastResponseOutput) + len(raw)

	var cache responsesWebsocketToolCache
	result := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for index := 0; index < b.N; index++ {
			requestJSON, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, false)
			if errMsg != nil {
				b.Fatalf("unexpected error: %v", errMsg.Error)
			}
			requestJSON, turn := cache.prepareFallbackTurn(requestJSON, false)
			runtime.KeepAlive(responsesWebsocketSnapshotWithoutCompactionTriggers(requestJSON))
			runtime.KeepAlive(turn)
		}
	})

	const maxAllocationMultiple = 14
	maxAllocatedBytes := int64(inputBytes * maxAllocationMultiple)
	t.Logf("fallback turn allocated %d bytes per operation for %d input bytes", result.AllocedBytesPerOp(), inputBytes)
	if allocatedBytes := result.AllocedBytesPerOp(); allocatedBytes > maxAllocatedBytes {
		t.Fatalf("processing a fallback turn with %d input bytes allocated %d bytes per operation, want at most %d", inputBytes, allocatedBytes, maxAllocatedBytes)
	}
}

func TestResponsesWebsocketToolCacheScansDoNotCopyLargePayloads(t *testing.T) {
	var cache responsesWebsocketToolCache
	const maxAllocatedBytes = 256 << 10
	padding := strings.Repeat("x", 4<<20)

	requestPayload := []byte(fmt.Sprintf(
		`{"input":[{"type":"message","id":"message-1","call_id":"not-a-tool","content":%q},{"type":"function_call","id":"fc-1","call_id":"call-1","name":"lookup","arguments":"{}"},{"type":"function_call_output","id":"fco-1","call_id":"call-1","output":"ok"}]}`,
		padding,
	))
	t.Run("request", func(t *testing.T) {
		result := testing.Benchmark(func(b *testing.B) {
			b.ReportAllocs()
			for index := 0; index < b.N; index++ {
				payload, turn := cache.prepareFallbackTurn(requestPayload, false)
				runtime.KeepAlive(payload)
				runtime.KeepAlive(turn)
			}
		})
		t.Logf("request tool-cache scan allocated %d bytes per operation", result.AllocedBytesPerOp())
		if allocatedBytes := result.AllocedBytesPerOp(); allocatedBytes > maxAllocatedBytes {
			t.Fatalf("request tool-cache scan allocated %d bytes per operation, want at most %d", allocatedBytes, maxAllocatedBytes)
		}
	})

	responsePayload := []byte(fmt.Sprintf(
		`{"type":"response.completed","response":{"output":[{"type":"message","id":"message-1","content":%q},{"type":"function_call","id":"fc-1","call_id":"call-1","name":"lookup","arguments":"{}"}]}}`,
		padding,
	))
	t.Run("response", func(t *testing.T) {
		turn := cache.beginTurn(false)
		result := testing.Benchmark(func(b *testing.B) {
			b.ReportAllocs()
			for index := 0; index < b.N; index++ {
				turn.recordSnapshot(ojson.GetBytesNoCopy(responsePayload, "response.output"))
				runtime.KeepAlive(turn)
			}
		})
		t.Logf("response tool-cache scan allocated %d bytes per operation", result.AllocedBytesPerOp())
		if allocatedBytes := result.AllocedBytesPerOp(); allocatedBytes > maxAllocatedBytes {
			t.Fatalf("response tool-cache scan allocated %d bytes per operation, want at most %d", allocatedBytes, maxAllocatedBytes)
		}
	})
}

func TestResponsesWebsocketToolCacheScanPreservesJSONRequestSemantics(t *testing.T) {
	var cache responsesWebsocketToolCache
	t.Run("rejects trailing data", func(t *testing.T) {
		payload := []byte(`{"input":[{"type":"function_call","id":"fc-1","call_id":"call-1","name":"lookup","arguments":"{}"}]} trailing`)
		repaired, turn := cache.prepareFallbackTurn(payload, false)
		if !bytes.Equal(repaired, payload) {
			t.Fatalf("repaired payload = %s, want original malformed payload", repaired)
		}
		if len(turn.calls.byID) != 0 || len(turn.outputs.byID) != 0 {
			t.Fatalf("malformed payload recorded calls=%d outputs=%d, want none", len(turn.calls.byID), len(turn.outputs.byID))
		}
	})

	t.Run("uses last duplicate input", func(t *testing.T) {
		payload := []byte(`{"input":[{"type":"function_call","id":"fc-1","call_id":"call-1","name":"lookup","arguments":"{}"}],"input":[{"type":"message","id":"message-1","role":"user","content":"hello"}]}`)
		repaired, turn := cache.prepareFallbackTurn(payload, false)
		if !bytes.Equal(repaired, payload) {
			t.Fatalf("repaired payload = %s, want original payload", repaired)
		}
		if len(turn.calls.byID) != 0 || len(turn.outputs.byID) != 0 {
			t.Fatalf("duplicate input recorded calls=%d outputs=%d from the shadowed value, want none", len(turn.calls.byID), len(turn.outputs.byID))
		}
	})

	t.Run("repairs last case-insensitive duplicate input", func(t *testing.T) {
		payload := []byte(`{"input":[{"type":"message","id":"shadowed","role":"user","content":"ignore"}],"INPUT":[{"type":"function_call_output","id":"fco-1","call_id":"missing-call","output":"orphan"}]}`)
		repaired, _ := cache.prepareFallbackTurn(payload, false)
		var request struct {
			Input []json.RawMessage `json:"input"`
		}
		if errUnmarshal := json.Unmarshal(repaired, &request); errUnmarshal != nil {
			t.Fatalf("unmarshal repaired payload: %v", errUnmarshal)
		}
		if len(request.Input) != 0 {
			t.Fatalf("repaired effective input count = %d, want 0", len(request.Input))
		}
	})

	t.Run("repairs last exact duplicate input", func(t *testing.T) {
		payload := []byte(`{"input":[{"type":"message","id":"shadowed","role":"user","content":"ignore"}],"input":[{"type":"function_call_output","id":"fco-1","call_id":"missing-call","output":"orphan"}]}`)
		repaired, _ := cache.prepareFallbackTurn(payload, false)
		var request struct {
			Input []json.RawMessage `json:"input"`
		}
		if errUnmarshal := json.Unmarshal(repaired, &request); errUnmarshal != nil {
			t.Fatalf("unmarshal repaired payload: %v", errUnmarshal)
		}
		if len(request.Input) != 0 {
			t.Fatalf("repaired effective input count = %d, want 0", len(request.Input))
		}
	})

	t.Run("rejects invalid earlier duplicate input", func(t *testing.T) {
		payload := []byte(`{"input":{},"input":[{"type":"function_call","id":"fc-1","call_id":"call-1","name":"lookup","arguments":"{}"},{"type":"function_call_output","id":"fco-1","call_id":"call-1","output":"ok"}]}`)
		repaired, turn := cache.prepareFallbackTurn(payload, false)
		if !bytes.Equal(repaired, payload) {
			t.Fatalf("repaired payload = %s, want original payload with invalid duplicate input", repaired)
		}
		if len(turn.calls.byID) != 0 || len(turn.outputs.byID) != 0 {
			t.Fatalf("invalid duplicate input recorded calls=%d outputs=%d, want none", len(turn.calls.byID), len(turn.outputs.byID))
		}
	})
}

func TestNormalizeResponsesWebsocketRequestCreateWithHistory(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[{"type":"message","id":"msg-1"}]}`)
	lastResponseOutput := []byte(`[
		{"type":"function_call","id":"fc-1","call_id":"call-1"},
		{"type":"message","id":"assistant-1"}
	]`)
	raw := []byte(`{"type":"response.create","input":[{"type":"function_call_output","call_id":"call-1","id":"tool-out-1"}]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytesNoCopy(normalized, "type").Exists() {
		t.Fatalf("normalized subsequent create request must not include type field")
	}
	if ojson.GetBytesNoCopy(normalized, "model").String() != "test-model" {
		t.Fatalf("unexpected model: %s", ojson.GetBytesNoCopy(normalized, "model").String())
	}

	input := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(input) != 4 {
		t.Fatalf("merged input len = %d, want 4", len(input))
	}
	if input[0].Get("id").String() != "msg-1" ||
		input[1].Get("id").String() != "fc-1" ||
		input[2].Get("id").String() != "assistant-1" ||
		input[3].Get("id").String() != "tool-out-1" {
		t.Fatalf("unexpected merged input order")
	}
}

func TestNormalizeResponsesWebsocketRequestTreatsCodexFullCreateAsReplacement(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[{"type":"message","role":"user","id":"msg-1","content":"original prompt"}]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"assistant-1","content":"original answer"}
	]`)
	raw := []byte(`{
		"type":"response.create",
		"model":"test-model",
		"input":[{"type":"message","role":"user","id":"msg-edited","content":"edited prompt"}],
		"tools":[],
		"tool_choice":"auto",
		"parallel_tool_calls":true,
		"store":false,
		"stream":true,
		"include":[],
		"client_metadata":{
			"x-codex-installation-id":"install-1",
			"x-codex-window-id":"thread-1:0"
		}
	}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, false)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytes(normalized, "previous_response_id").Exists() {
		t.Fatalf("full Codex create must not reuse previous_response_id: %s", normalized)
	}
	input := ojson.GetBytes(normalized, "input").Array()
	if len(input) != 1 || input[0].Get("id").String() != "msg-edited" {
		t.Fatalf("full Codex create must replace stale transcript: %s", normalized)
	}
}

func TestNormalizeResponsesWebsocketRequestReplacesTranscriptWhenPendingOutputIsMissingWithoutIncrementalUpstream(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"instructions":"be helpful","input":[{"type":"message","id":"msg-1"}]}`)
	lastResponseOutput := []byte(`[
		{"type":"function_call","id":"fc-1","call_id":"call-1"}
	]`)
	raw := []byte(`{"type":"response.create","input":[{"type":"message","role":"user","id":"summary-1","content":"compacted summary"}]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, false)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytesNoCopy(normalized, "previous_response_id").Exists() {
		t.Fatalf("previous_response_id must not be set on a transcript replacement: %s", normalized)
	}
	input := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(input) != 1 || input[0].Get("id").String() != "summary-1" {
		t.Fatalf("replacement must not merge the stale turn with its unanswered function_call: %s", normalized)
	}
	if got := ojson.GetBytesNoCopy(normalized, "model").String(); got != "test-model" {
		t.Fatalf("model = %q, want test-model", got)
	}
	if got := ojson.GetBytesNoCopy(normalized, "instructions").String(); got != "be helpful" {
		t.Fatalf("instructions = %q, want be helpful", got)
	}
}

func TestNormalizeResponsesWebsocketRequestMergesWhenPendingOutputIsPresentWithoutIncrementalUpstream(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"instructions":"be helpful","input":[{"type":"message","id":"msg-1"}]}`)
	lastResponseOutput := []byte(`[
		{"type":"function_call","id":"fc-1","call_id":"call-1"}
	]`)
	raw := []byte(`{"type":"response.create","input":[{"type":"function_call_output","call_id":"call-1","id":"tool-out-1"}]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, false)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	input := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(input) != 3 || input[0].Get("id").String() != "msg-1" || input[1].Get("id").String() != "fc-1" || input[2].Get("id").String() != "tool-out-1" {
		t.Fatalf("answered pending call must keep the merged transcript: %s", normalized)
	}
}

func TestNormalizeResponsesWebsocketRequestReplacesCodexLocalCompactionTranscript(t *testing.T) {
	lastRequest := []byte(`{"model":"gpt-5.6-sol","stream":true,"instructions":"be helpful","input":[
		{"type":"message","role":"user","id":"old-user","content":[{"type":"input_text","text":"old prompt"}]},
		{"type":"function_call_output","id":"old-tool-output","call_id":"old-call","output":"old result"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"function_call","id":"old-tool-call","call_id":"old-call","name":"lookup","arguments":"{}"},
		{"type":"message","role":"assistant","id":"old-assistant","content":[{"type":"output_text","text":"old answer"}]}
	]`)
	raw := []byte(fmt.Sprintf(`{"type":"response.create","input":[
		{"type":"additional_tools","role":"developer","tools":[]},
		{"role":"developer","id":"initial-context","content":"workspace context"},
		{"type":"message","role":"user","id":"compacted-user","content":[{"type":"input_text","text":"retained context"}]},
		{"role":"user","id":"local-summary","content":%q},
		{"type":"message","role":"developer","id":"turn-context","content":[{"type":"input_text","text":"current workspace context"}]},
		{"role":"user","id":"incoming-user","content":"continue the task"}
	],"parallel_tool_calls":true,"client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":"true"}}`, codexLocalCompactionSummaryPrefix+"\nThe compacted summary."))

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, false)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytesNoCopy(normalized, "previous_response_id").Exists() {
		t.Fatalf("replacement request must not include previous_response_id: %s", normalized)
	}
	if got, want := ojson.GetBytesNoCopy(normalized, "input").Raw, ojson.GetBytesNoCopy(raw, "input").Raw; got != want {
		t.Fatalf("replacement input did not preserve the complete new transcript:\n got: %s\nwant: %s", got, want)
	}
	input := ojson.GetBytesNoCopy(normalized, "input").Array()
	wantIDs := []string{"", "initial-context", "compacted-user", "local-summary", "turn-context", "incoming-user"}
	if len(input) != len(wantIDs) {
		t.Fatalf("replacement input len = %d, want %d: %s", len(input), len(wantIDs), normalized)
	}
	for index, wantID := range wantIDs {
		if got := input[index].Get("id").String(); got != wantID {
			t.Fatalf("replacement input[%d].id = %q, want %q: %s", index, got, wantID, normalized)
		}
	}
	if got := input[0].Get("type").String(); got != "additional_tools" {
		t.Fatalf("input[0].type = %q, want additional_tools: %s", got, normalized)
	}
	if got := input[0].Get("role").String(); got != "developer" {
		t.Fatalf("input[0].role = %q, want developer: %s", got, normalized)
	}
	if tools := input[0].Get("tools"); !tools.IsArray() || len(tools.Array()) != 0 {
		t.Fatalf("input[0] empty tools array was not preserved: %s", normalized)
	}
	for _, staleID := range []string{"old-user", "old-tool-output", "old-tool-call", "old-assistant"} {
		if bytes.Contains(normalized, []byte(staleID)) {
			t.Fatalf("replacement input contains stale item %q: %s", staleID, normalized)
		}
	}
	if got := ojson.GetBytesNoCopy(normalized, "model").String(); got != "gpt-5.6-sol" {
		t.Fatalf("model = %q, want gpt-5.6-sol", got)
	}
	if got := ojson.GetBytesNoCopy(normalized, "instructions").String(); got != "be helpful" {
		t.Fatalf("instructions = %q, want be helpful", got)
	}
	if !ojson.GetBytesNoCopy(normalized, "stream").Bool() {
		t.Fatalf("stream must be enabled: %s", normalized)
	}
	if !ojson.GetBytesNoCopy(normalized, "parallel_tool_calls").Bool() {
		t.Fatalf("parallel_tool_calls was not preserved: %s", normalized)
	}
	if got := ojson.GetBytesNoCopy(normalized, "client_metadata.ws_request_header_x_openai_internal_codex_responses_lite").String(); got != "true" {
		t.Fatalf("Responses Lite client metadata = %q, want true: %s", got, normalized)
	}
}

func TestShouldReplaceWebsocketTranscriptCodexLocalCompactionSemantics(t *testing.T) {
	compactedInput := ojson.Parse(fmt.Sprintf(`[
		{"type":"message","role":"developer","content":[{"type":"input_text","text":"initial context"}]},
		{"type":"message","role":"user","content":[{"type":"input_text","text":"retained context"}]},
		{"type":"message","role":"user","content":[{"type":"input_text","text":%q}]}
	]`, codexLocalCompactionSummaryPrefix+"\nSummary body."))
	if !shouldReplaceWebsocketTranscript([]byte(`{"type":"response.create"}`), compactedInput, nil, nil) {
		t.Fatal("Codex local compaction input must replace the websocket transcript")
	}
	for _, request := range []string{
		`{"type":"response.create","previous_response_id":"resp-1"}`,
		`{"type":"response.create","previous_response_id":""}`,
		`{"type":"response.create","previous_response_id":null}`,
	} {
		if shouldReplaceWebsocketTranscript([]byte(request), compactedInput, nil, nil) {
			t.Fatalf("request carrying previous_response_id must not use the local compaction rule: %s", request)
		}
	}
	if shouldReplaceWebsocketTranscript([]byte(`{"type":"response.append"}`), compactedInput, nil, nil) {
		t.Fatal("response.append must not be treated as a full local compaction reset")
	}

	ordinaryInput := ojson.Parse(`[
		{"type":"message","role":"developer","content":"Please summarize future messages."},
		{"type":"message","role":"user","content":[{"type":"input_text","text":"Please create a compacted summary of this text."}]}
	]`)
	if shouldReplaceWebsocketTranscript([]byte(`{"type":"response.create"}`), ordinaryInput, nil, nil) {
		t.Fatal("ordinary user/developer input must not replace the transcript")
	}
}

func TestCodexLocalCompactionSummaryContentShapes(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    bool
	}{
		{name: "string content", content: fmt.Sprintf(`%q`, codexLocalCompactionSummaryPrefix+"\nSummary body."), want: true},
		{name: "multiple input text parts", content: fmt.Sprintf(`[{"type":"input_text","text":%q},{"type":"input_text","text":"\nSummary body."}]`, codexLocalCompactionSummaryPrefix), want: true},
		{name: "non-text part before summary", content: fmt.Sprintf(`[{"type":"input_image","image_url":"data:image/png;base64,AA=="},{"type":"input_text","text":%q}]`, codexLocalCompactionSummaryPrefix+"\nSummary body."), want: true},
		{name: "bare prefix", content: fmt.Sprintf(`%q`, codexLocalCompactionSummaryPrefix), want: false},
		{name: "prefix followed by space", content: fmt.Sprintf(`%q`, codexLocalCompactionSummaryPrefix+" Summary body."), want: false},
		{name: "summary after ordinary text", content: fmt.Sprintf(`[{"type":"input_text","text":"ordinary text"},{"type":"input_text","text":%q}]`, codexLocalCompactionSummaryPrefix+"\nSummary body."), want: false},
		{name: "developer summary", content: fmt.Sprintf(`%q`, codexLocalCompactionSummaryPrefix+"\nSummary body."), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			role := "user"
			if test.name == "developer summary" {
				role = "developer"
			}
			input := ojson.Parse(fmt.Sprintf(`[{"type":"message","role":%q,"content":%s}]`, role, test.content))
			if got := inputHasCodexLocalCompactionSummary(input); got != test.want {
				t.Fatalf("inputHasCodexLocalCompactionSummary() = %t, want %t", got, test.want)
			}
		})
	}
}

func TestCodexLocalCompactionSummaryAdditionalToolsConstraints(t *testing.T) {
	summary := fmt.Sprintf(`{"role":"user","content":%q}`, codexLocalCompactionSummaryPrefix+"\nSummary body.")
	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{name: "Responses Lite tools first", input: fmt.Sprintf(`[{"type":"additional_tools","role":"developer","tools":[{"type":"custom","name":"exec"}]},%s]`, summary), want: true},
		{name: "tools after message", input: fmt.Sprintf(`[%s,{"type":"additional_tools","role":"developer","tools":[{"type":"custom","name":"exec"}]}]`, summary)},
		{name: "tools with user role", input: fmt.Sprintf(`[{"type":"additional_tools","role":"user","tools":[{"type":"custom","name":"exec"}]},%s]`, summary)},
		{name: "tools missing array", input: fmt.Sprintf(`[{"type":"additional_tools","role":"developer"},%s]`, summary)},
		{name: "tools not array", input: fmt.Sprintf(`[{"type":"additional_tools","role":"developer","tools":{}},%s]`, summary)},
		{name: "tools empty", input: fmt.Sprintf(`[{"type":"additional_tools","role":"developer","tools":[]},%s]`, summary), want: true},
		{name: "malformed tool", input: fmt.Sprintf(`[{"type":"additional_tools","role":"developer","tools":[null]},%s]`, summary)},
		{name: "arbitrary input item", input: fmt.Sprintf(`[{"type":"unknown","role":"developer"},%s]`, summary)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := inputHasCodexLocalCompactionSummary(ojson.Parse(test.input)); got != test.want {
				t.Fatalf("inputHasCodexLocalCompactionSummary() = %t, want %t", got, test.want)
			}
		})
	}
}

func TestCodexLocalCompactionSummaryRejectsOrdinaryHistoryItems(t *testing.T) {
	tests := []struct {
		name        string
		historyItem string
		wantReplace bool
	}{
		{name: "reasoning", historyItem: `{"type":"reasoning","id":"reasoning-1"}`},
		{name: "assistant", historyItem: `{"type":"message","role":"assistant","id":"assistant-1"}`, wantReplace: true},
		{name: "function call", historyItem: `{"type":"function_call","call_id":"call-1"}`, wantReplace: true},
		{name: "function call output", historyItem: `{"type":"function_call_output","call_id":"call-1"}`},
		{name: "custom tool call", historyItem: `{"type":"custom_tool_call","call_id":"call-1"}`, wantReplace: true},
		{name: "custom tool call output", historyItem: `{"type":"custom_tool_call_output","call_id":"call-1"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := ojson.Parse(fmt.Sprintf(`[%s,{"type":"message","role":"user","content":[{"type":"input_text","text":%q}]}]`, test.historyItem, codexLocalCompactionSummaryPrefix+"\nSummary body."))
			if inputHasCodexLocalCompactionSummary(input) {
				t.Fatal("ordinary transcript history must not match the local user-summary shape")
			}
			if got := shouldReplaceWebsocketTranscript([]byte(`{"type":"response.create"}`), input, nil, nil); got != test.wantReplace {
				t.Fatalf("shouldReplaceWebsocketTranscript() = %t, want %t", got, test.wantReplace)
			}
		})
	}
}

func TestNormalizeResponsesWebsocketRequestBuildsReplayTranscript(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[{"type":"message","id":"msg-1"}]}`)
	lastResponseOutput := []byte(`[
		{"type":"function_call","id":"fc-1","call_id":"call-1"},
		{"type":"message","id":"assistant-1"}
	]`)
	raw := []byte(`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"function_call_output","call_id":"call-1","id":"tool-out-1"}]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, false)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytes(normalized, "previous_response_id").Exists() {
		t.Fatalf("replay transcript must be self-contained: %s", normalized)
	}
	input := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(input) != 4 {
		t.Fatalf("merged input len = %d, want 4", len(input))
	}
	if input[0].Get("id").String() != "msg-1" ||
		input[1].Get("id").String() != "fc-1" ||
		input[2].Get("id").String() != "assistant-1" ||
		input[3].Get("id").String() != "tool-out-1" {
		t.Fatalf("unexpected merged input order")
	}
}

func TestNormalizeInitialResponseCreateDropsPreviousResponseIDForTranscriptReplacement(t *testing.T) {
	raw := []byte(`{"type":"response.create","model":"test-model","previous_response_id":"resp-old","input":[
		{"type":"message","role":"user","id":"msg-1","content":"compacted question"},
		{"type":"context_compaction","encrypted_content":"summary"}
	]}`)
	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, nil, nil, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytes(normalized, "previous_response_id").Exists() {
		t.Fatalf("previous_response_id must be removed for initial transcript replacement: %s", normalized)
	}
	if ojson.GetBytes(normalized, "type").Exists() {
		t.Fatalf("type field = %s, want absent", ojson.GetBytes(normalized, "type").Raw)
	}
	if !ojson.GetBytes(normalized, "stream").Bool() {
		t.Fatalf("normalized request must enable stream: %s", normalized)
	}
	input := ojson.GetBytes(normalized, "input").Array()
	if len(input) != 2 {
		t.Fatalf("normalized input len = %d, want 2: %s", len(input), normalized)
	}
}

func TestNormalizeSubsequentRequestPlainFullCreateSkipsStaleMerge(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-1","content":"first question"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"out-1","content":"first answer"}
	]`)
	raw := []byte(`{"type":"response.create","model":"test-model","input":[
		{"type":"message","role":"user","id":"msg-1","content":"first question"},
		{"type":"message","role":"user","id":"msg-2","content":"second question"}
	]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytes(normalized, "previous_response_id").Exists() {
		t.Fatalf("full create replacement must not include previous_response_id: %s", normalized)
	}
	inputRaw := ojson.GetBytes(normalized, "input").Raw
	input := ojson.GetBytes(normalized, "input").Array()
	if len(input) != 2 {
		t.Fatalf("input len = %d, want 2 full-create replacement items: %s", len(input), normalized)
	}
	for _, id := range []string{"msg-1", "msg-2"} {
		if !strings.Contains(inputRaw, fmt.Sprintf(`"id":"%s"`, id)) {
			t.Fatalf("normalized full create missing %s: %s", id, normalized)
		}
	}
	if strings.Contains(inputRaw, `"id":"out-1"`) {
		t.Fatalf("stale last response output was merged into full create replacement: %s", normalized)
	}
}

func TestNormalizeSubsequentRequestCompactionTriggerCleansSnapshot(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-old","content":"old prompt"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"out-old","content":"old answer"}
	]`)
	raw := []byte(`{"type":"response.create","input":[
		{"type":"message","role":"user","id":"msg-1","content":"compacted prompt"},
		{"type":"compaction_trigger"},
		{"type":"context_compaction","encrypted_content":"summary"}
	]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	normalizedInput := ojson.GetBytes(normalized, "input").Array()
	if len(normalizedInput) != 3 {
		t.Fatalf("normalized input len = %d, want message + compaction_trigger + context_compaction: %s", len(normalizedInput), normalized)
	}
	if normalizedInput[1].Get("type").String() != "compaction_trigger" {
		t.Fatalf("normalized request must preserve compaction_trigger for executor routing: %s", normalized)
	}
	next := responsesWebsocketSnapshotWithoutCompactionTriggers(normalized)
	if strings.Contains(ojson.GetBytes(next, "input").Raw, "compaction_trigger") {
		t.Fatalf("next request snapshot must not retain compaction_trigger: %s", next)
	}
	nextInput := ojson.GetBytes(next, "input").Array()
	if len(nextInput) != 2 ||
		nextInput[0].Get("id").String() != "msg-1" ||
		nextInput[1].Get("type").String() != "context_compaction" {
		t.Fatalf("next request snapshot should retain the compacted transcript without its trigger: %s", next)
	}
}

func TestNormalizeSubsequentRequestCompactionTriggerOnlyMergesHistory(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-old","content":"old prompt"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"out-old","content":"old answer"}
	]`)
	raw := []byte(`{"type":"response.create","previous_response_id":"resp-old","input":[
		{"type":"compaction_trigger"}
	]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytes(normalized, "previous_response_id").Exists() {
		t.Fatalf("previous_response_id must be removed for trigger-only compact merge: %s", normalized)
	}
	normalizedInput := ojson.GetBytes(normalized, "input").Array()
	if len(normalizedInput) != 3 {
		t.Fatalf("normalized input len = %d, want history + output + trigger: %s", len(normalizedInput), normalized)
	}
	if normalizedInput[0].Get("id").String() != "msg-old" ||
		normalizedInput[1].Get("id").String() != "out-old" ||
		normalizedInput[2].Get("type").String() != "compaction_trigger" {
		t.Fatalf("unexpected normalized input order: %s", normalized)
	}
	next := responsesWebsocketSnapshotWithoutCompactionTriggers(normalized)
	nextInput := ojson.GetBytes(next, "input").Array()
	if len(nextInput) != 2 {
		t.Fatalf("next input len = %d, want snapshot without trigger: %s", len(nextInput), next)
	}
	if strings.Contains(ojson.GetBytes(next, "input").Raw, "compaction_trigger") {
		t.Fatalf("next request snapshot must not retain compaction_trigger: %s", next)
	}
}

func TestNormalizeSubsequentRequestCompactionTriggerFullFallbackDoesNotMergeStaleHistory(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-old","content":"old prompt"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"out-old","content":"old answer"}
	]`)
	raw := []byte(`{"type":"response.create","input":[
		{"type":"message","role":"user","id":"msg-old","content":"old prompt"},
		{"type":"message","role":"assistant","id":"out-old","content":"old answer"},
		{"type":"compaction_trigger"}
	]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	normalizedInput := ojson.GetBytes(normalized, "input").Array()
	if len(normalizedInput) != 3 {
		t.Fatalf("normalized input len = %d, want fallback transcript + trigger without stale merge: %s", len(normalizedInput), normalized)
	}
	if normalizedInput[0].Get("id").String() != "msg-old" ||
		normalizedInput[1].Get("id").String() != "out-old" ||
		normalizedInput[2].Get("type").String() != "compaction_trigger" {
		t.Fatalf("unexpected normalized input order: %s", normalized)
	}
	next := responsesWebsocketSnapshotWithoutCompactionTriggers(normalized)
	nextInput := ojson.GetBytes(next, "input").Array()
	if len(nextInput) != 2 {
		t.Fatalf("next input len = %d, want fallback transcript without trigger: %s", len(nextInput), next)
	}
	if strings.Contains(ojson.GetBytes(next, "input").Raw, "compaction_trigger") {
		t.Fatalf("next request snapshot must not retain compaction_trigger: %s", next)
	}
}

func TestNormalizeResponsesWebsocketRequestAppend(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[{"type":"message","id":"msg-1"}]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","id":"assistant-1"},
		{"type":"function_call_output","id":"tool-out-1"}
	]`)
	raw := []byte(`{"type":"response.append","model":"  ","input":[{"type":"message","id":"msg-2"},{"type":"message","id":"msg-3"}]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if model := ojson.GetBytesNoCopy(normalized, "model").String(); model != "test-model" {
		t.Fatalf("replay model = %q, want test-model", model)
	}
	input := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(input) != 5 {
		t.Fatalf("merged input len = %d, want 5", len(input))
	}
	if input[0].Get("id").String() != "msg-1" ||
		input[1].Get("id").String() != "assistant-1" ||
		input[2].Get("id").String() != "tool-out-1" ||
		input[3].Get("id").String() != "msg-2" ||
		input[4].Get("id").String() != "msg-3" {
		t.Fatalf("unexpected merged input order")
	}
}

func TestNormalizeResponsesWebsocketRequestRequiresHistoryAndArrayForAppend(t *testing.T) {
	history := []byte(`{"model":"test-model","input":[]}`)
	for _, tc := range []struct {
		previous []byte
		input    string
	}{
		{nil, `[]`},
		{history, `null`},
		{history, `{"id":"item"}`},
		{history, `[{"id":}]`},
	} {
		raw := []byte(`{"type":"response.append","input":` + tc.input + `}`)
		_, errMsg := normalizeResponsesWebsocketRequest(raw, tc.previous, nil, true)
		if errMsg == nil || errMsg.StatusCode != http.StatusBadRequest {
			t.Errorf("append %s with history %s: got %v, want HTTP 400", tc.input, tc.previous, errMsg)
		}
	}
}

func TestWebsocketJSONPayloadsFromChunk(t *testing.T) {
	chunk := []byte("event: response.created\n\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\"}}\n\ndata: [DONE]\n")

	payloads := websocketJSONPayloadsFromChunk(chunk)
	if len(payloads) != 1 {
		t.Fatalf("payloads len = %d, want 1", len(payloads))
	}
	if ojson.GetBytesNoCopy(payloads[0], "type").String() != "response.created" {
		t.Fatalf("unexpected payload type: %s", ojson.GetBytesNoCopy(payloads[0], "type").String())
	}
}

func TestWebsocketJSONPayloadsFromPlainJSONChunk(t *testing.T) {
	chunk := []byte(`{"type":"response.completed","response":{"id":"resp-1"}}`)

	payloads := websocketJSONPayloadsFromChunk(chunk)
	if len(payloads) != 1 {
		t.Fatalf("payloads len = %d, want 1", len(payloads))
	}
	if ojson.GetBytesNoCopy(payloads[0], "type").String() != "response.completed" {
		t.Fatalf("unexpected payload type: %s", ojson.GetBytesNoCopy(payloads[0], "type").String())
	}
}

func TestResponsesWebsocketOutputCollectsCompleteToolCalls(t *testing.T) {
	var output responsesWebsocketOutput
	for _, item := range []string{
		`{"type":"message","id":"msg-1"}`,
		`{"type":"function_call","call_id":"call-1","name":"exec"}`,
		`{"type":"function_call","call_id":123,"name":"exec","arguments":"{}"}`,
		`{"type":"function_call","call_id":"call-3","name":true,"arguments":"{}"}`,
		`{"type":"function_call","call_id":"call-4","name":"exec","arguments":123}`,
		`{"type":"custom_tool_call","call_id":"call-5","name":"exec","input":{}}`,
		`{"type":"function_call","call_id":"call-6","name":"exec","arguments":""}`,
		`{"type":"custom_tool_call","call_id":"call-7","name":"exec","input":""}`,
	} {
		output.addDone([]byte(`{"type":"response.output_item.done","item":`+item+`}`), nil)
	}
	_, got := output.complete([]byte(`{"type":"response.completed","response":{"output":[]}}`), nil)
	assertJSONSemanticallyEqual(t, got, `[
		{"type":"message","id":"msg-1"},
		{"type":"function_call","call_id":"call-6","name":"exec","arguments":""},
		{"type":"custom_tool_call","call_id":"call-7","name":"exec","input":""}
	]`)
}

func TestRestoreResponsesWebsocketCompletionOutputKeepsDistinctToolKinds(t *testing.T) {
	const function = `{"type":"function_call","call_id":"same","name":"lookup","arguments":"{}"}`
	const custom = `{"type":"custom_tool_call","call_id":"same","name":"apply_patch","input":"patch"}`
	payload := []byte(`{"type":"response.completed","response":{"output":[` + function + `,` + custom + `]}}`)
	for _, collected := range [][]string{{custom}, {function, custom}} {
		var output responsesWebsocketOutput
		for _, item := range collected {
			output.addDone([]byte(`{"type":"response.output_item.done","item":`+item+`}`), nil)
		}
		got, _ := output.complete(payload, nil)
		assertJSONSemanticallyEqual(t, got, string(payload))
	}
}

func TestRestoreResponsesWebsocketCompletionOutputReconcilesConflictingToolCall(t *testing.T) {
	payload := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"message","id":"msg-1"},{"type":"function_call","call_id":"call-1","name":"exec"}]}}`)
	var items responsesWebsocketOutput
	items.addDone([]byte(`{"type":"response.output_item.done","output_index":0,"item":{"type":"custom_tool_call","id":"ctc-1","call_id":"call-1","name":"exec","input":"pwd","status":"completed"}}`), nil)
	restored, completedOutput := items.complete(payload, nil)
	output := ojson.GetBytesNoCopy(restored, "response.output").Array()
	if len(output) != 2 {
		t.Fatalf("restored output len = %d, want 2: %s", len(output), restored)
	}
	if output[0].Get("type").String() != "message" || output[0].Get("id").String() != "msg-1" {
		t.Fatalf("unrelated completion item changed: %s", output[0].Raw)
	}
	if output[1].Get("type").String() != "custom_tool_call" || output[1].Get("call_id").String() != "call-1" {
		t.Fatalf("conflicting tool call was not reconciled: %s", output[1].Raw)
	}
	if input := output[1].Get("input"); input.Type != ojson.String || input.String() != "pwd" {
		t.Fatalf("reconciled custom tool input = %s, want string pwd", input.Raw)
	}

	lastRequest := []byte(`{"model":"gpt-test","stream":true,"input":[{"type":"message","id":"user-1","role":"user","content":"run pwd"}]}`)
	nextRequest := []byte(`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"custom_tool_call_output","call_id":"call-1","output":"ok"}]}`)
	normalized, errMsg := normalizeResponsesWebsocketRequest(nextRequest, lastRequest, completedOutput, false)
	if errMsg != nil {
		t.Fatalf("normalize next request: %v", errMsg.Error)
	}
	if ojson.GetBytesNoCopy(normalized, "previous_response_id").Exists() {
		t.Fatalf("previous_response_id must not be forwarded to HTTP/SSE upstream: %s", normalized)
	}
	input := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(input) != 4 {
		t.Fatalf("replayed input len = %d, want 4: %s", len(input), normalized)
	}
	if input[2].Get("type").String() != "custom_tool_call" || input[2].Get("input").String() != "pwd" {
		t.Fatalf("replayed tool call is invalid: %s", input[2].Raw)
	}
	if input[3].Get("type").String() != "custom_tool_call_output" || input[3].Get("call_id").String() != "call-1" {
		t.Fatalf("replayed tool output is invalid: %s", input[3].Raw)
	}
}

func TestRestoreResponsesWebsocketCompletionOutputIgnoresIncompleteCollectedToolCall(t *testing.T) {
	payload := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"function_call","call_id":"call-1","name":"exec"}]}}`)
	var items responsesWebsocketOutput
	items.addDone([]byte(`{"type":"response.output_item.done","output_index":0,"item":{"type":"custom_tool_call","call_id":"call-1","name":"exec"}}`), nil)
	restored, _ := items.complete(payload, nil)
	if !bytes.Equal(restored, payload) {
		t.Fatalf("incomplete tool changed completion output: %s", restored)
	}
}

func TestAppendWebsocketTimelineEvent(t *testing.T) {
	var builder strings.Builder
	ts := time.Date(2026, time.April, 1, 12, 34, 56, 789000000, time.UTC)

	appendWebsocketTimelineEvent(&builder, "request", []byte("  {\"type\":\"response.create\"}\n"), ts)

	got := builder.String()
	if !strings.Contains(got, "Timestamp: 2026-04-01T12:34:56.789Z") {
		t.Fatalf("timeline timestamp not found: %s", got)
	}
	if !strings.Contains(got, "Event: websocket.request") {
		t.Fatalf("timeline event not found: %s", got)
	}
	if !strings.Contains(got, "{\"type\":\"response.create\"}") {
		t.Fatalf("timeline payload not found: %s", got)
	}
}

func TestLogResponsesWebsocketDownstreamErrorOmitsPayload(t *testing.T) {
	previousLevel := log.GetLevel()
	log.SetLevel(log.InfoLevel)
	hook := logtest.NewLocal(log.StandardLogger())
	t.Cleanup(func() {
		hook.Reset()
		log.SetLevel(previousLevel)
	})

	const sentinel = "client-prompt-cache-key"
	logResponsesWebsocketDownstreamError("session-1", []byte(`{"type":"error","status":500,"error":{"message":"`+sentinel+`"}}`))

	entries := hook.AllEntries()
	if len(entries) != 1 {
		t.Fatalf("log entry count = %d, want 1", len(entries))
	}
	entry := entries[0]
	if strings.Contains(entry.Message, sentinel) {
		t.Fatalf("log message leaked error payload: %q", entry.Message)
	}
	for key, value := range entry.Data {
		if strings.Contains(fmt.Sprint(value), sentinel) {
			t.Fatalf("log field %q leaked error payload: %v", key, value)
		}
	}
	if got := entry.Data["event"]; got != wsEventTypeError {
		t.Fatalf("event field = %v, want %s", got, wsEventTypeError)
	}
	if got := entry.Data["status"]; got != http.StatusInternalServerError {
		t.Fatalf("status field = %v, want %d", got, http.StatusInternalServerError)
	}
}

func TestSetWebsocketTimelineBody(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)

	setWebsocketTimelineBody(c, " \n ")
	if _, exists := c.Get(wsTimelineBodyKey); exists {
		t.Fatalf("timeline body key should not be set for empty body")
	}

	setWebsocketTimelineBody(c, "timeline body")
	value, exists := c.Get(wsTimelineBodyKey)
	if !exists {
		t.Fatalf("timeline body key not set")
	}
	bodyBytes, ok := value.([]byte)
	if !ok {
		t.Fatalf("timeline body key type mismatch")
	}
	if string(bodyBytes) != "timeline body" {
		t.Fatalf("timeline body = %q, want %q", string(bodyBytes), "timeline body")
	}
}

func TestWebsocketTimelineLogFallsBackToMemoryWithoutSource(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	ts := time.Date(2026, time.April, 1, 12, 34, 56, 789000000, time.UTC)

	timelineLog := newWebsocketTimelineLog(true, nil)
	timelineLog.BeginRequest()
	timelineLog.Append("request", []byte(`{"type":"response.create"}`), ts)
	timelineLog.SetContext(c)

	value, exists := c.Get(wsTimelineBodyKey)
	if !exists {
		t.Fatalf("timeline body key not set")
	}
	bodyBytes, ok := value.([]byte)
	if !ok {
		t.Fatalf("timeline body key type mismatch")
	}
	got := string(bodyBytes)
	if !strings.Contains(got, "Event: websocket.request") {
		t.Fatalf("timeline event not found: %s", got)
	}
	if !strings.Contains(got, `{"type":"response.create"}`) {
		t.Fatalf("timeline payload not found: %s", got)
	}
}

func TestResponsesWebsocketFallbackToolPairs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		call   string
		output string
	}{
		{"function", `{"type":"function_call","call_id":"call-1","name":"lookup","arguments":"{}"}`, `{"type":"function_call_output","call_id":"call-1","output":"ok"}`},
		{"custom", `{"type":"custom_tool_call","call_id":"call-1","name":"apply_patch","input":"patch"}`, `{"type":"custom_tool_call_output","call_id":"call-1","output":"ok"}`},
		{"local shell", `{"type":"local_shell_call","call_id":"call-1","status":"completed","action":{"type":"exec","command":["pwd"]}}`, `{"type":"function_call_output","call_id":"call-1","output":"/tmp"}`},
		{"client search", `{"type":"tool_search_call","execution":"client","call_id":"call-1","arguments":{"query":"shell"}}`, `{"type":"tool_search_output","execution":"client","call_id":"call-1","status":"completed","tools":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cache responsesWebsocketToolCache
			const tail = `{"type":"message","id":"msg-1"}`
			request := func(items ...string) []byte {
				return []byte(`{"input":[` + strings.Join(items, ",") + `]}`)
			}
			pair := request(tc.call, tc.output, tail)
			for _, item := range []string{tc.call, tc.output} {
				got, _ := cache.prepareFallbackTurn(request(item, tail), false)
				assertJSONSemanticallyEqual(t, got, string(request(tail)))
			}
			warmed, turn := cache.prepareFallbackTurn(pair, false)
			if !bytes.Equal(warmed, pair) {
				t.Fatalf("complete transcript changed: %s", warmed)
			}
			turn.commit()
			for _, item := range []string{tc.call, tc.output} {
				got, _ := cache.prepareFallbackTurn(request(item, tail), false)
				assertJSONSemanticallyEqual(t, got, string(pair))
			}

			var fromResponse responsesWebsocketToolCache
			turn = fromResponse.beginTurn(false)
			var output responsesWebsocketOutput
			output.addDone([]byte(`{"type":"response.output_item.done","item":`+tc.call+`}`), turn)
			turn.commit()
			got, _ := fromResponse.prepareFallbackTurn(request(tc.output, tail), false)
			assertJSONSemanticallyEqual(t, got, string(pair))
		})
	}
}

func TestRepairResponsesWebsocketToolCallsDeduplicatesInputItemsByID(t *testing.T) {
	raw := []byte(`{"input":[{"type":"message","id":"msg-1","content":"old"},{"type":"message","id":"msg-1","content":"new"}]}`)
	for _, cache := range []*responsesWebsocketToolCache{nil, {}} {
		repaired, _ := cache.prepareFallbackTurn(raw, false)
		assertJSONSemanticallyEqual(t, repaired, `{"input":[{"type":"message","id":"msg-1","content":"new"}]}`)
	}
}

func TestResponsesWebsocketToolCacheTurnDoesNotRetainRequestBackingStorage(t *testing.T) {
	const (
		paddingSize     = 32 << 20
		maxRetainedHeap = 8 << 20
	)
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	prefix := []byte(`{"input":[{"type":"message","id":"padding","content":"`)
	suffix := []byte(`"},{"type":"function_call_output","id":"fco-1","call_id":"call-1","output":"ok"}]}`)
	payload := make([]byte, len(prefix)+paddingSize+len(suffix))
	copy(payload, prefix)
	for index := len(prefix); index < len(prefix)+paddingSize; index++ {
		payload[index] = 'x'
	}
	copy(payload[len(prefix)+paddingSize:], suffix)

	var cache responsesWebsocketToolCache
	repaired, turn := cache.prepareFallbackTurn(payload, false)
	payload = nil
	repaired = nil
	runtime.GC()
	runtime.GC()

	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(turn)
	runtime.KeepAlive(repaired)
	retainedHeap := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if retainedHeap > maxRetainedHeap {
		t.Fatalf("tool cache turn retained %d bytes after request release, want at most %d", retainedHeap, maxRetainedHeap)
	}
}

func TestResponsesWebsocketToolCacheTurnCommitsOnlyOnSuccess(t *testing.T) {
	var cache responsesWebsocketToolCache
	_, turn := cache.prepareFallbackTurn([]byte(`{"input":[{"type":"function_call_output","id":"fco-1","call_id":"call-1","output":"cached result"}]}`), false)
	beforeCommit, _ := cache.prepareFallbackTurn([]byte(`{"input":[{"type":"function_call","id":"fc-next","call_id":"call-1","name":"lookup","arguments":"{}"}]}`), false)
	if ojson.GetBytesNoCopy(beforeCommit, "input.#").Int() != 0 {
		t.Fatalf("uncommitted turn populated global cache: %s", beforeCommit)
	}

	turn.commit()
	afterCommit, _ := cache.prepareFallbackTurn([]byte(`{"input":[{"type":"function_call","id":"fc-next","call_id":"call-1","name":"lookup","arguments":"{}"}]}`), false)
	input := ojson.GetBytesNoCopy(afterCommit, "input").Array()
	if len(input) != 2 || input[1].Get("output").String() != "cached result" {
		t.Fatalf("committed turn was not available to tool repair: %s", afterCommit)
	}
}

func TestResponsesWebsocketNativeContinuationCommitsOnlyCompletedCalls(t *testing.T) {
	executor := &websocketProviderCaptureExecutor{provider: "codex"}
	executor.responses = [][]byte{
		[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[]}}`),
		[]byte(`{"type":"response.output_item.done","item":{"type":"function_call","call_id":"saved","name":"lookup","arguments":"{}"}}
{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"function_call","call_id":"snapshot","name":"lookup","arguments":"{}"}]}}`),
		[]byte(`{"type":"response.output_item.done","item":{"type":"function_call","call_id":"partial","name":"lookup","arguments":"{}"}}
{"type":"response.incomplete","response":{"id":"resp-3","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}`),
	}
	conn := newResponsesWebsocketReplayTestConn(t, executor)
	for _, turn := range []struct {
		request string
		events  []string
	}{
		{`{"type":"response.create","model":"test-model","input":[{"type":"message","role":"user","content":"lookup"}]}`, []string{"response.completed"}},
		{`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"message","role":"user","content":"continue"}]}`, []string{"response.output_item.done", "response.completed"}},
		{`{"type":"response.create","previous_response_id":"resp-2","input":[{"type":"function_call_output","call_id":"saved","output":"ok"}]}`, []string{"response.output_item.done", "response.incomplete"}},
	} {
		if err := conn.WriteMessage(websocket.TextMessage, []byte(turn.request)); err != nil {
			t.Fatal(err)
		}
		for _, event := range turn.events {
			_, payload, err := readResponsesWebsocketTestMessage(t, conn)
			if err != nil {
				t.Fatal(err)
			}
			if got := ojson.GetBytesNoCopy(payload, "type").String(); got != event {
				t.Fatalf("event = %s, want %s", payload, event)
			}
		}
	}
	executor.mu.Lock()
	payloads := slices.Clone(executor.payloads)
	executor.mu.Unlock()
	if len(payloads) != 3 {
		t.Fatalf("upstream requests = %d, want 3", len(payloads))
	}
	for i, want := range []string{"resp-1", "resp-2"} {
		if got := ojson.GetBytesNoCopy(payloads[i+1], "previous_response_id").String(); got != want {
			t.Fatalf("native continuation previous_response_id = %q, want %q", got, want)
		}
	}
	cache := retainResponsesWebsocketToolCache("", t.Name())
	defer cache.release()
	repaired, _ := cache.prepareFallbackTurn([]byte(`{"input":[{"type":"function_call_output","call_id":"saved","output":"ok"},{"type":"function_call_output","call_id":"partial","output":"discard"},{"type":"function_call_output","call_id":"snapshot","output":"discard"}]}`), false)
	if input := ojson.GetBytesNoCopy(repaired, "input").Array(); len(input) != 2 || input[0].Get("call_id").String() != "saved" || input[1].Get("output").String() != "ok" {
		t.Fatalf("expected only the committed tool pair, got %s", repaired)
	}
}

func TestResponsesWebsocketContinuationInheritsCommittedModel(t *testing.T) {
	executor := &websocketProviderCaptureExecutor{provider: "codex"}
	executor.responses = [][]byte{
		[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[]}}`),
		[]byte(`{"type":"response.incomplete","response":{"id":"resp-2","incomplete_details":{"reason":"max_output_tokens"}}}`),
	}
	conn := newResponsesWebsocketReplayTestConn(t, executor)
	sendResponsesWebsocketTestRequest(t, conn, `{"type":"response.create","model":"test-model","input":[]}`)
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"test-model(high)","input":[{"type":"message","role":"user","content":"new turn"}]}`)); err != nil {
		t.Fatal(err)
	}
	_, payload, err := readResponsesWebsocketTestMessage(t, conn)
	if err != nil || ojson.GetBytesNoCopy(payload, "type").String() != wsEventTypeIncomplete {
		t.Fatalf("second turn = %s, err = %v", payload, err)
	}
	sendResponsesWebsocketTestRequest(t, conn, `{"type":"response.create","previous_response_id":"resp-1","input":[]}`)

	executor.mu.Lock()
	defer executor.mu.Unlock()
	if len(executor.payloads) != 3 {
		t.Fatalf("upstream requests = %d, want 3", len(executor.payloads))
	}
	for index, model := range []string{"test-model", "test-model(high)", "test-model"} {
		if got := ojson.GetBytesNoCopy(executor.payloads[index], "model").String(); got != model {
			t.Fatalf("turn %d model = %q, want %q", index+1, got, model)
		}
	}
}

func TestResponsesWebsocketToolCacheLifetime(t *testing.T) {
	connect := func(caller, thread string) *responsesWebsocketToolCache {
		headers := http.Header{"Session-Id": {t.Name()}, "Thread-Id": {thread}}
		return retainResponsesWebsocketToolCache(caller, responsesWebsocketToolThreadID(headers))
	}
	first := connect("caller-a", "thread-a")
	second := connect("caller-a", "thread-a")
	turn := first.beginTurn(false)
	var response responsesWebsocketOutput
	response.complete([]byte(`{"type":"response.completed","response":{"output":[{"type":"function_call","call_id":"call-1","name":"lookup","arguments":"{}"}]}}`), turn)
	turn.commit()
	first.release()

	output := []byte(`{"input":[{"type":"function_call_output","call_id":"call-1","output":"result"}]}`)
	checkIsolated := func(caller, thread string) {
		t.Helper()
		cache := connect(caller, thread)
		defer cache.release()
		repaired, _ := cache.prepareFallbackTurn(output, false)
		if got := ojson.GetBytesNoCopy(repaired, "input.#").Int(); got != 0 {
			t.Errorf("%s/%s inherited a previous call: %s", caller, thread, repaired)
		}
	}
	checkIsolated("caller-b", "thread-a")
	checkIsolated("caller-a", "thread-b")

	repaired, _ := second.prepareFallbackTurn(output, false)
	second.release()
	if got := ojson.GetBytesNoCopy(repaired, "input.0.name").String(); got != "lookup" {
		t.Fatalf("overlapping connection lost committed call: %s", repaired)
	}
	checkIsolated("caller-a", "thread-a")
}

func TestResponsesWebsocketToolCacheRecordsFinalCalls(t *testing.T) {
	var cache responsesWebsocketToolCache
	turn := cache.beginTurn(false)
	var output responsesWebsocketOutput
	output.addDone([]byte(`{"type":"response.output_item.done","item":{"type":"function_call","call_id":"missing-args","name":"lookup"}}`), turn)
	output.addDone([]byte(`{"type":"response.output_item.done","item":{"type":"custom_tool_call","call_id":"same","name":"apply_patch","input":"patch"}}`), turn)
	output.complete([]byte(`{"type":"response.done","response":{"output":[{"type":"function_call","call_id":"same","name":"lookup","arguments":"{}"}]}}`), turn)
	turn.commit()

	repaired, _ := cache.prepareFallbackTurn([]byte(`{"input":[
		{"type":"function_call_output","call_id":"missing-args","output":"skip"},
		{"type":"tool_search_output","execution":"server","call_id":"same","status":"completed","tools":[]},
		{"type":"custom_tool_call_output","call_id":"same","output":"ok"},
		{"type":"function_call_output","call_id":"same","output":"ok"}
	]}`), false)
	assertJSONSemanticallyEqual(t, repaired, `{"input":[
		{"type":"tool_search_output","execution":"server","call_id":"same","status":"completed","tools":[]},
		{"type":"custom_tool_call","call_id":"same","name":"apply_patch","input":"patch"},
		{"type":"custom_tool_call_output","call_id":"same","output":"ok"},
		{"type":"function_call","call_id":"same","name":"lookup","arguments":"{}"},
		{"type":"function_call_output","call_id":"same","output":"ok"}
	]}`)
}

func TestForwardResponsesWebsocketRestoresAndForwardsCompletedOutput(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const reasoning = `{"type":"reasoning","id":"rs-1","summary":[],"encrypted_content":"encrypted-reasoning"}`
	const call = `{"type":"function_call","id":"fc-1","call_id":"call-1","name":"lookup","arguments":"{\"q\":\"weather\"}","status":"completed"}`
	const message = `{"type":"message","id":"msg-1","role":"assistant","content":[{"type":"output_text","text":"ok"}]}`
	done := []string{reasoning, call, message}

	for _, tc := range []struct{ name, output string }{
		{"empty", `[]`},
		{"missing arguments", "[" + reasoning + `,{"type":"function_call","id":"fc-1","call_id":"call-1"},` + message + "]"},
	} {
		for _, preserve := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/preserve=%t", tc.name, preserve), func(t *testing.T) {
				testForwardResponsesWebsocketCompletedOutput(t, done, tc.output, preserve)
			})
		}
	}
}

func testForwardResponsesWebsocketCompletedOutput(t *testing.T, done []string, output string, preserve bool) {
	t.Helper()
	completion := `{"type":"response.completed","response":{"id":"resp-1","output":` + output + `}}`
	handler := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	var replay []byte
	serverErr := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErr <- err
			return
		}
		defer func() { _ = conn.Close() }()
		ctx, _ := gin.CreateTestContext(w)
		ctx.Request = r
		data := make(chan []byte, len(done)+1)
		for index, item := range done {
			data <- []byte(fmt.Sprintf(`data: {"type":"response.output_item.done","output_index":%d,"item":%s}`+"\n\n", index, item))
		}
		data <- []byte("data: " + completion + "\n\n")
		close(data)

		timeline := newInMemoryWebsocketTimelineLog()
		result, errMsg, _, err := handler.forwardResponsesWebsocket(
			ctx, newResponsesWebsocketWriter(conn), func(...interface{}) {}, data, nil, nil, timeline, "session-1",
			responsesWebsocketForwardOptions{preserveCompletionOutput: func() bool { return preserve }},
		)
		replay = result
		switch {
		case err != nil:
			serverErr <- err
		case errMsg != nil:
			serverErr <- fmt.Errorf("forward completion: %v", errMsg.Error)
		case !strings.Contains(timeline.String(), "Event: websocket.response"):
			serverErr <- errors.New("missing downstream response in timeline")
		default:
			serverErr <- nil
		}
	}))
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	for _, item := range done {
		_, event, errRead := readResponsesWebsocketTestMessage(t, conn)
		if errRead != nil || ojson.GetBytes(event, "type").String() != "response.output_item.done" {
			t.Fatalf("output event = %s, %v", event, errRead)
		}
		assertJSONSemanticallyEqual(t, []byte(ojson.GetBytes(event, "item").Raw), item)
	}
	_, frame, errRead := readResponsesWebsocketTestMessage(t, conn)
	if errRead != nil {
		t.Fatal(errRead)
	}
	wantOutput := "[" + strings.Join(done, ",") + "]"
	if preserve {
		if string(frame) != completion {
			t.Fatalf("native completion changed: %s", frame)
		}
	} else {
		assertJSONSemanticallyEqual(t, frame, `{"type":"response.completed","response":{"id":"resp-1","output":`+wantOutput+`}}`)
	}
	if errServer := receiveResponsesWebsocketTestError(t, serverErr); errServer != nil {
		t.Fatal(errServer)
	}
	assertJSONSemanticallyEqual(t, replay, wantOutput)
}

func TestForwardResponsesWebsocketReturnsAfterCompletionWithoutStreamClose(t *testing.T) {
	gin.SetMode(gin.TestMode)

	data := make(chan []byte, 1)
	errCh := make(chan *interfaces.ErrorMessage)
	data <- []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[]}}`)
	var closeStreamsOnce sync.Once
	closeStreams := func() {
		closeStreamsOnce.Do(func() {
			close(data)
			close(errCh)
		})
	}

	cancelCalled := make(chan struct{}, 1)
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			serverErrCh <- errUpgrade
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r
		_, errMsg, _, errForward := (*OpenAIResponsesAPIHandler)(nil).forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) { cancelCalled <- struct{}{} },
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
		)
		if errForward != nil {
			serverErrCh <- errForward
			return
		}
		if errMsg != nil {
			serverErrCh <- fmt.Errorf("unexpected websocket error message: %v", errMsg.Error)
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()
	defer closeStreams()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()

	_, payload, errRead := readResponsesWebsocketTestMessage(t, conn)
	if errRead != nil {
		t.Fatalf("read completion websocket message: %v", errRead)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("payload type = %q, want %q", got, wsEventTypeCompleted)
	}
	select {
	case <-cancelCalled:
	case <-time.After(time.Second):
		t.Fatal("stream context was not canceled after response.completed")
	}
	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestForwardResponsesWebsocketTreatsResponseDoneAsTerminalWithoutRewriting(t *testing.T) {
	gin.SetMode(gin.TestMode)

	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() {
			errClose := conn.Close()
			if errClose != nil {
				serverErrCh <- errClose
			}
		}()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte, 1)
		errCh := make(chan *interfaces.ErrorMessage)
		data <- []byte(`{"type":"response.done","response":{"id":"resp-1","output":[{"type":"message","id":"out-1"}]}}`)
		close(data)
		close(errCh)

		timelineLog := newInMemoryWebsocketTimelineLog()
		completedOutput, errMsg, _, err := (*OpenAIResponsesAPIHandler)(nil).forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			timelineLog,
			"session-1",
		)
		if err != nil {
			serverErrCh <- err
			return
		}
		if errMsg != nil {
			serverErrCh <- fmt.Errorf("unexpected websocket error message: %v", errMsg.Error)
			return
		}
		if ojson.GetBytesNoCopy(completedOutput, "0.id").String() != "out-1" {
			serverErrCh <- errors.New("done output not captured")
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() {
		errClose := conn.Close()
		if errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	_, payload, errReadMessage := conn.ReadMessage()
	if errReadMessage != nil {
		t.Fatalf("read websocket message: %v", errReadMessage)
	}
	if got := ojson.GetBytesNoCopy(payload, "type").String(); got != "response.done" {
		t.Fatalf("payload type = %s, want response.done; payload=%s", got, payload)
	}

	if got := ojson.GetBytes(payload, "response.id").String(); got != "resp-1" {
		t.Fatalf("downstream response ID = %q, want resp-1", got)
	}

	if errServer := <-serverErrCh; errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestShouldExposeResponsesUpstreamError(t *testing.T) {
	tests := []struct {
		status int
		want   bool
	}{
		{status: http.StatusBadRequest, want: true},
		{status: http.StatusConflict, want: true},
		{status: http.StatusRequestEntityTooLarge, want: true},
		{status: http.StatusUnprocessableEntity, want: true},
		{status: http.StatusUnauthorized},
		{status: http.StatusRequestTimeout},
		{status: http.StatusTooManyRequests, want: true},
		{status: http.StatusInternalServerError},
	}

	for _, tc := range tests {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			errMsg := &interfaces.ErrorMessage{StatusCode: tc.status, Error: errors.New(http.StatusText(tc.status))}
			if got := shouldExposeResponsesUpstreamError(errMsg); got != tc.want {
				t.Fatalf("shouldExposeResponsesUpstreamError(%d) = %t, want %t", tc.status, got, tc.want)
			}
		})
	}
}

// TestResponsesUpstreamErrorBodyDrivesExposure pins that the error body, not the
// attached status, decides whether a request-shape failure is exposed. Codex
// reports the same cyber_policy rejection as 400 on the stream error path and as
// 502 through the websocket disconnect channel.
func TestResponsesUpstreamErrorBodyDrivesExposure(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{name: "bad request", status: http.StatusBadRequest, body: "bad request", want: true},
		{name: "model outside catalog", status: http.StatusBadRequest, body: `{"error":{"code":"model_not_found"}}`, want: true},
		{name: "model access", status: http.StatusForbidden, body: `{"error":{"code":"model_not_found"}}`, want: true},
		{name: "workspace hook", status: http.StatusForbidden, body: `{"error":{"code":"inference_hook_denied"}}`, want: true},
		{name: "workspace selected", status: http.StatusForbidden, body: `{"error":{"code":"invalid_workspace_selected"}}`, want: true},
		{name: "workspace access", status: http.StatusForbidden, body: `{"detail":{"code":"codex_workspace_access_denied"}}`, want: true},
		{name: "workspace access with server failure", status: http.StatusServiceUnavailable, body: `{"detail":{"code":"codex_workspace_access_denied"}}`},
		{name: "uncoded workspace error", status: http.StatusForbidden, body: "invalid_workspace_selected"},
		{name: "permission failure", status: http.StatusForbidden, body: `{"error":{"type":"permission_error","message":"model_not_found"}}`},
		{name: "authentication failure", status: http.StatusUnauthorized, body: `{"error":{"code":"model_not_found"}}`},
		{name: "conflict", status: http.StatusConflict, body: "conflict", want: true},
		{name: "entity too large", status: http.StatusRequestEntityTooLarge, body: "too large", want: true},
		{name: "unprocessable", status: http.StatusUnprocessableEntity, body: "unprocessable", want: true},
		{
			name:   "cyber policy at 502",
			status: http.StatusBadGateway,
			body:   `{"error":{"type":"invalid_request","code":"cyber_policy","message":"flagged"}}`,
			want:   true,
		},
		{
			name:   "bio policy at 502",
			status: http.StatusBadGateway,
			body:   `{"error":{"code":"bio_policy","message":"This content was flagged for possible biological risk.","param":null,"type":"invalid_request"},"sequence_number":7}`,
			want:   true,
		},
		{
			name:   "context length exceeded at 500",
			status: http.StatusInternalServerError,
			body:   `{"error":{"type":"invalid_request_error","code":"context_length_exceeded","message":"too long"}}`,
			want:   true,
		},
		// Credential and transport failures stay silent: the client just
		// reconnects, and a fresh socket already implies a full context resend.
		// Terminal 429 / quota / model-cooldown errors are exposed once failover ends.
		{name: "unauthorized", status: http.StatusUnauthorized, body: "invalid token"},
		{name: "payment required", status: http.StatusPaymentRequired, body: "insufficient credits"},
		{name: "forbidden", status: http.StatusForbidden, body: "forbidden"},
		{name: "too many requests", status: http.StatusTooManyRequests, body: "usage limit reached", want: true},
		{
			name:   "usage limit reached at 502",
			status: http.StatusBadGateway,
			body:   `{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","resets_in_seconds":600}}`,
			want:   true,
		},
		{
			name:   "model cooldown at 500",
			status: http.StatusInternalServerError,
			body:   `{"error":{"code":"model_cooldown","message":"All credentials for model gpt-5 are cooling down","reset_seconds":60}}`,
			want:   true,
		},
		{name: "request timeout", status: http.StatusRequestTimeout, body: "timeout"},
		{name: "bad gateway", status: http.StatusBadGateway, body: "bad gateway"},
		{
			name:   "upstream websocket drop",
			status: http.StatusInternalServerError,
			body:   `{"error":{"message":"websocket: close 1006 (abnormal closure): unexpected EOF","type":"server_error","code":"internal_server_error"}}`,
		},
		{name: "no error message", status: 0, body: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			errMsg := &interfaces.ErrorMessage{StatusCode: tc.status}
			if tc.body != "" {
				errMsg.Error = errors.New(tc.body)
			}
			if got := shouldExposeResponsesUpstreamError(errMsg); got != tc.want {
				t.Fatalf("shouldExposeResponsesUpstreamError = %t, want %t", got, tc.want)
			}
		})
	}

	if shouldExposeResponsesUpstreamError(nil) {
		t.Fatal("nil error message must not be exposed")
	}
}

func TestForwardResponsesWebsocketTreatsErrorPayloadAsTerminal(t *testing.T) {
	gin.SetMode(gin.TestMode)
	workspace := base64.StdEncoding.EncodeToString([]byte(`{"error":{"code":"invalid_workspace_selected","message":"private"}}`))
	for _, tc := range []struct {
		name, payload string
		wantPayload   string
		status        int
	}{
		{"request error", `{"type":"error","status":400,"error":{"type":"invalid_request_error","message":"invalid request"}}`, "", http.StatusBadRequest},
		{"request rejection", `{"type":"error","event_id":"turn-2","error":{"type":"invalid_request_error","code":"unsupported_value","message":"invalid input"}}`, `{"type":"error","status":400,"event_id":"turn-2","error":{"type":"invalid_request_error","code":"unsupported_value","message":"invalid input"}}`, http.StatusBadRequest},
		{"native plan error", `{"type":"error","error":{"code":"usage_not_included","message":"upgrade required"}}`, "", http.StatusTooManyRequests},
		{"typed plan error", `{"type":"error","error":{"type":"usage_not_included","message":"upgrade required"}}`, `{"type":"error","status":429,"error":{"type":"usage_not_included","message":"upgrade required"}}`, http.StatusTooManyRequests},
		{"plan reset", `{"type":"error","status_code":429,"error":{"code":"usage_limit_reached","resets_at":2000000000}}`, `{"type":"error","status_code":429,"error":{"code":"usage_limit_reached","type":"usage_limit_reached","resets_at":2000000000}}`, http.StatusTooManyRequests},
		{"native policy capacity", `{"type":"error","error":{"code":"policy_capacity_unavailable","message":"busy"}}`, "", http.StatusBadGateway},
		{"native spend limit", `{"type":"error","error":{"code":"project_spend_limit_exceeded","headers":{"retry-after":"300"}}}`, "", http.StatusBadGateway},
		{"native access rejection", `{"type":"response.failed","response":{"error":{"code":"access_program_not_enabled","message":"access denied"}}}`, "", http.StatusBadGateway},
		{"access rejection", `{"type":"error","status_code":403,"error":{"code":"access_program_not_enabled","message":"access denied"}}`, "", http.StatusForbidden},
		{"workspace detail", `{"type":"error","status":"403","status_code":403,"detail":{"code":"codex_workspace_access_denied"}}`, `{"type":"error","status":403,"detail":{"code":"codex_workspace_access_denied"}}`, http.StatusForbidden},
		{"workspace header", `{"type":"error","status":403,"headers":{"x-error-json":"` + workspace + `","x-request-id":"r1"}}`, `{"type":"error","status":403,"error":{"code":"invalid_workspace_selected"},"headers":{"x-request-id":"r1"}}`, http.StatusForbidden},
		{"workspace body priority", `{"type":"error","status":403,"error":{"code":"access_program_not_enabled","headers":{"X-Error-Json":"` + workspace + `","retry-after":"3"}}}`, `{"type":"error","status":403,"error":{"code":"access_program_not_enabled","headers":{"retry-after":"3"}}}`, http.StatusForbidden},
		{"unknown model", `{"type":"error","status":404,"error":{"code":"model_not_found","message":"unknown model"}}`, "", http.StatusNotFound},
		{"context window", `{"type":"error","status":400,"error":{"code":"context_too_large","message":"too long"}}`, `{"type":"error","status":400,"error":{"code":"context_length_exceeded","message":"too long"}}`, http.StatusBadRequest},
		{"slow down", `{"type":"error","error":{"code":"slow_down","message":"retry later"}}`, `{"type":"error","status":503,"error":{"code":"slow_down","message":"retry later"}}`, http.StatusBadGateway},
		{"quota error", `{"type":"error","status":429,"error":{"type":"usage_limit_reached","message":"quota exhausted"}}`, "", http.StatusTooManyRequests},
		{"quota response", `{"type":"response.failed","response":{"error":{"status_code":429,"type":"usage_limit_reached","message":"quota exhausted"}}}`, "", http.StatusTooManyRequests},
		{"typeless request error", `{"error":{"status_code":400,"type":"invalid_request_error","message":"invalid request"}}`, `{"status":400,"error":{"status_code":400,"type":"invalid_request_error","message":"invalid request"},"type":"error"}`, http.StatusBadRequest},
		{"typeless nested quota", `{"body":{"status":429,"error":{"type":"usage_limit_reached","message":"quota exhausted"},"headers":{"retry-after":"12","set-cookie":"internal"}}}`, `{"type":"error","error":{"type":"usage_limit_reached","message":"quota exhausted"},"status":429,"headers":{"Retry-After":"12"}}`, http.StatusTooManyRequests},
		{"inferred rate limit", `{"type":"error","error":{"code":"rate_limit_exceeded","message":"too many requests"}}`, `{"type":"error","error":{"code":"rate_limit_exceeded","message":"too many requests"},"status":429}`, http.StatusTooManyRequests},
		{"scalar message", `{"type":"error","status":429,"error":"too many requests"}`, `{"type":"error","status":429,"error":{"message":"too many requests"}}`, http.StatusTooManyRequests},
		{"flat rate limit", `{"code":"rate_limit_exceeded","message":"busy"}`, `{"type":"error","status":429,"error":{"code":"rate_limit_exceeded","message":"busy"}}`, http.StatusTooManyRequests},
		{"flat quota", `{"type":"error","error_type":"usage_limit_reached","message":"limit reached","resets_at":2000000000}`, `{"type":"error","status":429,"error":{"type":"usage_limit_reached","message":"limit reached","resets_at":2000000000}}`, http.StatusTooManyRequests},
		{"billing quota", `{"type":"error","status":402,"error":{"code":"credit_balance_exhausted","message":"credit empty"}}`, `{"type":"error","status":429,"error":{"code":"credit_balance_exhausted","message":"credit empty"}}`, http.StatusTooManyRequests},
		{"turn capacity", `{"type":"error","error":{"code":"turn_rate_limit_exceeded","message":"busy"}}`, `{"type":"error","error":{"code":"turn_rate_limit_exceeded","message":"busy"},"status":429}`, http.StatusTooManyRequests},
		{"quota status alias", `{"type":"error","status_code":429,"error":{"code":"subscription_sharing_usage_limit_exceeded","message":"limit reached"}}`, "", http.StatusTooManyRequests},
	} {
		for _, metadata := range []string{"", "handshake", "buffered"} {
			t.Run(tc.name+"/"+metadata, func(t *testing.T) {
				serverErrCh := make(chan error, 1)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
					if err != nil {
						serverErrCh <- err
						return
					}
					defer func() { _ = conn.Close() }()
					ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
					ctx.Request = r

					data := make(chan []byte, 2)
					errCh := make(chan *interfaces.ErrorMessage)
					headers := http.Header{}
					if metadata != "" {
						headers.Set(wsTurnStateHeader, "turn-1")
					}
					if metadata == "buffered" {
						data <- []byte(`{"type":"codex.response.metadata","metadata":{"conversation_id":"conversation-1"}}`)
					}
					data <- []byte(tc.payload)
					close(data)
					close(errCh)

					probes := 0
					_, errMsg, replay, errForward := (*OpenAIResponsesAPIHandler)(nil).forwardResponsesWebsocket(
						ctx, newResponsesWebsocketWriter(conn), func(...interface{}) {}, data, errCh,
						headers, newInMemoryWebsocketTimelineLog(), "session-1",
						responsesWebsocketForwardOptions{
							allowTranscriptReplayBeforeOutput: true,
							suppressError: func(*interfaces.ErrorMessage) bool {
								probes++
								return false
							},
						},
					)
					if errForward != nil && !errors.Is(errForward, websocket.ErrCloseSent) {
						serverErrCh <- errForward
						return
					}
					if errMsg == nil || errMsg.StatusCode != tc.status || replay || probes != 1 {
						serverErrCh <- fmt.Errorf("terminal result: error=%v replay=%t probes=%d; want status=%d and one probe", errMsg, replay, probes, tc.status)
						return
					}
					serverErrCh <- nil
				}))
				defer server.Close()

				conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), http.Header{"User-Agent": {"codex_cli_rs/1.0"}})
				if errDial != nil {
					t.Fatal(errDial)
				}
				defer func() { _ = conn.Close() }()
				if metadata != "" {
					_, payload, errRead := readResponsesWebsocketTestMessage(t, conn)
					if errRead != nil {
						t.Fatal(errRead)
					}
					if ojson.GetBytes(payload, "type").String() != "response.metadata" || ojson.GetBytes(payload, "headers").Get(wsTurnStateHeader).String() != "turn-1" {
						t.Fatalf("turn state metadata = %s", payload)
					}
				}
				if metadata == "buffered" {
					_, payload, errRead := readResponsesWebsocketTestMessage(t, conn)
					if errRead != nil {
						t.Fatal(errRead)
					}
					if ojson.GetBytes(payload, "type").String() != "codex.response.metadata" {
						t.Fatalf("buffered metadata = %s", payload)
					}
				}
				_, payload, errRead := readResponsesWebsocketTestMessage(t, conn)
				if errRead != nil {
					t.Fatal(errRead)
				}
				if tc.wantPayload == "" {
					if string(payload) != tc.payload {
						t.Fatalf("terminal payload = %s, want original %s", payload, tc.payload)
					}
				} else {
					assertJSONSemanticallyEqual(t, payload, tc.wantPayload)
				}
				if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
					t.Fatal(errServer)
				}
				if _, extra, errRead := readResponsesWebsocketTestMessage(t, conn); errRead == nil {
					t.Fatalf("received another payload after the terminal error: %s", extra)
				}
			})
		}
	}
}

func TestForwardResponsesWebsocketLogsAttemptedResponseOnWriteFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)

	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte, 1)
		errCh := make(chan *interfaces.ErrorMessage)
		data <- []byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-1\",\"output\":[{\"type\":\"message\",\"id\":\"out-1\"}]}}\n\n")
		close(data)
		close(errCh)

		timelineLog := newInMemoryWebsocketTimelineLog()
		if errClose := conn.Close(); errClose != nil {
			serverErrCh <- errClose
			return
		}

		_, _, _, err = (*OpenAIResponsesAPIHandler)(nil).forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			timelineLog,
			"session-1",
		)
		if err == nil {
			serverErrCh <- errors.New("expected websocket write failure")
			return
		}
		if !strings.Contains(timelineLog.String(), "Event: websocket.response") {
			serverErrCh <- errors.New("websocket timeline did not capture attempted downstream response")
			return
		}
		if !strings.Contains(timelineLog.String(), "\"type\":\"response.completed\"") {
			serverErrCh <- errors.New("websocket timeline did not retain attempted payload")
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestForwardResponsesWebsocketDeliversPreviousResponseErrorAfterOutput(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	for _, tc := range []struct {
		name  string
		event string
	}{
		{"created", `{"type":"response.created","response":{"id":"resp-1"}}`},
		{"in progress", `{"type":"response.in_progress","response":{"id":"resp-1"}}`},
		{"output item", `{"type":"response.output_item.done","item":{"id":"out-partial","type":"message","role":"assistant","content":[{"type":"output_text","text":"partial"}]},"output_index":0}`},
		{"model header", `{"type":"response.metadata","headers":{"x-codex-turn-state":"state-1","openai-model":"test-model"}}`},
		{"verification", `{"type":"response.metadata","headers":{"x-codex-turn-state":"state-1"},"metadata":{"openai_verification_recommendation":["verify"]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serverErrCh := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
				if err != nil {
					serverErrCh <- err
					return
				}
				defer func() { _ = conn.Close() }()
				ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
				ctx.Request = r

				data := make(chan []byte)
				errCh := make(chan *interfaces.ErrorMessage, 1)
				go func() {
					data <- []byte("data: " + tc.event + "\n\n")
					errCh <- &interfaces.ErrorMessage{
						StatusCode: http.StatusBadRequest,
						Error: websocketPinnedFailoverStatusError{
							status: http.StatusBadRequest,
							msg:    `{"error":{"message":"previous response with id 'resp-1' not found","type":"invalid_request_error","code":"previous_response_not_found"}}`,
						},
						Addon: http.Header{"x-request-id": {"req-previous-response"}},
					}
					close(errCh)
					close(data)
				}()

				_, errMsg, replay, errForward := h.forwardResponsesWebsocket(
					ctx, newResponsesWebsocketWriter(conn), func(...interface{}) {}, data, errCh,
					nil, newInMemoryWebsocketTimelineLog(), "session-1",
					responsesWebsocketForwardOptions{
						suppressError:                     func(*interfaces.ErrorMessage) bool { return true },
						allowTranscriptReplayBeforeOutput: true,
					},
				)
				if replay || !errors.Is(errForward, websocket.ErrCloseSent) || !shouldRetryResponsesWebsocketTranscriptReplay(errMsg) {
					serverErrCh <- fmt.Errorf("expected terminal previous-response error after output, got replay=%t error=%v close=%v", replay, errMsg, errForward)
					return
				}
				serverErrCh <- nil
			}))
			defer server.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), http.Header{"User-Agent": {"codex_cli_rs/1.0"}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()

			_, first, errRead := readResponsesWebsocketTestMessage(t, conn)
			if errRead != nil || string(first) != tc.event {
				t.Fatalf("first frame = %s, want %s, err = %v", first, tc.event, errRead)
			}
			_, payload, errRead := readResponsesWebsocketTestMessage(t, conn)
			if errRead != nil {
				t.Fatal(errRead)
			}
			terminal := ojson.ParseBytes(payload)
			if terminal.Get("type").String() != wsEventTypeError || terminal.Get("status").Int() != http.StatusBadRequest ||
				terminal.Get("error.code").String() != "previous_response_not_found" || terminal.Get("headers.x-request-id").String() != "req-previous-response" {
				t.Fatalf("terminal frame = %s", payload)
			}
			if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
				t.Fatal(errServer)
			}
		})
	}
}

func TestForwardResponsesWebsocketPrioritizesPendingErrorWhenDataCloses(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte)
		errCh := make(chan *interfaces.ErrorMessage, 1)
		errCh <- &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error: websocketPinnedFailoverStatusError{
				status: http.StatusBadRequest,
				msg:    `{"error":{"message":"previous response with id 'resp-1' not found","type":"invalid_request_error","code":"previous_response_not_found"}}`,
			},
		}
		close(errCh)
		close(data)

		_, errMsg, replayAllowed, err := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
			responsesWebsocketForwardOptions{allowTranscriptReplayBeforeOutput: true},
		)
		if err != nil {
			serverErrCh <- err
			return
		}
		if errMsg == nil {
			serverErrCh <- errors.New("expected pending previous_response_not_found error")
			return
		}
		if !replayAllowed {
			serverErrCh <- errors.New("expected pending error to allow transcript replay")
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestForwardResponsesWebsocketReplaysConnectionLimitBeforeOutput(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte)
		errCh := make(chan *interfaces.ErrorMessage, 1)
		errCh <- &interfaces.ErrorMessage{
			StatusCode: http.StatusTooManyRequests,
			Error:      errors.New(`{"error":{"code":"websocket_connection_limit_reached","message":"too many websockets"}}`),
		}
		close(errCh)
		close(data)

		_, errMsg, replayAllowed, err := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
			responsesWebsocketForwardOptions{allowTranscriptReplayBeforeOutput: true},
		)
		if err != nil {
			serverErrCh <- err
			return
		}
		if errMsg == nil {
			serverErrCh <- errors.New("expected websocket connection limit error")
			return
		}
		if !replayAllowed {
			serverErrCh <- errors.New("expected websocket connection limit to allow transcript replay")
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestForwardResponsesWebsocketDoesNotWaitForFinalErrorAfterDataCloses(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte)
		errCh := make(chan *interfaces.ErrorMessage)
		close(data)

		_, errMsg, replayAllowed, err := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
			responsesWebsocketForwardOptions{allowTranscriptReplayBeforeOutput: true},
		)
		if !errors.Is(err, websocket.ErrCloseSent) {
			serverErrCh <- fmt.Errorf("expected closed websocket, got %v", err)
			return
		}
		if errMsg == nil || errMsg.Error == nil || !strings.Contains(errMsg.Error.Error(), "stream closed before response.completed") {
			serverErrCh <- fmt.Errorf("expected stream closed error, got %v", errMsg)
			return
		}
		if replayAllowed {
			serverErrCh <- errors.New("stream closed error must not allow transcript replay")
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	_, _, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if !websocket.IsCloseError(errReadMessage, websocket.CloseAbnormalClosure) {
		t.Fatalf("expected closed websocket for an empty upstream stream, got %v", errReadMessage)
	}

	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestForwardResponsesWebsocketIgnoresErrorAfterCompleted(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte)
		errCh := make(chan *interfaces.ErrorMessage, 1)
		go func() {
			data <- []byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-1\",\"output\":[{\"type\":\"message\",\"id\":\"out-1\"}]}}\n\n")
			errCh <- &interfaces.ErrorMessage{
				StatusCode: http.StatusBadRequest,
				Error:      errors.New("late upstream error"),
			}
			close(data)
			close(errCh)
		}()

		completedOutput, errMsg, replayAllowed, err := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
			responsesWebsocketForwardOptions{allowTranscriptReplayBeforeOutput: true},
		)
		if err != nil {
			serverErrCh <- err
			return
		}
		if errMsg != nil {
			serverErrCh <- fmt.Errorf("late error after completed was not ignored: %v", errMsg)
			return
		}
		if replayAllowed {
			serverErrCh <- errors.New("completed response must not allow transcript replay")
			return
		}
		if got := ojson.GetBytes(completedOutput, "0.id").String(); got != "out-1" {
			serverErrCh <- fmt.Errorf("completed output id = %s, want out-1", got)
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	_, payload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read completed websocket message: %v", errReadMessage)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("payload type = %s, want %s: %s", got, wsEventTypeCompleted, payload)
	}
	_, _, errReadMessage = readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage == nil {
		t.Fatal("expected websocket close after completed, got extra message")
	}

	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestForwardResponsesWebsocketForwardsPinnedAuthFailureAfterPayload(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte, 2)
		errCh := make(chan *interfaces.ErrorMessage)
		data <- []byte(`data: {"type":"response.output_item.done","output_index":0,"item":{"id":"msg-1","type":"message","role":"assistant","content":[{"type":"output_text","text":"partial"}]}}` + "\n\n")
		data <- []byte(`data: {"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"status_code":401,"type":"authentication_error","code":"invalid_api_key","message":"invalid token"}}}` + "\n\n")
		close(data)
		close(errCh)

		_, errMsg, replayAllowed, errForward := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
			responsesWebsocketForwardOptions{
				suppressError:                     func(*interfaces.ErrorMessage) bool { return true },
				allowTranscriptReplayBeforeOutput: true,
			},
		)
		if errForward != nil && !errors.Is(errForward, websocket.ErrCloseSent) {
			serverErrCh <- errForward
			return
		}
		if replayAllowed {
			serverErrCh <- errors.New("non-replayable response.failed must not allow transcript replay")
			return
		}
		if errMsg == nil || errMsg.Error == nil || !strings.Contains(errMsg.Error.Error(), "invalid token") {
			serverErrCh <- fmt.Errorf("response.failed error = %v, want invalid token", errMsg)
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	_, payload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read partial websocket message: %v", errReadMessage)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != "response.output_item.done" {
		t.Fatalf("first payload type = %s, want response.output_item.done: %s", got, payload)
	}

	_, payload, errReadMessage = readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read response.failed websocket message: %v", errReadMessage)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != wsEventTypeFailed {
		t.Fatalf("payload type = %s, want %s: %s", got, wsEventTypeFailed, payload)
	}
	if got := ojson.GetBytes(payload, "response.error.code").String(); got != "invalid_api_key" {
		t.Fatalf("response.failed error code = %q, want invalid_api_key: %s", got, payload)
	}

	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestForwardResponsesWebsocketTreatsResponseIncompleteAsTerminalAfterPartialOutput(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	serverErrCh := make(chan error, 1)
	incompletePayload := []byte(`{"type":"response.incomplete","sequence_number":3,"response":{"id":"resp-1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte, 3)
		errCh := make(chan *interfaces.ErrorMessage)
		data <- []byte(`{"type":"response.created","response":{"id":"resp-1"}}`)
		data <- []byte(`{"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"partial"}`)
		data <- incompletePayload

		_, errMsg, replayAllowed, errForward := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
			responsesWebsocketForwardOptions{allowTranscriptReplayBeforeOutput: true},
		)
		close(data)
		close(errCh)
		if errForward != nil {
			serverErrCh <- errForward
			return
		}
		if replayAllowed {
			serverErrCh <- errors.New("response.incomplete after partial output must not allow transcript replay")
			return
		}
		if errMsg == nil || errMsg.StatusCode != http.StatusBadRequest || errMsg.Error == nil ||
			errMsg.Error.Error() != "Incomplete response returned, reason: max_output_tokens" {
			serverErrCh <- fmt.Errorf("response.incomplete error = %#v", errMsg)
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	for _, wantType := range []string{"response.created", "response.output_text.delta", "response.incomplete"} {
		_, payload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
		if errReadMessage != nil {
			t.Fatalf("read %s websocket message: %v", wantType, errReadMessage)
		}
		if got := ojson.GetBytes(payload, "type").String(); got != wantType {
			t.Fatalf("payload type = %s, want %s: %s", got, wantType, payload)
		}
		if wantType == "response.incomplete" && !bytes.Equal(payload, incompletePayload) {
			t.Fatalf("response.incomplete payload changed: got %s want %s", payload, incompletePayload)
		}
	}

	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
	if _, _, errReadMessage := readResponsesWebsocketTestMessage(t, conn); errReadMessage == nil {
		t.Fatal("unexpected websocket message after response.incomplete")
	}
}

func TestForwardResponsesWebsocketReplaysResponseFailedBeforeOutput(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{RequestLog: true}, nil))
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte, 1)
		errCh := make(chan *interfaces.ErrorMessage)
		data <- []byte(`data: {"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"message":"No response found for previous_response_id resp-old"}}}` + "\n\n")
		close(data)
		close(errCh)

		_, errMsg, replayAllowed, errForward := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			nil,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
			responsesWebsocketForwardOptions{allowTranscriptReplayBeforeOutput: true},
		)
		if errForward != nil {
			serverErrCh <- errForward
			return
		}
		if errMsg == nil || !replayAllowed {
			serverErrCh <- fmt.Errorf("response.failed previous_response_id error should allow replay, err=%v replay=%t", errMsg, replayAllowed)
			return
		}
		if _, exists := ctx.Get("API_RESPONSE_ERROR"); exists {
			serverErrCh <- errors.New("forwarded upstream error payload was duplicated as API_RESPONSE_ERROR")
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestForwardResponsesWebsocketDoesNotBridgeTurnStateBeforeReplayBoundary(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			serverErrCh <- errUpgrade
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte, 1)
		errCh := make(chan *interfaces.ErrorMessage)
		data <- []byte("data: {\"type\":\"response.subscription_usage\",\"subscription\":{\"tier\":\"private-tier\"}}\n\n" +
			"data: {\"type\":\"codex.rate_limits\",\"rate_limits\":[]}\n\n" +
			"data: {\"type\":\"response.metadata\",\"headers\":{\"X-Codex-Turn-State\":[\"state-1\"]}}\n\n" +
			"data: {\"type\":\"codex.response.metadata\",\"metadata\":{\"conversation_id\":\"conv-old\"}}\n\n" +
			"data: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-1\",\"status\":\"failed\",\"error\":{\"message\":\"No response found for previous_response_id resp-old\"}}}\n\n")
		close(data)
		close(errCh)
		upstreamHeaders := http.Header{}
		upstreamHeaders.Set(wsTurnStateHeader, "state-1")

		_, errMsg, replayAllowed, errForward := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			upstreamHeaders,
			newInMemoryWebsocketTimelineLog(),
			"session-1",
			responsesWebsocketForwardOptions{allowTranscriptReplayBeforeOutput: true},
		)
		if errForward != nil {
			serverErrCh <- errForward
			return
		}
		if errMsg == nil || !replayAllowed {
			serverErrCh <- fmt.Errorf("response.failed should allow replay after protocol controls, err=%v replay=%t", errMsg, replayAllowed)
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, http.Header{"User-Agent": []string{"codex_cli_rs/1.0"}})
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()

	_, payload, errRead := readResponsesWebsocketTestMessage(t, conn)
	if errRead != nil {
		t.Fatalf("read rate limits payload: %v", errRead)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != "codex.rate_limits" {
		t.Fatalf("payload type = %s, want codex.rate_limits: %s", got, payload)
	}
	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
	_, payload, errRead = readResponsesWebsocketTestMessage(t, conn)
	if errRead == nil {
		t.Fatalf("unexpected payload before replay: %s", payload)
	}
}

func TestResponsesWebsocketTimelineRecordsDisconnectEvent(t *testing.T) {
	gin.SetMode(gin.TestMode)

	manager := coreauth.NewManager(nil, nil, nil)
	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{RequestLog: true}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	logsDir := t.TempDir()

	timelineCh := make(chan string, 1)
	router := gin.New()
	router.GET("/v1/responses/ws", func(c *gin.Context) {
		source, errSource := requestlogging.NewFileBodySourceInDir(logsDir, "websocket-timeline-test")
		if errSource != nil {
			timelineCh <- ""
			return
		}
		c.Set(requestlogging.WebsocketTimelineSourceContextKey, source)
		h.ResponsesWebsocket(c)
		timeline := ""
		if value, exists := c.Get(wsTimelineBodyKey); exists {
			if body, ok := value.([]byte); ok {
				timeline = string(body)
			}
		} else if value, exists := c.Get(requestlogging.WebsocketTimelineSourceContextKey); exists {
			if source, ok := value.(*requestlogging.FileBodySource); ok {
				body, _ := source.Bytes()
				timeline = string(body)
				_ = source.Cleanup()
			}
		}
		if value, exists := c.Get(requestlogging.APIWebsocketTimelineSourceContextKey); exists {
			if source, ok := value.(*requestlogging.FileBodySource); ok {
				_ = source.Cleanup()
			}
		}
		timelineCh <- timeline
	})

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}

	closePayload := websocket.FormatCloseMessage(websocket.CloseGoingAway, "client closing")
	if err = conn.WriteControl(websocket.CloseMessage, closePayload, time.Now().Add(time.Second)); err != nil {
		t.Fatalf("write close control: %v", err)
	}
	_ = conn.Close()

	select {
	case timeline := <-timelineCh:
		if !strings.Contains(timeline, "Event: websocket.disconnect") {
			t.Fatalf("websocket timeline missing disconnect event: %s", timeline)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket timeline")
	}
}

func TestResponsesWebsocketMirrorsUpstreamMessageTooBigDisconnect(t *testing.T) {
	gin.SetMode(gin.TestMode)

	for _, provider := range []string{"codex", "xai"} {
		t.Run(provider, func(t *testing.T) {
			executor := &websocketUpstreamDisconnectExecutor{provider: provider, subscribed: make(chan string, 1)}
			manager := coreauth.NewManager(nil, nil, nil)
			manager.RegisterExecutor(executor)
			modelName := provider + "-disconnect-mirror-model"
			auth := &coreauth.Auth{
				ID:         "auth-" + modelName,
				Provider:   provider,
				Status:     coreauth.StatusActive,
				Attributes: map[string]string{"websockets": "true"},
			}
			if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
				t.Fatalf("Register auth: %v", errRegister)
			}
			registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: modelName}})
			t.Cleanup(func() {
				registry.GetGlobalRegistry().UnregisterClient(auth.ID)
			})
			base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
			h := NewOpenAIResponsesAPIHandler(base)

			router := gin.New()
			router.GET("/v1/responses/ws", h.ResponsesWebsocket)
			server := httptest.NewServer(router)
			defer server.Close()

			wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
			conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				t.Fatalf("dial websocket: %v", err)
			}
			defer func() { _ = conn.Close() }()

			var sessionID string
			select {
			case sessionID = <-executor.subscribed:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for upstream disconnect subscription")
			}

			request := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, modelName)
			sendResponsesWebsocketTestRequest(t, conn, request)
			readErrCh := waitResponsesWebsocketReadyForDisconnect(t, conn)
			executor.TriggerDisconnect(sessionID, &websocket.CloseError{
				Code: websocket.CloseMessageTooBig,
				Text: "message too big",
			})

			err = <-readErrCh
			var closeErr *websocket.CloseError
			if !errors.As(err, &closeErr) {
				t.Fatalf("expected downstream websocket close error, got %v", err)
			}
			if closeErr.Code != websocket.CloseMessageTooBig {
				t.Fatalf("downstream close code = %d, want %d", closeErr.Code, websocket.CloseMessageTooBig)
			}
			if closeErr.Text != "message too big" {
				t.Fatalf("downstream close reason = %q, want message too big", closeErr.Text)
			}
		})
	}
}

func newResponsesWebsocketDisconnectTestConn(t *testing.T, disconnectErr error) *websocket.Conn {
	t.Helper()
	gin.SetMode(gin.TestMode)

	executor := &websocketUpstreamDisconnectExecutor{provider: "codex", subscribed: make(chan string, 1)}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	const modelName = "codex-disconnect-test-model"
	auth := &coreauth.Auth{
		ID:         "auth-" + modelName,
		Provider:   "codex",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("Register auth: %v", errRegister)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: modelName}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})
	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)

	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	t.Cleanup(func() { _ = conn.Close() })

	var sessionID string
	select {
	case sessionID = <-executor.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream disconnect subscription")
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	request := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, modelName)
	sendResponsesWebsocketTestRequest(t, conn, request)
	// The readiness pong confirms the completed response writer has returned.
	conn.SetPongHandler(func(string) error {
		executor.TriggerDisconnect(sessionID, disconnectErr)
		return nil
	})
	if errWrite := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)); errWrite != nil {
		t.Fatalf("write readiness ping: %v", errWrite)
	}
	return conn
}

func TestResponsesWebsocketSendsJSONErrorOnUpstreamCyberPolicyDisconnect(t *testing.T) {
	cyberPolicyErr := websocketPinnedFailoverStatusError{
		status: http.StatusBadRequest,
		msg:    `{"error":{"type":"invalid_request","code":"cyber_policy","message":"This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request. To get authorized for security work, join the Trusted Access for Cyber program: https://chatgpt.com/cyber","param":null}}`,
	}
	conn := newResponsesWebsocketDisconnectTestConn(t, cyberPolicyErr)

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	msgType, payload, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("expected downstream text error payload before socket close, got read error: %v", err)
	}
	if msgType != websocket.TextMessage {
		t.Fatalf("msgType = %d, want TextMessage (%d)", msgType, websocket.TextMessage)
	}

	if ojson.GetBytesNoCopy(payload, "type").String() != "error" {
		t.Fatalf("payload type = %q, want %q", ojson.GetBytesNoCopy(payload, "type").String(), "error")
	}
	if status := int(ojson.GetBytesNoCopy(payload, "status").Int()); status != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", status, http.StatusBadRequest)
	}
	if ojson.GetBytesNoCopy(payload, "error.code").String() != "cyber_policy" {
		t.Fatalf("error.code = %q, want %q", ojson.GetBytesNoCopy(payload, "error.code").String(), "cyber_policy")
	}
	if !strings.Contains(ojson.GetBytesNoCopy(payload, "error.message").String(), "cybersecurity risk") {
		t.Fatalf("error.message = %q, want cybersecurity risk text", ojson.GetBytesNoCopy(payload, "error.message").String())
	}
	if _, duplicate, errRead := conn.ReadMessage(); errRead == nil {
		t.Fatalf("received duplicate error frame: %s", duplicate)
	}
}

func TestResponsesWebsocketHidesNonClientUpstreamDisconnectErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{
			name: "abnormal closure",
			err: &websocket.CloseError{
				Code: websocket.CloseAbnormalClosure,
				Text: "unexpected EOF",
			},
		},
		{
			name: "upstream read timeout",
			err:  errors.New("read tcp 198.18.0.1:53030->145.223.58.12:6281: i/o timeout"),
		},
		{
			name: "credential rejected",
			err: websocketPinnedFailoverStatusError{
				status: http.StatusUnauthorized,
				msg:    `{"error":{"type":"authentication_error","message":"Invalid token"}}`,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conn := newResponsesWebsocketDisconnectTestConn(t, tc.err)

			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			_, payload, errRead := conn.ReadMessage()
			if errRead == nil {
				t.Fatalf("non-client upstream error was exposed: %s", payload)
			}
			// Nothing may be written downstream: no error frame and no close frame
			// carrying proxy-internal detail, so the client just reconnects.
			var closeErr *websocket.CloseError
			if !errors.As(errRead, &closeErr) {
				t.Fatalf("expected downstream websocket closure, got %v", errRead)
			}
			if closeErr.Code != websocket.CloseAbnormalClosure {
				t.Fatalf("non-client upstream error produced a close frame: %#v", closeErr)
			}
		})
	}
}

// TestResponsesWebsocketExposesCyberPolicyRegardlessOfStatus pins the other
// production shape from main.log: the identical cyber_policy rejection arrives
// with status 400 on the stream path and 502 through the disconnect channel. Both
// must reach the client, because no credential rotation can satisfy the request.
func TestResponsesWebsocketExposesCyberPolicyRegardlessOfStatus(t *testing.T) {
	const cyberPolicyBody = `{"error":{"type":"invalid_request","code":"cyber_policy","message":"This content was flagged for possible cybersecurity risk.","param":null}}`

	for _, status := range []int{http.StatusBadRequest, http.StatusBadGateway, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			conn := newResponsesWebsocketDisconnectTestConn(t, websocketPinnedFailoverStatusError{status: status, msg: cyberPolicyBody})

			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			_, payload, errRead := conn.ReadMessage()
			if errRead != nil {
				t.Fatalf("cyber_policy rejection was hidden at status %d: %v", status, errRead)
			}
			if got := ojson.GetBytesNoCopy(payload, "error.code").String(); got != "cyber_policy" {
				t.Fatalf("error.code = %q, want cyber_policy: %s", got, payload)
			}
		})
	}
}

func TestResponsesWebsocketExposesTerminalOAuthError(t *testing.T) {
	terminalErr := coreauth.NewTerminalAuthError(&coreauth.Error{
		Code:       "auth_unavailable",
		Message:    "no auth available",
		HTTPStatus: http.StatusServiceUnavailable,
	}, errors.New(`token refresh failed with status 401: {"error":{"message":"Refresh credential has already been consumed; sign in again.","type":"invalid_request_error","code":"refresh_token_reused"}}`))

	conn := newResponsesWebsocketDisconnectTestConn(t, terminalErr)
	_, payload, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("terminal OAuth rejection was hidden: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(payload, "type").String(); got != "error" {
		t.Fatalf("type = %q, want error: %s", got, payload)
	}
	if got := ojson.GetBytesNoCopy(payload, "status").Int(); got != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503: %s", got, payload)
	}
	if got := ojson.GetBytesNoCopy(payload, "error.type").String(); got != "authentication_error" {
		t.Fatalf("error.type = %q, want authentication_error: %s", got, payload)
	}
	if got := ojson.GetBytesNoCopy(payload, "error.code").String(); got != "upstream_authentication_required" {
		t.Fatalf("error.code = %q, want upstream_authentication_required: %s", got, payload)
	}
	retryable := ojson.GetBytesNoCopy(payload, "error.retryable")
	if !retryable.Exists() || retryable.Bool() {
		t.Fatalf("error.retryable = %v, want explicit false: %s", retryable, payload)
	}
	if !strings.Contains(ojson.GetBytesNoCopy(payload, "error.message").String(), "refresh_token_reused") {
		t.Fatalf("error.message missing refresh_token_reused: %s", payload)
	}
}

func TestResponsesWebsocketTerminalErrorWrittenOnceAcrossForwardAndDisconnect(t *testing.T) {
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		writer := newResponsesWebsocketWriter(conn)
		cyberPolicyErr := websocketPinnedFailoverStatusError{
			status: http.StatusBadRequest,
			msg:    `{"error":{"type":"invalid_request","code":"cyber_policy","message":"blocked"}}`,
		}
		errMsg := &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      cyberPolicyErr,
		}

		start := make(chan struct{})
		resultCh := make(chan error, 2)
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			<-start
			payload, _, errWrite := writeResponsesWebsocketTerminalError(writer, nil, errMsg, nil)
			if !errors.Is(errWrite, websocket.ErrCloseSent) || ojson.GetBytes(payload, "error.code").String() != "cyber_policy" {
				resultCh <- fmt.Errorf("err-channel terminal write failed: err=%v payload=%s", errWrite, payload)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			payload := []byte(`{"type":"error","status":400,"error":{"type":"invalid_request","code":"cyber_policy","message":"blocked"}}`)
			writtenPayload, _, errWrite := writeResponsesWebsocketTerminalError(writer, nil, errMsg, payload)
			if !errors.Is(errWrite, websocket.ErrCloseSent) || ojson.GetBytes(writtenPayload, "error.code").String() != "cyber_policy" {
				resultCh <- fmt.Errorf("payload terminal write failed: err=%v payload=%s", errWrite, writtenPayload)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			writer.closeForUpstreamDisconnect(errMsg.Error, nil)
		}()
		close(start)
		wg.Wait()
		select {
		case errResult := <-resultCh:
			serverErrCh <- errResult
		default:
			serverErrCh <- nil
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	textFrames := 0
	for {
		_, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			break
		}
		textFrames++
		if got := ojson.GetBytesNoCopy(payload, "error.code").String(); got != "cyber_policy" {
			t.Fatalf("terminal error code = %q, want cyber_policy: %s", got, payload)
		}
	}
	if textFrames != 1 {
		t.Fatalf("terminal error frame count = %d, want 1", textFrames)
	}
	if errServer := <-serverErrCh; errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}

func TestResponsesWebsocketIgnoresInactiveProviderDisconnect(t *testing.T) {
	codexExecutor := &websocketUpstreamDisconnectExecutor{provider: "codex", subscribed: make(chan string, 1)}
	xaiExecutor := &websocketUpstreamDisconnectExecutor{provider: "xai", subscribed: make(chan string, 1)}
	conn, codexModel, xaiModel := newResponsesWebsocketProviderTestConn(
		t,
		codexExecutor,
		xaiExecutor,
		"inactive-disconnect-model",
	)

	var codexSessionID string
	select {
	case codexSessionID = <-codexExecutor.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Codex disconnect subscription")
	}
	select {
	case xaiSessionID := <-xaiExecutor.subscribed:
		if xaiSessionID != codexSessionID {
			t.Fatalf("xAI session ID = %q, want %q", xaiSessionID, codexSessionID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for xAI disconnect subscription")
	}

	for _, request := range []string{
		fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-codex"}]}`, codexModel),
		fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-xai-1"}]}`, xaiModel),
	} {
		sendResponsesWebsocketTestRequest(t, conn, request)
	}

	disconnectReady := make(chan struct{}, 1)
	disconnectRelease := make(chan struct{})
	codexExecutor.DelayNextDisconnect(disconnectReady, disconnectRelease)
	if delivered := codexExecutor.TriggerDisconnect(codexSessionID, errors.New("stale Codex disconnect")); !delivered {
		t.Fatal("Codex disconnect was not delivered")
	}
	select {
	case <-disconnectReady:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stale Codex disconnect processing")
	}
	request := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-codex-2"}]}`, codexModel)
	sendResponsesWebsocketTestRequest(t, conn, request)
	close(disconnectRelease)
	request = fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-codex-3"}]}`, codexModel)
	sendResponsesWebsocketTestRequest(t, conn, request)

	activeDisconnectReady := make(chan struct{}, 1)
	activeDisconnectRelease := make(chan struct{})
	codexExecutor.DelayNextDisconnect(activeDisconnectReady, activeDisconnectRelease)
	if delivered := codexExecutor.TriggerDisconnect(codexSessionID, &websocket.CloseError{
		Code: websocket.CloseMessageTooBig,
		Text: "message too big",
	}); !delivered {
		t.Fatal("active Codex disconnect was not delivered")
	}
	select {
	case <-activeDisconnectReady:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for active Codex disconnect processing")
	}
	request = fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-codex-4"}]}`, codexModel)
	sendResponsesWebsocketTestRequest(t, conn, request)
	readErrCh := waitResponsesWebsocketReadyForDisconnect(t, conn)
	close(activeDisconnectRelease)
	select {
	case errRead := <-readErrCh:
		var closeErr *websocket.CloseError
		if !errors.As(errRead, &closeErr) ||
			closeErr.Code != websocket.CloseMessageTooBig ||
			closeErr.Text != "message too big" {
			t.Fatalf("active Codex disconnect close error = %v, want 1009 message too big", errRead)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for active Codex disconnect")
	}
}

func TestResponsesWebsocketInactiveProviderDisconnectForcesReplayOnReturn(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const sourceModel = "codex-inactive-disconnect-replay-source"
	const targetModel = "claude-provider-route-target"
	routeStarted := make(chan struct{}, 1)
	routeRelease := make(chan struct{}, 1)
	codexExecutor := &websocketUpstreamDisconnectExecutor{provider: "codex", subscribed: make(chan string, 1)}
	claudeExecutor := &websocketDirectCaptureExecutor{
		provider: "claude",
		started:  routeStarted,
		release:  routeRelease,
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(codexExecutor)
	manager.RegisterExecutor(claudeExecutor)
	codexAuth := &coreauth.Auth{
		ID:         "auth-codex-inactive-disconnect-replay",
		Provider:   "codex",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	claudeAuth := &coreauth.Auth{
		ID:       "auth-claude-inactive-disconnect-replay",
		Provider: "claude",
		Status:   coreauth.StatusActive,
	}
	for _, auth := range []*coreauth.Auth{codexAuth, claudeAuth} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(codexAuth.ID, codexAuth.Provider, []*registry.ModelInfo{{ID: sourceModel}})
	registry.GetGlobalRegistry().RegisterClient(claudeAuth.ID, claudeAuth.Provider, []*registry.ModelInfo{{ID: targetModel}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(codexAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(claudeAuth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketProviderRouteHost{})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()
	var routeReleaseOnce sync.Once
	releaseRoute := func() {
		routeReleaseOnce.Do(func() {
			routeRelease <- struct{}{}
		})
	}
	defer releaseRoute()

	var sessionID string
	select {
	case sessionID = <-codexExecutor.subscribed:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Codex disconnect subscription")
	}

	firstRequest := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, sourceModel)
	sendResponsesWebsocketTestRequest(t, conn, firstRequest)

	routedRequest := fmt.Sprintf(`{"type":"response.create","model":%q,"route_to_claude":true,"input":[{"type":"message","id":"msg-routed"}]}`, sourceModel)
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(routedRequest)); errWrite != nil {
		t.Fatalf("write routed websocket request: %v", errWrite)
	}
	select {
	case <-routeStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for routed provider")
	}

	disconnectReady := make(chan struct{}, 1)
	disconnectRelease := make(chan struct{}, 1)
	var disconnectReleaseOnce sync.Once
	releaseDisconnect := func() {
		disconnectReleaseOnce.Do(func() {
			disconnectRelease <- struct{}{}
		})
	}
	defer releaseDisconnect()
	codexExecutor.DelayNextDisconnect(disconnectReady, disconnectRelease)
	if delivered := codexExecutor.TriggerDisconnect(sessionID, errors.New("inactive Codex disconnect")); !delivered {
		t.Fatal("Codex disconnect was not delivered")
	}
	select {
	case <-disconnectReady:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for inactive Codex disconnect processing")
	}

	releaseRoute()
	_, routedResponse, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read routed websocket response: %v", errRead)
	}
	if got := ojson.GetBytes(routedResponse, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("routed response type = %q, want %q: %s", got, wsEventTypeCompleted, routedResponse)
	}
	releaseDisconnect()

	resumeRequest := `{"type":"response.create","previous_response_id":"resp-upstream","input":[{"type":"message","id":"msg-2"}]}`
	sendResponsesWebsocketTestRequest(t, conn, resumeRequest)

	payloads := codexExecutor.Payloads()
	if len(payloads) != 2 {
		t.Fatalf("Codex payload count = %d, want 2", len(payloads))
	}
	replayed := payloads[1]
	if ojson.GetBytes(replayed, "previous_response_id").Exists() {
		t.Fatalf("inactive disconnect replay retained previous_response_id: %s", replayed)
	}
	inputRaw := ojson.GetBytes(replayed, "input").Raw
	for _, id := range []string{"msg-1", "out-upstream", "msg-2"} {
		if !strings.Contains(inputRaw, fmt.Sprintf(`"id":"%s"`, id)) {
			t.Fatalf("inactive disconnect replay input missing %s: %s", id, replayed)
		}
	}
}

func TestResponsesWebsocketCodexWebsocketPassthroughPassesCompactedRequestWithoutTranscriptMerge(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketDirectCaptureExecutor{done: make(chan struct{})}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-ws",
		Provider:   "codex",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	firstRequest := []byte(`{"type":"response.create","model":"test-model","input":[{"type":"message","role":"user","content":"first"}]}`)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if errWrite := conn.WriteMessage(websocket.TextMessage, firstRequest); errWrite != nil {
		t.Fatalf("write first websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read first websocket response: %v", errRead)
	}

	compactedRequest := []byte(`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"compaction_summary","summary":"compressed history"},{"type":"message","role":"user","content":"after compaction"}]}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, compactedRequest); errWrite != nil {
		t.Fatalf("write compacted websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read compacted websocket response: %v", errRead)
	}

	select {
	case <-executor.done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket passthrough")
	}

	payloads := executor.Payloads()
	if len(payloads) != 2 {
		t.Fatalf("passthrough payload count = %d, want 2", len(payloads))
	}
	if got := ojson.GetBytesNoCopy(payloads[0], "input").Raw; got != ojson.GetBytesNoCopy(firstRequest, "input").Raw {
		t.Fatalf("first passthrough input = %s, want %s", got, ojson.GetBytesNoCopy(firstRequest, "input").Raw)
	}
	if got := ojson.GetBytesNoCopy(payloads[1], "input").Raw; got != ojson.GetBytesNoCopy(compactedRequest, "input").Raw {
		t.Fatalf("compacted passthrough input = %s, want %s", got, ojson.GetBytesNoCopy(compactedRequest, "input").Raw)
	}
	if ojson.GetBytes(payloads[1], "previous_response_id").Exists() {
		t.Fatalf("compacted passthrough previous_response_id leaked: %s", payloads[1])
	}
	if got := ojson.GetBytes(payloads[1], "model").String(); got != "test-model" {
		t.Fatalf("compacted passthrough model = %s, want test-model", got)
	}
	if bytes.Contains(payloads[1], []byte(`"content":"first"`)) || bytes.Contains(payloads[1], []byte(`"id":"out-1"`)) {
		t.Fatalf("compacted passthrough payload contains stale transcript state: %s", payloads[1])
	}
	authIDs := executor.AuthIDs()
	if len(authIDs) != 2 || authIDs[0] != "auth-ws" || authIDs[1] != "auth-ws" {
		t.Fatalf("passthrough auth IDs = %v, want [auth-ws auth-ws]", authIDs)
	}
}

func TestResponsesWebsocketCodexWebsocketPassthroughDoesNotRepairRawRequest(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketDirectCaptureExecutor{done: make(chan struct{})}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-ws-raw",
		Provider:   "codex",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := []byte(`{"type":"response.create","model":"test-model","input":[{"type":"message","role":"user","content":"first"}]}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, firstRequest); errWrite != nil {
		t.Fatalf("write first websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read first websocket response: %v", errRead)
	}

	rawRequest := []byte(`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"function_call_output","call_id":"missing-call","id":"orphan-output","output":"raw output"}]}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, rawRequest); errWrite != nil {
		t.Fatalf("write raw websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read raw websocket response: %v", errRead)
	}

	select {
	case <-executor.done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket passthrough")
	}

	payloads := executor.Payloads()
	if len(payloads) != 2 {
		t.Fatalf("passthrough payload count = %d, want 2", len(payloads))
	}
	secondPayload := payloads[1]
	if got := ojson.GetBytes(secondPayload, "previous_response_id").String(); got != "resp-1" {
		t.Fatalf("raw passthrough previous_response_id = %s, want resp-1: %s", got, secondPayload)
	}
	input := ojson.GetBytes(secondPayload, "input").Array()
	if len(input) != 1 {
		t.Fatalf("raw passthrough input len = %d, want 1: %s", len(input), secondPayload)
	}
	if got := input[0].Get("id").String(); got != "orphan-output" {
		t.Fatalf("raw passthrough input id = %s, want orphan-output: %s", got, secondPayload)
	}
	authIDs := executor.AuthIDs()
	if len(authIDs) != 2 || authIDs[0] != "auth-ws-raw" || authIDs[1] != "auth-ws-raw" {
		t.Fatalf("passthrough auth IDs = %v, want [auth-ws-raw auth-ws-raw]", authIDs)
	}
}

func TestResponsesWebsocketXAIWebsocketPassthroughKeepsNativeIncrementalRequest(t *testing.T) {
	gin.SetMode(gin.TestMode)

	modelName := "xai-websocket-passthrough-model"
	executor := &websocketDirectCaptureExecutor{provider: "xai", done: make(chan struct{})}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-xai-ws",
		Provider:   "xai",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: modelName}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1","role":"user","content":"first"}]}`, modelName))
	if errWrite := conn.WriteMessage(websocket.TextMessage, firstRequest); errWrite != nil {
		t.Fatalf("write first websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read first websocket response: %v", errRead)
	}

	secondRequest := []byte(`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2","role":"user","content":"second"}]}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, secondRequest); errWrite != nil {
		t.Fatalf("write second websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read second websocket response: %v", errRead)
	}

	select {
	case <-executor.done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket passthrough")
	}

	payloads := executor.Payloads()
	if len(payloads) != 2 {
		t.Fatalf("xai websocket payload count = %d, want 2", len(payloads))
	}
	secondPayload := payloads[1]
	if got := ojson.GetBytesNoCopy(secondPayload, "type").String(); got != wsRequestTypeCreate {
		t.Fatalf("incremental xai payload type = %q, want %q: %s", got, wsRequestTypeCreate, secondPayload)
	}
	if got := ojson.GetBytesNoCopy(secondPayload, "model").String(); got != modelName {
		t.Fatalf("second xai payload model = %s, want %s", got, modelName)
	}
	if got := ojson.GetBytesNoCopy(secondPayload, "previous_response_id").String(); got != "resp-1" {
		t.Fatalf("second xai previous_response_id = %q, want resp-1: %s", got, secondPayload)
	}
	input := ojson.GetBytesNoCopy(secondPayload, "input").Array()
	if len(input) != 1 || input[0].Get("id").String() != "msg-2" {
		t.Fatalf("second xai incremental input is not the client delta: %s", secondPayload)
	}
	authIDs := executor.AuthIDs()
	if len(authIDs) != 2 || authIDs[0] != "auth-xai-ws" || authIDs[1] != "auth-xai-ws" {
		t.Fatalf("xai websocket auth IDs = %v, want [auth-xai-ws auth-xai-ws]", authIDs)
	}
	if got := executor.RequiredUpstreamWebsocketFlags(); len(got) != 2 || got[0] || !got[1] {
		t.Fatalf("required upstream websocket flags = %v, want [false true]", got)
	}
}

func TestResponsesWebsocketProviderRouteRejectsUnsupportedCompactionReplay(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const sourceModel = "codex-provider-route-source"
	const targetModel = "claude-provider-route-target"
	codexExecutor := &websocketDirectCaptureExecutor{provider: "codex"}
	claudeExecutor := &websocketDirectCaptureExecutor{provider: "claude"}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(codexExecutor)
	manager.RegisterExecutor(claudeExecutor)
	codexAuth := &coreauth.Auth{
		ID:         "auth-codex-provider-route",
		Provider:   "codex",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	claudeAuth := &coreauth.Auth{
		ID:       "auth-claude-provider-route",
		Provider: "claude",
		Status:   coreauth.StatusActive,
	}
	for _, auth := range []*coreauth.Auth{codexAuth, claudeAuth} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(codexAuth.ID, codexAuth.Provider, []*registry.ModelInfo{{ID: sourceModel}})
	registry.GetGlobalRegistry().RegisterClient(claudeAuth.ID, claudeAuth.Provider, []*registry.ModelInfo{{ID: targetModel}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(codexAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(claudeAuth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketProviderRouteHost{})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, sourceModel))
	if errWrite := conn.WriteMessage(websocket.TextMessage, firstRequest); errWrite != nil {
		t.Fatalf("write first websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read first websocket response: %v", errRead)
	}

	routedRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"previous_response_id":"resp-1","route_to_claude":true,"input":[{"type":"context_compaction","encrypted_content":"summary"},{"type":"message","id":"msg-routed"}]}`, sourceModel))
	if errWrite := conn.WriteMessage(websocket.TextMessage, routedRequest); errWrite != nil {
		t.Fatalf("write routed websocket message: %v", errWrite)
	}
	_, response, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read routed websocket response: %v", errRead)
	}
	if got := ojson.GetBytes(response, "type").String(); got != wsEventTypeError {
		t.Fatalf("routed response type = %q, want %q: %s", got, wsEventTypeError, response)
	}
	if !strings.Contains(ojson.GetBytes(response, "error.message").String(), "does not support compacted transcript replay") {
		t.Fatalf("routed compact error = %s", response)
	}
	if got := len(codexExecutor.Payloads()); got != 1 {
		t.Fatalf("codex payload count = %d, want 1", got)
	}
	claudePayloads := claudeExecutor.Payloads()
	if len(claudePayloads) != 0 {
		t.Fatalf("Claude received unsupported compact replay: %s", claudePayloads[0])
	}
}

func TestResponsesWebsocketFullRequestCanRouteFromNativeWebsocketToBuiltInProvider(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const sourceModel = "codex-provider-route-source"
	const targetModel = "claude-provider-route-target"
	codexExecutor := &websocketDirectCaptureExecutor{provider: "codex", streamItems: true}
	claudeExecutor := &websocketDirectCaptureExecutor{provider: "claude", streamItems: true}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(codexExecutor)
	manager.RegisterExecutor(claudeExecutor)
	codexAuth := &coreauth.Auth{
		ID:         "auth-codex-provider-route",
		Provider:   "codex",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	claudeAuth := &coreauth.Auth{
		ID:       "auth-claude-provider-route",
		Provider: "claude",
		Status:   coreauth.StatusActive,
	}
	for _, auth := range []*coreauth.Auth{codexAuth, claudeAuth} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(codexAuth.ID, codexAuth.Provider, []*registry.ModelInfo{{ID: sourceModel}})
	registry.GetGlobalRegistry().RegisterClient(claudeAuth.ID, claudeAuth.Provider, []*registry.ModelInfo{{ID: targetModel}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(codexAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(claudeAuth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketProviderRouteHost{})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}],"client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":"true"}}`, sourceModel))
	if errWrite := conn.WriteMessage(websocket.TextMessage, firstRequest); errWrite != nil {
		t.Fatalf("write first websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read first websocket response: %v", errRead)
	}
	_, nativeResponse, errRead := conn.ReadMessage()
	if errRead != nil || ojson.GetBytesNoCopy(nativeResponse, "response.output").Raw != "[]" {
		t.Fatalf("native completion = %s, error = %v", nativeResponse, errRead)
	}

	routedRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"route_to_claude":true,"input":[{"type":"message","id":"msg-routed"}],"client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":"true"}}`, sourceModel))
	if errWrite := conn.WriteMessage(websocket.TextMessage, routedRequest); errWrite != nil {
		t.Fatalf("write routed websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read routed output item: %v", errRead)
	}
	_, response, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read routed websocket response: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(response, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("routed response type = %q, want %q: %s", got, wsEventTypeCompleted, response)
	}
	t.Logf("native completion: %s; routed completion: %s", nativeResponse, response)
	if got := ojson.GetBytesNoCopy(response, "response.output.0.id").String(); got != "out-1" {
		t.Fatalf("cross-provider output repair lost: %s", response)
	}
	if got := len(codexExecutor.Payloads()); got != 1 {
		t.Fatalf("codex payload count = %d, want 1", got)
	}
	claudePayloads := claudeExecutor.Payloads()
	if len(claudePayloads) != 1 {
		t.Fatalf("claude payload count = %d, want 1", len(claudePayloads))
	}
	if got := claudeExecutor.Models(); len(got) != 1 || got[0] != targetModel {
		t.Fatalf("routed models = %v, want [%s]", got, targetModel)
	}
}

func TestResponsesWebsocketProviderRouteDoesNotInheritHTTPFallback(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const sourceModel = "codex-provider-route-http-fallback-source"
	const targetModel = "xai-provider-route-target"
	codexExecutor := &websocketDirectCaptureExecutor{
		provider:            "codex",
		failWebsocketStatus: http.StatusUpgradeRequired,
	}
	xaiExecutor := &websocketDirectCaptureExecutor{provider: "xai"}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(codexExecutor)
	manager.RegisterExecutor(xaiExecutor)
	codexAuth := &coreauth.Auth{
		ID:         "auth-codex-provider-route-http-fallback",
		Provider:   "codex",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	xaiAuth := &coreauth.Auth{
		ID:         "auth-xai-provider-route-http-fallback",
		Provider:   "xai",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	for _, auth := range []*coreauth.Auth{codexAuth, xaiAuth} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(codexAuth.ID, codexAuth.Provider, []*registry.ModelInfo{{ID: sourceModel}})
	registry.GetGlobalRegistry().RegisterClient(xaiAuth.ID, xaiAuth.Provider, []*registry.ModelInfo{{ID: targetModel}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(codexAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(xaiAuth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketProviderRouteHost{})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	requests := []string{
		fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-codex"}]}`, sourceModel),
		fmt.Sprintf(`{"type":"response.create","model":%q,"route_to_xai":true,"input":[{"type":"message","id":"msg-xai"}]}`, sourceModel),
	}
	for i, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write request %d: %v", i+1, errWrite)
		}
		_, response, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read response %d: %v", i+1, errRead)
		}
		if got := ojson.GetBytes(response, "type").String(); got != wsEventTypeCompleted {
			t.Fatalf("response %d type = %q, want %q: %s", i+1, got, wsEventTypeCompleted, response)
		}
	}

	if got := codexExecutor.DownstreamWebsocketFlags(); len(got) != 2 || !got[0] || got[1] {
		t.Fatalf("Codex downstream websocket flags = %v, want [true false]", got)
	}
	if got := xaiExecutor.DownstreamWebsocketFlags(); len(got) != 1 || !got[0] {
		t.Fatalf("routed xAI downstream websocket flags = %v, want [true]", got)
	}
}

func TestResponsesWebsocketFullRequestRouteToCodexPreservesCompaction(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const sourceModel = "claude-provider-route-source"
	const targetModel = "codex-provider-route-target"
	claudeExecutor := &websocketDirectCaptureExecutor{provider: "claude"}
	codexExecutor := &websocketDirectCaptureExecutor{provider: "codex"}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(claudeExecutor)
	manager.RegisterExecutor(codexExecutor)
	claudeAuth := &coreauth.Auth{ID: "auth-claude-route-to-codex", Provider: "claude", Status: coreauth.StatusActive}
	codexAuth := &coreauth.Auth{ID: "auth-codex-route-target", Provider: "codex", Status: coreauth.StatusActive}
	for _, auth := range []*coreauth.Auth{claudeAuth, codexAuth} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(claudeAuth.ID, claudeAuth.Provider, []*registry.ModelInfo{{ID: sourceModel}})
	registry.GetGlobalRegistry().RegisterClient(codexAuth.ID, codexAuth.Provider, []*registry.ModelInfo{{ID: targetModel}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(claudeAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(codexAuth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketProviderRouteHost{})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	request := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"previous_response_id":"resp-stale","route_to_codex":true,"input":[{"type":"context_compaction","encrypted_content":"summary"},{"type":"message","id":"msg-routed"}]}`, sourceModel))
	if errWrite := conn.WriteMessage(websocket.TextMessage, request); errWrite != nil {
		t.Fatalf("write websocket request: %v", errWrite)
	}
	_, response, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read websocket response: %v", errRead)
	}
	if got := ojson.GetBytes(response, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("response type = %q, want %q: %s", got, wsEventTypeCompleted, response)
	}
	if got := len(claudeExecutor.Payloads()); got != 0 {
		t.Fatalf("claude payload count = %d, want 0", got)
	}
	codexPayloads := codexExecutor.Payloads()
	if len(codexPayloads) != 1 {
		t.Fatalf("codex payload count = %d, want 1", len(codexPayloads))
	}
	if got := codexExecutor.Models(); len(got) != 1 || got[0] != targetModel {
		t.Fatalf("routed models = %v, want [%s]", got, targetModel)
	}
	if got := ojson.GetBytes(codexPayloads[0], "input.0.type").String(); got != "context_compaction" {
		t.Fatalf("routed Codex input.0.type = %q, want context_compaction: %s", got, codexPayloads[0])
	}
	if ojson.GetBytes(codexPayloads[0], "previous_response_id").Exists() {
		t.Fatalf("routed Codex replacement retained previous_response_id: %s", codexPayloads[0])
	}
}

func TestResponsesWebsocketHidesProviderRouteAuthFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const sourceModel = "codex-provider-route-failure-source"
	const routedSourceModel = "codex-provider-route-failure-other-source"
	const targetModel = "claude-provider-route-target"
	codexExecutor := &websocketDirectCaptureExecutor{provider: "codex"}
	claudeExecutor := &websocketDirectCaptureExecutor{provider: "claude", failStatus: http.StatusUnauthorized}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(codexExecutor)
	manager.RegisterExecutor(claudeExecutor)
	codexAuth := &coreauth.Auth{ID: "auth-codex-provider-route-failure", Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"websockets": "true"}}
	alternateCodexAuth := &coreauth.Auth{ID: "auth-codex-provider-route-failure-other", Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"websockets": "true"}}
	claudeAuth := &coreauth.Auth{ID: "auth-claude-provider-route-failure", Provider: "claude", Status: coreauth.StatusActive}
	for _, auth := range []*coreauth.Auth{codexAuth, alternateCodexAuth, claudeAuth} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(codexAuth.ID, codexAuth.Provider, []*registry.ModelInfo{{ID: sourceModel}})
	registry.GetGlobalRegistry().RegisterClient(alternateCodexAuth.ID, alternateCodexAuth.Provider, []*registry.ModelInfo{{ID: routedSourceModel}})
	registry.GetGlobalRegistry().RegisterClient(claudeAuth.ID, claudeAuth.Provider, []*registry.ModelInfo{{ID: targetModel}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(codexAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(alternateCodexAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(claudeAuth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketProviderRouteHost{})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, sourceModel)
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(firstRequest)); errWrite != nil {
		t.Fatalf("write first request: %v", errWrite)
	}
	_, firstResponse, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read first response: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(firstResponse, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("first response type = %q, want %q: %s", got, wsEventTypeCompleted, firstResponse)
	}

	routedRequest := fmt.Sprintf(`{"type":"response.create","model":%q,"route_to_claude":true,"input":[{"type":"message","id":"msg-routed"}]}`, sourceModel)
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(routedRequest)); errWrite != nil {
		t.Fatalf("write routed request: %v", errWrite)
	}
	if _, response, errRead := conn.ReadMessage(); errRead == nil {
		t.Fatalf("credential error was exposed to the client: %s", response)
	}

	if got := len(codexExecutor.Payloads()); got != 1 {
		t.Fatalf("codex payload count = %d, want 1", got)
	}
	if got := len(claudeExecutor.Payloads()); got != 1 {
		t.Fatalf("claude payload count = %d, want 1", got)
	}
}

func TestResponsesWebsocketDeltaRouteToBuiltInProviderRequiresFullReplay(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const sourceModel = "codex-provider-route-delta-source"
	const targetModel = "claude-provider-route-target"
	codexExecutor := &websocketDirectCaptureExecutor{provider: "codex"}
	claudeExecutor := &websocketDirectCaptureExecutor{provider: "claude"}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(codexExecutor)
	manager.RegisterExecutor(claudeExecutor)
	codexAuth := &coreauth.Auth{ID: "auth-codex-provider-route-delta", Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"websockets": "true"}}
	claudeAuth := &coreauth.Auth{ID: "auth-claude-provider-route-delta", Provider: "claude", Status: coreauth.StatusActive}
	for _, auth := range []*coreauth.Auth{codexAuth, claudeAuth} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(codexAuth.ID, codexAuth.Provider, []*registry.ModelInfo{{ID: sourceModel}})
	registry.GetGlobalRegistry().RegisterClient(claudeAuth.ID, claudeAuth.Provider, []*registry.ModelInfo{{ID: targetModel}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(codexAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(claudeAuth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketProviderRouteHost{})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, sourceModel))
	if errWrite := conn.WriteMessage(websocket.TextMessage, firstRequest); errWrite != nil {
		t.Fatalf("write first websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read first websocket response: %v", errRead)
	}

	routedDelta := []byte(`{"type":"response.create","route_to_claude":true,"previous_response_id":"resp-1","input":[{"type":"message","id":"msg-routed"}]}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, routedDelta); errWrite != nil {
		t.Fatalf("write routed delta: %v", errWrite)
	}
	_, _, errRead := conn.ReadMessage()
	var closeErr *websocket.CloseError
	if !errors.As(errRead, &closeErr) {
		t.Fatalf("routed delta error = %v, want websocket close", errRead)
	}
	if closeErr.Code != websocket.CloseServiceRestart || closeErr.Text != wsHTTPReplayRequiredCloseReason {
		t.Fatalf("routed delta close = %d %q, want %d %q", closeErr.Code, closeErr.Text, websocket.CloseServiceRestart, wsHTTPReplayRequiredCloseReason)
	}
	if got := len(codexExecutor.Payloads()); got != 1 {
		t.Fatalf("codex payload count = %d, want 1", got)
	}
	if got := len(claudeExecutor.Payloads()); got != 0 {
		t.Fatalf("claude payload count = %d, want 0 before full replay", got)
	}
}

func TestResponsesWebsocketClosesForHTTPReplayWhenWebsocketEligibilityChanges(t *testing.T) {
	gin.SetMode(gin.TestMode)

	modelName := "xai-websocket-mode-change-model"
	executor := &websocketDirectCaptureExecutor{provider: "xai", done: make(chan struct{})}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-xai-mode-change",
		Provider:   "xai",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: modelName}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, modelName))
	if errWrite := conn.WriteMessage(websocket.TextMessage, firstRequest); errWrite != nil {
		t.Fatalf("write first websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read first websocket response: %v", errRead)
	}

	secondRequest := []byte(`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, secondRequest); errWrite != nil {
		t.Fatalf("write second websocket message: %v", errWrite)
	}
	if _, _, errRead := conn.ReadMessage(); errRead != nil {
		t.Fatalf("read second websocket response: %v", errRead)
	}

	updatedAuth := &coreauth.Auth{
		ID:       auth.ID,
		Provider: auth.Provider,
		Status:   coreauth.StatusActive,
	}
	if _, errUpdate := manager.Update(context.Background(), updatedAuth); errUpdate != nil {
		t.Fatalf("Update auth: %v", errUpdate)
	}

	thirdRequest := []byte(`{"type":"response.create","previous_response_id":"resp-2","input":[{"type":"message","id":"msg-3"}]}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, thirdRequest); errWrite != nil {
		t.Fatalf("write third websocket message: %v", errWrite)
	}
	_, _, errRead := conn.ReadMessage()
	var closeErr *websocket.CloseError
	if !errors.As(errRead, &closeErr) {
		t.Fatalf("third response error = %v, want websocket close", errRead)
	}
	if closeErr.Code != websocket.CloseServiceRestart || closeErr.Text != wsHTTPReplayRequiredCloseReason {
		t.Fatalf("third response close = %d %q, want %d %q", closeErr.Code, closeErr.Text, websocket.CloseServiceRestart, wsHTTPReplayRequiredCloseReason)
	}

	payloads := executor.Payloads()
	if len(payloads) != 2 {
		t.Fatalf("executor payload count = %d, want 2; transport switch must not call HTTP upstream", len(payloads))
	}
	second := payloads[1]
	if got := ojson.GetBytesNoCopy(second, "previous_response_id").String(); got != "resp-1" {
		t.Fatalf("stable websocket previous_response_id = %q, want resp-1: %s", got, second)
	}
	if input := ojson.GetBytesNoCopy(second, "input").Array(); len(input) != 1 || input[0].Get("id").String() != "msg-2" {
		t.Fatalf("stable websocket payload is not incremental: %s", second)
	}

	replayConn, _, errDialReplay := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDialReplay != nil {
		t.Fatalf("dial replay websocket: %v", errDialReplay)
	}
	defer func() { _ = replayConn.Close() }()
	fullReplay := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"},{"type":"message","id":"out-1"},{"type":"message","id":"msg-2"},{"type":"message","id":"out-2"},{"type":"message","id":"msg-3"}]}`, modelName))
	if errWrite := replayConn.WriteMessage(websocket.TextMessage, fullReplay); errWrite != nil {
		t.Fatalf("write full replay: %v", errWrite)
	}
	if _, _, errReadReplay := replayConn.ReadMessage(); errReadReplay != nil {
		t.Fatalf("read full replay response: %v", errReadReplay)
	}
	deltaAfterReplay := []byte(`{"type":"response.create","previous_response_id":"resp-3","input":[{"type":"message","id":"msg-4"}]}`)
	if errWrite := replayConn.WriteMessage(websocket.TextMessage, deltaAfterReplay); errWrite != nil {
		t.Fatalf("write delta after replay: %v", errWrite)
	}
	if _, _, errReadReplay := replayConn.ReadMessage(); errReadReplay != nil {
		t.Fatalf("read delta after replay response: %v", errReadReplay)
	}

	payloads = executor.Payloads()
	if len(payloads) != 4 {
		t.Fatalf("executor payload count after replay = %d, want 4", len(payloads))
	}
	httpDelta := payloads[3]
	if ojson.GetBytesNoCopy(httpDelta, "previous_response_id").Exists() {
		t.Fatalf("HTTP-mode delta retained previous_response_id: %s", httpDelta)
	}
	input := ojson.GetBytesNoCopy(httpDelta, "input").Array()
	wantIDs := []string{"msg-1", "out-1", "msg-2", "out-2", "msg-3", "out-3", "msg-4"}
	if len(input) != len(wantIDs) {
		t.Fatalf("HTTP-mode canonical input len = %d, want %d: %s", len(input), len(wantIDs), httpDelta)
	}
	for i, wantID := range wantIDs {
		if got := input[i].Get("id").String(); got != wantID {
			t.Fatalf("HTTP-mode canonical input[%d].id = %q, want %q: %s", i, got, wantID, httpDelta)
		}
	}
}

func TestResponsesWebsocketRejectsUnknownPreviousResponseOnNewSocket(t *testing.T) {
	gin.SetMode(gin.TestMode)

	modelName := "xai-websocket-reconnect-model"
	executor := &websocketDirectCaptureExecutor{provider: "xai"}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-xai-reconnect",
		Provider:   "xai",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: modelName}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	request := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"previous_response_id":"resp-old","input":[{"type":"message","id":"msg-2","role":"user","content":"second"}]}`, modelName))
	if errWrite := conn.WriteMessage(websocket.TextMessage, request); errWrite != nil {
		t.Fatalf("write websocket message: %v", errWrite)
	}
	_, payload, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read websocket response: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(payload, "type").String(); got != wsEventTypeError {
		t.Fatalf("response type = %q, want %q: %s", got, wsEventTypeError, payload)
	}
	if got := int(ojson.GetBytesNoCopy(payload, "status").Int()); got != http.StatusConflict {
		t.Fatalf("response status = %d, want %d: %s", got, http.StatusConflict, payload)
	}
	if got := ojson.GetBytesNoCopy(payload, "error.code").String(); got != "previous_response_not_found" {
		t.Fatalf("response error code = %q, want previous_response_not_found: %s", got, payload)
	}
	if got := len(executor.Payloads()); got != 0 {
		t.Fatalf("executor payload count = %d, want 0", got)
	}

	recoveryRequest := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"},{"type":"message","id":"out-1","role":"assistant"},{"type":"message","id":"msg-2"}]}`, modelName))
	if errWrite := conn.WriteMessage(websocket.TextMessage, recoveryRequest); errWrite != nil {
		t.Fatalf("write full recovery message: %v", errWrite)
	}
	_, recoveryPayload, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read full recovery response: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(recoveryPayload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("recovery response type = %q, want %q: %s", got, wsEventTypeCompleted, recoveryPayload)
	}
	payloads := executor.Payloads()
	if len(payloads) != 1 {
		t.Fatalf("executor payload count after recovery = %d, want 1", len(payloads))
	}
	if got := len(ojson.GetBytesNoCopy(payloads[0], "input").Array()); got != 3 {
		t.Fatalf("full recovery input len = %d, want 3: %s", got, payloads[0])
	}
}

func TestResponsesWebsocketClosesAfterNonRetryableClientError(t *testing.T) {
	gin.SetMode(gin.TestMode)

	modelName := "xai-websocket-rollback-model"
	executor := &websocketCanonicalRollbackExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:       "auth-xai-rollback",
		Provider: "xai",
		Status:   coreauth.StatusActive,
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: modelName}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Session-Id": []string{"rollback-tool-cache-session"}})
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, modelName)
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(firstRequest)); errWrite != nil {
		t.Fatalf("write first websocket message: %v", errWrite)
	}
	_, firstResponse, errRead := conn.ReadMessage()
	if errRead != nil || ojson.GetBytesNoCopy(firstResponse, "type").String() != wsEventTypeCompleted {
		t.Fatalf("first websocket response = %s, err=%v", firstResponse, errRead)
	}

	failedRequest := `{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"function_call","id":"fc-failed","call_id":"failed-call","name":"failed_tool","arguments":"{}"},{"type":"function_call_output","id":"fco-failed","call_id":"failed-call","output":"must-not-survive"}]}`
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(failedRequest)); errWrite != nil {
		t.Fatalf("write failed websocket message: %v", errWrite)
	}
	_, errorResponse, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read client error response: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(errorResponse, "type").String(); got != wsEventTypeError {
		t.Fatalf("client error response type = %q, want %q: %s", got, wsEventTypeError, errorResponse)
	}
	if got := int(ojson.GetBytesNoCopy(errorResponse, "status").Int()); got != http.StatusBadRequest {
		t.Fatalf("client error response status = %d, want %d: %s", got, http.StatusBadRequest, errorResponse)
	}
	if _, duplicate, errRead := conn.ReadMessage(); errRead == nil {
		t.Fatalf("received frame after terminal client error: %s", duplicate)
	}

	if got := len(executor.Payloads()); got != 2 {
		t.Fatalf("executor payload count = %d, want 2", got)
	}
}

// itemNotPersistedUpstreamMessage is the verbatim upstream 404 text raised when a
// turn references a response item the upstream never stored because `store` was
// false. It arrives as plain text, not as a JSON error body.
const itemNotPersistedUpstreamMessage = "Item with id 'rs_0b5f3eb6f51f175c0169ca74e4a85881998539920821603a74' not found. Items are not persisted when `store` is set to false. Try again with `store` set to true, or remove this item from your input."

// TestResponsesWebsocketExposesItemNotPersistedAndRecoversOnReconnect pins the
// store=false item miss end to end. The client must be told (it has to drop the
// stale reference; retrying the same input can never succeed), and the
// conversation must survive: after reconnecting with the full input the turn
// succeeds, and no stale per-socket transcript leaks into the new connection.
func TestResponsesWebsocketExposesItemNotPersistedAndRecoversOnReconnect(t *testing.T) {
	gin.SetMode(gin.TestMode)

	modelName := "xai-item-miss-model"
	executor := &websocketCanonicalRollbackExecutor{
		failErr: websocketPinnedFailoverStatusError{
			status: http.StatusNotFound,
			msg:    itemNotPersistedUpstreamMessage,
		},
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: "auth-xai-item-miss", Provider: "xai", Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: modelName}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	sessionHeader := http.Header{"Session-Id": []string{"item-miss-session"}}

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, sessionHeader)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	firstRequest := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, modelName)
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(firstRequest)); errWrite != nil {
		t.Fatalf("write first request: %v", errWrite)
	}
	if _, firstResponse, errRead := conn.ReadMessage(); errRead != nil ||
		ojson.GetBytesNoCopy(firstResponse, "type").String() != wsEventTypeCompleted {
		t.Fatalf("first response = %s, err=%v", firstResponse, errRead)
	}

	// The turn references a reasoning item the upstream no longer holds.
	staleRequest := `{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"reasoning","id":"rs_0b5f3eb6f51f175c0169ca74e4a85881998539920821603a74"},{"type":"message","id":"msg-2"}]}`
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(staleRequest)); errWrite != nil {
		t.Fatalf("write stale request: %v", errWrite)
	}
	_, errorResponse, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("item miss was hidden from the client: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(errorResponse, "type").String(); got != wsEventTypeError {
		t.Fatalf("response type = %q, want %q: %s", got, wsEventTypeError, errorResponse)
	}
	if got := int(ojson.GetBytesNoCopy(errorResponse, "status").Int()); got != http.StatusNotFound {
		t.Fatalf("status = %d, want %d: %s", got, http.StatusNotFound, errorResponse)
	}
	if msg := ojson.GetBytesNoCopy(errorResponse, "error.message").String(); !strings.Contains(msg, "Items are not persisted") {
		t.Fatalf("error.message lost the upstream reason: %q", msg)
	}
	if _, extra, errRead := conn.ReadMessage(); errRead == nil {
		t.Fatalf("received frame after terminal error: %s", extra)
	}

	// The client rebuilds the conversation on a new socket with the full input.
	reconn, _, errDial := websocket.DefaultDialer.Dial(wsURL, sessionHeader)
	if errDial != nil {
		t.Fatalf("reconnect websocket: %v", errDial)
	}
	defer func() { _ = reconn.Close() }()

	fullRequest := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"},{"type":"message","id":"msg-2"}]}`, modelName)
	if errWrite := reconn.WriteMessage(websocket.TextMessage, []byte(fullRequest)); errWrite != nil {
		t.Fatalf("write rebuilt request: %v", errWrite)
	}
	_, recovered, errRead := reconn.ReadMessage()
	if errRead != nil {
		t.Fatalf("read rebuilt response: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(recovered, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("rebuilt response type = %q, want %q: %s", got, wsEventTypeCompleted, recovered)
	}

	payloads := executor.Payloads()
	if len(payloads) != 3 {
		t.Fatalf("upstream payload count = %d, want 3", len(payloads))
	}
	// The rebuilt turn must carry the full input and none of the failed turn's state.
	rebuilt := payloads[2]
	if got := ojson.GetBytesNoCopy(rebuilt, "previous_response_id").String(); got != "" {
		t.Fatalf("rebuilt upstream request still pinned previous_response_id=%q: %s", got, rebuilt)
	}
	inputIDs := ojson.GetBytesNoCopy(rebuilt, "input.#.id").Array()
	if len(inputIDs) != 2 || inputIDs[0].String() != "msg-1" || inputIDs[1].String() != "msg-2" {
		t.Fatalf("rebuilt upstream input lost context: %s", rebuilt)
	}
	if strings.Contains(string(rebuilt), "rs_0b5f3eb6f51f175c0169ca74e4a85881998539920821603a74") {
		t.Fatalf("rebuilt upstream request replayed the stale item: %s", rebuilt)
	}
}

func TestResponsesWebsocketSwitchesPinnedAuthAcrossProviders(t *testing.T) {
	for _, testCase := range []struct {
		name                      string
		xaiWebsockets             bool
		returnToDifferentXAIModel bool
	}{
		{name: "xai SSE", xaiWebsockets: false},
		{name: "xai websocket", xaiWebsockets: true},
		{name: "xai websocket different model", xaiWebsockets: true, returnToDifferentXAIModel: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			gin.SetMode(gin.TestMode)

			xaiModel := "xai-provider-switch-" + strings.ReplaceAll(testCase.name, " ", "-")
			returnXAIModel := xaiModel
			if testCase.returnToDifferentXAIModel {
				returnXAIModel += "-return"
			}
			codexModel := "codex-provider-switch-" + strings.ReplaceAll(testCase.name, " ", "-")
			xaiExecutor := &websocketDirectCaptureExecutor{provider: "xai"}
			codexExecutor := &websocketDirectCaptureExecutor{provider: "codex"}

			xaiAuth := &coreauth.Auth{
				ID:       "auth-" + xaiModel,
				Provider: "xai",
				Status:   coreauth.StatusActive,
			}
			if testCase.xaiWebsockets {
				xaiAuth.Attributes = map[string]string{"websockets": "true"}
			}
			codexAuth := &coreauth.Auth{
				ID:         "auth-" + codexModel,
				Provider:   "codex",
				Status:     coreauth.StatusActive,
				Attributes: map[string]string{"websockets": "true"},
			}
			selector := &orderedWebsocketSelector{order: []string{xaiAuth.ID, codexAuth.ID}}
			manager := coreauth.NewManager(nil, selector, nil)
			manager.RegisterExecutor(xaiExecutor)
			manager.RegisterExecutor(codexExecutor)
			if _, errRegister := manager.Register(context.Background(), xaiAuth); errRegister != nil {
				t.Fatalf("Register xAI auth: %v", errRegister)
			}
			if _, errRegister := manager.Register(context.Background(), codexAuth); errRegister != nil {
				t.Fatalf("Register Codex auth: %v", errRegister)
			}

			registry.GetGlobalRegistry().RegisterClient(xaiAuth.ID, xaiAuth.Provider, []*registry.ModelInfo{{ID: xaiModel}})
			registry.GetGlobalRegistry().RegisterClient(codexAuth.ID, codexAuth.Provider, []*registry.ModelInfo{{ID: codexModel}})
			registeredAuthIDs := []string{xaiAuth.ID, codexAuth.ID}
			if testCase.xaiWebsockets {
				xaiAlternateAuth := &coreauth.Auth{
					ID:         "auth-alternate-" + xaiModel,
					Provider:   "xai",
					Status:     coreauth.StatusActive,
					Attributes: map[string]string{"websockets": "true"},
				}
				selector.order = append(selector.order, xaiAlternateAuth.ID)
				if _, errRegister := manager.Register(context.Background(), xaiAlternateAuth); errRegister != nil {
					t.Fatalf("Register alternate xAI auth: %v", errRegister)
				}
				alternateModels := []*registry.ModelInfo{{ID: xaiModel}}
				if testCase.returnToDifferentXAIModel {
					alternateModels = []*registry.ModelInfo{{ID: returnXAIModel}}
				}
				registry.GetGlobalRegistry().RegisterClient(xaiAlternateAuth.ID, xaiAlternateAuth.Provider, alternateModels)
				registeredAuthIDs = append(registeredAuthIDs, xaiAlternateAuth.ID)
			}
			t.Cleanup(func() {
				for _, authID := range registeredAuthIDs {
					registry.GetGlobalRegistry().UnregisterClient(authID)
				}
			})

			base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
			h := NewOpenAIResponsesAPIHandler(base)
			router := gin.New()
			router.GET("/v1/responses/ws", h.ResponsesWebsocket)

			server := httptest.NewServer(router)
			defer server.Close()

			wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
			conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
			if errDial != nil {
				t.Fatalf("dial websocket: %v", errDial)
			}
			defer func() {
				if errClose := conn.Close(); errClose != nil {
					t.Errorf("close websocket: %v", errClose)
				}
			}()

			requests := []string{
				fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-xai-1"}]}`, xaiModel),
				fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-codex-1"}]}`, codexModel),
				fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-xai-2"}]}`, returnXAIModel),
				`{"type":"response.create","input":[{"type":"message","id":"msg-xai-3"}]}`,
			}
			for index, request := range requests {
				turn := index + 1
				if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
					t.Fatalf("write websocket message %d: %v", turn, errWrite)
				}
				_, payload, errRead := conn.ReadMessage()
				if errRead != nil {
					t.Fatalf("read websocket response %d: %v", turn, errRead)
				}
				if got := ojson.GetBytesNoCopy(payload, "type").String(); got != wsEventTypeCompleted {
					t.Fatalf("response %d type = %s, want %s: %s", turn, got, wsEventTypeCompleted, payload)
				}
			}

			wantReturnAuthID := xaiAuth.ID
			if testCase.returnToDifferentXAIModel {
				wantReturnAuthID = "auth-alternate-" + xaiModel
			}
			if got := xaiExecutor.AuthIDs(); len(got) != 3 || got[0] != xaiAuth.ID || got[1] != wantReturnAuthID || got[2] != wantReturnAuthID {
				t.Fatalf("xAI auth IDs = %v, want [%s %s %s]", got, xaiAuth.ID, wantReturnAuthID, wantReturnAuthID)
			}
			if got := codexExecutor.AuthIDs(); len(got) != 1 || got[0] != codexAuth.ID {
				t.Fatalf("Codex auth IDs = %v, want [%s]", got, codexAuth.ID)
			}
		})
	}
}

func TestResponsesWebsocketScopesUpstreamStateToProvider(t *testing.T) {
	codexExecutor := &websocketGenerationDropExecutor{
		websocketGenerationReplayExecutor: &websocketGenerationReplayExecutor{attempts: []websocketReplayAttempt{websocketReplaySuccess(1)}},
	}
	xaiExecutor := &websocketDirectCaptureExecutor{provider: "xai"}
	conn, codexModel, xaiModel := newResponsesWebsocketProviderTestConn(
		t,
		codexExecutor,
		xaiExecutor,
		"provider-state-model",
	)

	sendResponsesWebsocketTestRequest(t, conn, fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-codex"}]}`, codexModel), "response.output_item.done")
	sendResponsesWebsocketTestRequest(t, conn, fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-xai-1"}]}`, xaiModel))

	codexExecutor.BumpGeneration()
	sendResponsesWebsocketTestRequest(t, conn, fmt.Sprintf(`{"type":"response.create","model":%q,"previous_response_id":"resp-1","input":[{"type":"message","id":"msg-xai-2"}]}`, xaiModel))

	xaiPayloads := xaiExecutor.Payloads()
	if len(xaiPayloads) != 2 {
		t.Fatalf("xAI payload count = %d, want 2", len(xaiPayloads))
	}
	if got := ojson.GetBytes(xaiPayloads[1], "previous_response_id").String(); got != "resp-1" {
		t.Fatalf("xAI previous_response_id = %q, want resp-1; stale Codex generation forced replay: %s", got, xaiPayloads[1])
	}
	input := ojson.GetBytes(xaiPayloads[1], "input").Array()
	if len(input) != 1 || input[0].Get("id").String() != "msg-xai-2" {
		t.Fatalf("xAI incremental input was expanded by stale Codex generation: %s", xaiPayloads[1])
	}

	replacement := `[{"type":"message","role":"assistant","content":"summary"},{"type":"message","role":"user","content":"continue"}]`
	sendResponsesWebsocketTestRequest(t, conn, fmt.Sprintf(`{"type":"response.create","model":%q,"input":%s}`, xaiModel, replacement))
	xaiPayloads = xaiExecutor.Payloads()
	if len(xaiPayloads) != 3 || !jsonRawValuesEqual(ojson.GetBytesNoCopy(xaiPayloads[2], "input").Raw, replacement) {
		t.Fatalf("xAI payloads = %q, want the replacement transcript in the third request", xaiPayloads)
	}
	if got := codexExecutor.DropCalls(); got != 0 {
		t.Fatalf("Codex upstream drop calls = %d, want 0 for xAI transcript replacement", got)
	}
}

func TestResponsesWebsocketPinnedAuthMatchesModel(t *testing.T) {
	handler := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, coreauth.NewManager(nil, nil, nil)))
	modelA := "xai-pinned-auth-model-a"
	modelB := "xai-pinned-auth-model-b"
	auth := &coreauth.Auth{ID: "xai-pinned-auth", Provider: "xai", Status: coreauth.StatusActive}
	otherAuthID := "xai-pinned-auth-other"
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: modelA}})
	registry.GetGlobalRegistry().RegisterClient(otherAuthID, auth.Provider, []*registry.ModelInfo{{ID: modelB}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
		registry.GetGlobalRegistry().UnregisterClient(otherAuthID)
	})

	if !handler.responsesWebsocketPinnedAuthMatchesModel(context.Background(), auth, modelA, modelA, false) {
		t.Fatal("expected registered auth to match its supported model")
	}
	if handler.responsesWebsocketPinnedAuthMatchesModel(context.Background(), auth, modelB, modelA, false) {
		t.Fatal("registered auth matched an unsupported model from the same provider")
	}

	disabledAuth := auth.Clone()
	disabledAuth.Disabled = true
	if handler.responsesWebsocketPinnedAuthMatchesModel(context.Background(), disabledAuth, modelA, modelA, false) {
		t.Fatal("disabled auth matched a model")
	}

	cooldownAuth := auth.Clone()
	cooldownAuth.ModelStates = map[string]*coreauth.ModelState{
		modelA: {Unavailable: true, NextRetryAfter: time.Now().Add(time.Minute)},
	}
	if handler.responsesWebsocketPinnedAuthMatchesModel(context.Background(), cooldownAuth, modelA, modelA, false) {
		t.Fatal("auth in model cooldown matched a model")
	}

	unregisteredAuth := &coreauth.Auth{ID: "unregistered-auth", Provider: "xai", Status: coreauth.StatusActive}
	if handler.responsesWebsocketPinnedAuthMatchesModel(context.Background(), unregisteredAuth, modelA, modelA, false) {
		t.Fatal("unregistered ordinary auth matched a model")
	}
	if !handler.responsesWebsocketPinnedAuthMatchesModel(context.Background(), unregisteredAuth, modelA, modelA, true) {
		t.Fatal("expected Home runtime auth to match its pinned model")
	}
	if handler.responsesWebsocketPinnedAuthMatchesModel(context.Background(), unregisteredAuth, modelB, modelA, true) {
		t.Fatal("Home runtime auth matched a different model")
	}

	homeAuth := &coreauth.Auth{ID: "home-runtime-auth", Provider: "codex", Status: coreauth.StatusActive}
	const homeModel = "home-control-plane-only-model"
	if !handler.responsesWebsocketPinnedAuthMatchesModel(context.Background(), homeAuth, homeModel, homeModel, true) {
		t.Fatal("Home runtime auth did not match its control-plane model")
	}
	for _, provider := range []string{"copilot", "devin"} {
		t.Run(provider+" published route", func(t *testing.T) {
			alias := provider + "-pinned-published-alias"
			source := provider + "-pinned-source"
			auth := &coreauth.Auth{ID: provider + "-pinned-published", Provider: provider, Status: coreauth.StatusActive}
			registry.GetGlobalRegistry().RegisterClient(auth.ID, provider, []*registry.ModelInfo{{ID: alias, SourceModelID: source}})
			t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
			if !handler.responsesWebsocketPinnedAuthMatchesModel(t.Context(), auth, alias, alias, false) {
				t.Fatal("expected published alias to resolve to its available source")
			}
			auth.ModelStates = map[string]*coreauth.ModelState{
				source: {Unavailable: true, NextRetryAfter: time.Now().Add(time.Minute)},
			}
			if handler.responsesWebsocketPinnedAuthMatchesModel(t.Context(), auth, alias, alias, false) {
				t.Fatal("published alias matched a source in cooldown")
			}
		})
	}

}

func TestWebsocketUpstreamSupportsIncrementalInputForModel(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	auth := &coreauth.Auth{
		ID:         "auth-ws",
		Provider:   "test-provider",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	auths, _ := h.responsesWebsocketAvailableAuthsForModel(context.Background(), "test-model")
	if len(auths) != 1 {
		t.Fatalf("available auth count = %d, want 1", len(auths))
	}
	if !responsesWebsocketAuthSupportsIncrementalInput(auths[0]) {
		t.Fatal("selected auth must support incremental input")
	}
}

func TestWebsocketUpstreamSupportsIncrementalInputForXAI(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	auth := &coreauth.Auth{
		ID:         "auth-xai-ws",
		Provider:   "xai",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "xai-test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	auths, _ := h.responsesWebsocketAvailableAuthsForModel(context.Background(), "xai-test-model")
	if len(auths) != 1 {
		t.Fatalf("available auth count = %d, want 1", len(auths))
	}
	if !responsesWebsocketAuthSupportsIncrementalInput(auths[0]) {
		t.Fatal("selected auth must support incremental input")
	}
}

func TestResponsesWebsocketUsesUpstreamWebsocketPassthroughForXAI(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	executor := &websocketProviderCaptureExecutor{provider: "xai"}
	manager.RegisterExecutor(executor)

	modelName := "xai-passthrough-model"
	auth := &coreauth.Auth{
		ID:         "auth-xai-ws",
		Provider:   "xai",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: modelName}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	if !h.responsesWebsocketUsesUpstreamWebsocketPassthrough(context.Background(), modelName) {
		t.Fatalf("expected xai websocket upstream passthrough for %s", modelName)
	}
}

func TestWebsocketUpstreamSupportsCompactionReplayForModel(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	auth := &coreauth.Auth{
		ID:       "auth-codex",
		Provider: "codex",
		Status:   coreauth.StatusActive,
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	if !h.websocketUpstreamSupportsCompactionReplayForModel(context.Background(), "test-model", ojson.Result{}) {
		t.Fatalf("expected codex upstream to support compaction replay")
	}
}

func TestResponsesWebsocketCPACompactionReplay(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, providers := range [][]string{
		{"claude"}, {"kimi"}, {"meta"}, {"openai-compatibility"}, {"openai-compatible-custom"},
		{"openai-compatibility", "openai-compatible-custom"},
	} {
		for _, routed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/provider_route_%t", strings.Join(providers, "+"), routed), func(t *testing.T) {
				model := providers[0] + "-provider-route-target"
				const capsule = "cpa-ag-compact-v1:saved-capsule"
				manager := coreauth.NewManager(nil, nil, nil)
				var executors []*websocketDirectCaptureExecutor
				for _, provider := range providers {
					executor := &websocketDirectCaptureExecutor{provider: provider}
					executors = append(executors, executor)
					manager.RegisterExecutor(executor)
					auth := &coreauth.Auth{ID: provider + "-compact-reconnect", Provider: provider, Status: coreauth.StatusActive}
					if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
						t.Fatal(errRegister)
					}
					registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: model}})
					t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
				}
				base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
				base.SetModelRouterHost(&websocketProviderRouteHost{})
				h := NewOpenAIResponsesAPIHandler(base)
				router := gin.New()
				router.GET("/v1/responses", h.ResponsesWebsocket)
				server := httptest.NewServer(router)
				defer server.Close()
				conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", nil)
				if errDial != nil {
					t.Fatal(errDial)
				}
				defer func() { _ = conn.Close() }()
				request := fmt.Sprintf(`{"type":"response.create","model":%q,%q:%t,"input":[{"type":"compaction","encrypted_content":%q},{"type":"message","role":"user","content":"continue"}]}`, model, "route_to_"+providers[0], routed, capsule)
				if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
					t.Fatal(errWrite)
				}
				_, response, errRead := readResponsesWebsocketTestMessage(t, conn)
				if errRead != nil {
					t.Fatal(errRead)
				}
				if ojson.GetBytes(response, "type").String() != "response.completed" {
					t.Fatalf("replayed response = %s", response)
				}
				routeFields := fmt.Sprintf(`"model":%q,%q:%t`, model, "route_to_"+providers[0], routed)
				parent := sendResponsesWebsocketTestPrewarm(t, conn, fmt.Sprintf(`{"type":"response.create",%s,"generate":false,"input":[{"type":"compaction","encrypted_content":%q}]}`, routeFields, capsule))
				sendResponsesWebsocketTestRequest(t, conn, fmt.Sprintf(`{"type":"response.create",%s,"previous_response_id":%q,"input":[{"type":"message","role":"user","content":"continue"}]}`, routeFields, parent))
				var payloads [][]byte
				for _, executor := range executors {
					payloads = append(payloads, executor.Payloads()...)
				}
				if len(payloads) != 2 {
					t.Fatalf("replay payloads = %q", payloads)
				}
				for _, payload := range payloads {
					if ojson.GetBytes(payload, "input.0.encrypted_content").String() != capsule || ojson.GetBytes(payload, "input.1.content").String() != "continue" {
						t.Fatalf("replayed input = %s", payload)
					}
				}
			})
		}
	}
}

func TestWebsocketUpstreamSupportsCompactionReplayForHomeRequiresPinnedAuth(t *testing.T) {
	const modelName = "home-codex-compact-model"
	const authID = "home-codex-compact-client"

	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(&internalconfig.Config{Home: internalconfig.HomeConfig{Enabled: true}})
	auth := &coreauth.Auth{ID: authID, Provider: "codex", Status: coreauth.StatusActive}
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("Register auth: %v", errRegister)
	}
	registry.GetGlobalRegistry().RegisterClient(authID, "codex", []*registry.ModelInfo{{
		ID:      modelName,
		Created: time.Now().Add(24 * time.Hour).Unix(),
	}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(authID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	if h.websocketUpstreamSupportsCompactionReplayForModel(context.Background(), modelName, ojson.Result{}) {
		t.Fatal("Home cold selection trusted the local model registry")
	}
}

func TestWebsocketUpstreamCompactionReplayRequiresCapableBackends(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	auths := []*coreauth.Auth{
		{ID: "auth-codex", Provider: "codex", Status: coreauth.StatusActive},
		{ID: "auth-claude", Provider: "claude", Status: coreauth.StatusActive},
	}
	for _, auth := range auths {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
		registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			registry.GetGlobalRegistry().UnregisterClient(auth.ID)
		}
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	foreignCapsule := ojson.Parse(`[{"type":"compaction","encrypted_content":"native-codex-capsule"}]`)
	if h.websocketUpstreamSupportsCompactionReplayForModel(context.Background(), "test-model", foreignCapsule) {
		t.Fatal("Claude must reject a native Codex capsule")
	}
	cpaCapsule := ojson.Parse(`[{"type":"compaction","encrypted_content":"cpa-ag-compact-v1:saved-capsule"}]`)
	if !h.websocketUpstreamSupportsCompactionReplayForModel(context.Background(), "test-model", cpaCapsule) {
		t.Fatal("Codex and Claude both support CPA capsules")
	}
}

func TestNormalizeResponsesWebsocketPrewarmFollowupPreservesReplayRules(t *testing.T) {
	warmup := []byte(`{"model":"prewarm-model","input":[{"type":"message","id":"warm-base","role":"developer","content":"base"}]}`)
	supportsReplay := func(input ojson.Result) bool {
		return responsesWebsocketProviderSupportsCompactionReplay("claude", input)
	}
	t.Run("backend compact capability", func(t *testing.T) {
		capsuleWarmup := []byte(`{"model":"prewarm-model","input":[{"type":"compaction","encrypted_content":"cpa-ag-compact-v1:saved-capsule"}]}`)
		followup := []byte(`{"type":"response.create","previous_response_id":"resp_prewarm_test","input":[{"type":"compaction","encrypted_content":"checkpoint"}]}`)
		_, errMsg := normalizeResponsesWebsocketPrewarmFollowup(followup, capsuleWarmup, supportsReplay)
		if errMsg == nil || errMsg.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected unsupported compact replay error, got %#v", errMsg)
		}
	})
	t.Run("trigger sent once", func(t *testing.T) {
		followup := []byte(`{"type":"response.create","previous_response_id":"resp_prewarm_test","input":[{"type":"compaction_trigger"}]}`)
		request, errMsg := normalizeResponsesWebsocketPrewarmFollowup(followup, warmup, supportsReplay)
		if errMsg != nil {
			t.Fatalf("normalize prewarm followup: %v", errMsg.Error)
		}
		if ojson.GetBytes(request, "input.#").Int() != 2 || ojson.GetBytes(request, "input.1.type").String() != "compaction_trigger" {
			t.Fatalf("expected warmup prefix and current trigger upstream: %s", request)
		}
		snapshot := responsesWebsocketSnapshotWithoutCompactionTriggers(request)
		if ojson.GetBytes(snapshot, "input.#").Int() != 1 || ojson.GetBytes(snapshot, "input.0.id").String() != "warm-base" {
			t.Fatalf("expected canonical snapshot containing warmup prefix: %s", snapshot)
		}
		if ojson.GetBytes(request, "previous_response_id").Exists() || ojson.GetBytes(snapshot, "previous_response_id").Exists() {
			t.Fatalf("expected full request and snapshot: request=%s snapshot=%s", request, snapshot)
		}
	})
}

func TestResponsesWebsocketPrewarmPreservesCompactedFollowup(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name, input                                                          string
		parent, failFirst, wrongParent, invalidFirst, invalidType, omitModel bool
		wantPrefix                                                           bool
	}{
		{name: "compacted_delta", input: `[{"type":"compaction","encrypted_content":"opaque-checkpoint"},{"type":"function_call_output","name":"automation_update","output":"current heartbeat"}]`, parent: true, wantPrefix: true},
		{name: "ordinary_delta", input: `[{"type":"function_call_output","name":"automation_update","output":"current heartbeat"}]`, parent: true, wantPrefix: true},
		{name: "failed_attempt_reconnect", input: `[{"type":"compaction","encrypted_content":"opaque-checkpoint"},{"type":"function_call_output","name":"automation_update","output":"current heartbeat"}]`, parent: true, failFirst: true, wantPrefix: true},
		{name: "invalid_delta_retry", input: `[{"type":"compaction","encrypted_content":"opaque-checkpoint"},{"type":"function_call_output","name":"automation_update","output":"current heartbeat"}]`, parent: true, invalidFirst: true, wantPrefix: true},
		{name: "invalid_type_retry", input: `[{"type":"function_call_output","name":"automation_update","output":"current heartbeat"}]`, parent: true, invalidType: true, wantPrefix: true},
		{name: "replacement_inherits_defaults", input: `[{"type":"additional_tools","role":"developer","tools":[]}]`, omitModel: true},
		{name: "invalid_replacement_retry", input: `[{"type":"additional_tools","role":"developer","tools":[]}]`, invalidFirst: true},
		{name: "replacement_empty_tools", input: `[{"type":"additional_tools","role":"developer","tools":[]},{"type":"message","role":"user","content":"replacement"}]`},
		{name: "replacement_new_tools", input: `[{"type":"additional_tools","role":"developer","tools":[{"type":"function","name":"replacement_tool"}]},{"type":"message","role":"user","content":"replacement"}]`},
		{name: "unrelated_parent", input: `[{"type":"message","role":"user","content":"not this warmup"}]`, parent: true, wrongParent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := &websocketPrewarmRetryExecutor{websocketProviderCaptureExecutor: websocketProviderCaptureExecutor{provider: "codex"}, failFirst: tc.failFirst}
			manager := coreauth.NewManager(nil, nil, nil)
			manager.RegisterExecutor(executor)
			auth := &coreauth.Auth{ID: "prewarm-prefix-" + tc.name, Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"websockets": "false"}}
			if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
				t.Fatal(errRegister)
			}
			registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "prewarm-prefix-model"}})
			t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
			h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
			router := gin.New()
			router.GET("/v1/responses/ws", h.ResponsesWebsocket)
			server := httptest.NewServer(router)
			defer server.Close()
			conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", http.Header{"Session_id": []string{auth.ID}})
			if errDial != nil {
				t.Fatal(errDial)
			}
			defer func() {
				_ = conn.Close()
			}()
			send := func(raw string) {
				t.Helper()
				if errSend := conn.WriteMessage(websocket.TextMessage, []byte(raw)); errSend != nil {
					t.Fatal(errSend)
				}
			}
			read := func() []byte {
				t.Helper()
				_, b, errRead := conn.ReadMessage()
				if errRead != nil {
					t.Fatal(errRead)
				}
				return b
			}
			warmup := `{"type":"response.create","model":"prewarm-prefix-model","instructions":"legacy base","generate":false,"input":[{"type":"additional_tools","id":"warm-tools","role":"developer","tools":[{"type":"namespace","name":"functions","tools":[{"type":"custom","name":"exec"}]}]},{"type":"message","id":"warm-base","role":"developer","content":"base instructions"}]}`
			parent := sendResponsesWebsocketTestPrewarm(t, conn, warmup)
			if executor.streamCalls != 0 {
				t.Fatal("warmup reached upstream")
			}
			parentField := ""
			if tc.parent {
				if tc.wrongParent {
					parent = "resp_prewarm_unrelated"
				}
				parentField = fmt.Sprintf(`,"previous_response_id":%q`, parent)
			}
			followup := fmt.Sprintf(`{"type":"response.create","model":"prewarm-prefix-model"%s,"input":%s,"client_metadata":{"source":"automation_heartbeat","keep":"unchanged"}}`, parentField, tc.input)
			if tc.omitModel {
				followup = strings.Replace(followup, `,"model":"prewarm-prefix-model"`, "", 1)
			}
			if tc.invalidType {
				send(fmt.Sprintf(`{"type":"unsupported","previous_response_id":%q,"input":[]}`, parent))
				if ojson.GetBytesNoCopy(read(), "type").String() != "error" || executor.streamCalls != 0 {
					t.Fatal("invalid request type reached upstream")
				}
			}
			if tc.invalidFirst {
				if tc.parent {
					send(fmt.Sprintf(`{"type":"response.create","previous_response_id":%q,"input":{}}`, parent))
				} else {
					send(`{"type":"response.create","input":{}}`)
				}
				if ojson.GetBytesNoCopy(read(), "type").String() != "error" || executor.streamCalls != 0 {
					t.Fatal("invalid delta did not fail before upstream")
				}
			}
			send(followup)
			result := read()
			if tc.wrongParent {
				if ojson.GetBytesNoCopy(result, "type").String() != "error" || executor.streamCalls != 0 {
					t.Fatalf("unrelated parent inherited warmup: %s", result)
				}
				return
			}
			if tc.failFirst {
				if ojson.GetBytesNoCopy(result, "type").String() != "error" {
					t.Fatalf("expected first failure: %s", result)
				}
				// Terminal upstream errors close the connection. Codex reconnects
				// and establishes a new warm-up before retrying the full request.
				_ = conn.Close()
				var errReconnect error
				conn, _, errReconnect = websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", http.Header{"Session_id": []string{auth.ID}})
				if errReconnect != nil {
					t.Fatal(errReconnect)
				}
				newParent := sendResponsesWebsocketTestPrewarm(t, conn, warmup)
				send(strings.ReplaceAll(followup, parent, newParent))
				result = read()
			}
			if ojson.GetBytesNoCopy(result, "type").String() != wsEventTypeCompleted {
				t.Fatalf("followup failed: %s", result)
			}
			for _, forwarded := range executor.payloads {
				if ojson.GetBytesNoCopy(forwarded, "model").String() != "prewarm-prefix-model" || ojson.GetBytesNoCopy(forwarded, "instructions").String() != "legacy base" {
					t.Fatalf("request defaults lost: %s", forwarded)
				}
				input := ojson.GetBytesNoCopy(forwarded, "input").Array()
				want := ojson.Parse(tc.input).Array()
				if tc.wantPrefix {
					if len(input) != len(want)+2 || input[0].Get("id").String() != "warm-tools" || input[1].Get("id").String() != "warm-base" {
						t.Fatalf("acknowledged tools/base prefix lost or duplicated: %s", forwarded)
					}
					input = input[2:]
				} else if len(input) != len(want) {
					t.Fatalf("stale prefix inherited by replacement: %s", forwarded)
				}
				for i := range want {
					if want[i].Get("name").String() == "automation_update" {
						if input[i].Get("type").String() != "message" || input[i].Get("content.0.text").String() != "Tool output from automation_update:\ncurrent heartbeat" {
							t.Fatalf("heartbeat context lost: %s", input[i].Raw)
						}
						continue
					}
					if input[i].Raw != want[i].Raw {
						t.Fatalf("delta changed: got %s want %s", input[i].Raw, want[i].Raw)
					}
				}
				if ojson.GetBytesNoCopy(forwarded, "previous_response_id").Exists() || ojson.GetBytesNoCopy(forwarded, "generate").Exists() {
					t.Fatalf("synthetic state leaked upstream: %s", forwarded)
				}
				if ojson.GetBytesNoCopy(forwarded, "client_metadata.keep").String() != "unchanged" {
					t.Fatal("metadata changed")
				}
			}
			if tc.name == "compacted_delta" {
				send(`{"type":"response.create","model":"prewarm-prefix-model","previous_response_id":"resp-upstream","input":[{"type":"function_call_output","name":"automation_update","output":"next heartbeat"}]}`)
				if ojson.GetBytesNoCopy(read(), "type").String() != wsEventTypeCompleted {
					t.Fatal("real-response continuation failed")
				}
				last := executor.payloads[len(executor.payloads)-1]
				if len(ojson.GetBytesNoCopy(last, `input.#(type=="additional_tools")#`).Array()) != 1 || ojson.GetBytesNoCopy(last, "input").Array()[len(ojson.GetBytesNoCopy(last, "input").Array())-1].Get("content.0.text").String() != "Tool output from automation_update:\nnext heartbeat" {
					t.Fatalf("continuation lost or duplicated state: %s", last)
				}
			}
		})
	}
}

func TestResponsesWebsocketPrewarmHandledLocallyForSSEUpstream(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketCaptureExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: "auth-sse", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() {
		errClose := conn.Close()
		if errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	for _, frame := range []string{
		`{"type":"response.create","model":"test-model","generate":false,"instructions":"baseline","client_metadata":{"cpa_session_instructions":"start"}}`,
		`{"type":"response.create","model":"test-model","generate":false,"instructions":"baseline","client_metadata":{"cpa_session_instructions":"reuse"}}`,
		`{"type":"response.create","model":"test-model","generate":false,"input":"invalid"}`,
	} {
		if err := conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
			t.Fatal(err)
		}
		_, payload, err := readResponsesWebsocketTestMessage(t, conn)
		if err != nil {
			t.Fatal(err)
		}
		event := ojson.ParseBytes(payload)
		if event.Get("type").String() != "error" || event.Get("status").Int() != http.StatusBadRequest {
			t.Fatalf("local prewarm %s: expected 400, got %s", frame, payload)
		}
	}

	errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"test-model","generate":false}`))
	if errWrite != nil {
		t.Fatalf("write prewarm websocket message: %v", errWrite)
	}

	_, createdPayload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read prewarm created message: %v", errReadMessage)
	}
	if ojson.GetBytesNoCopy(createdPayload, "type").String() != "response.created" {
		t.Fatalf("created payload type = %s, want response.created", ojson.GetBytesNoCopy(createdPayload, "type").String())
	}
	prewarmResponseID := ojson.GetBytesNoCopy(createdPayload, "response.id").String()
	if prewarmResponseID == "" {
		t.Fatalf("prewarm response id is empty")
	}
	if got := ojson.GetBytesNoCopy(createdPayload, "response.model").String(); got != "test-model" {
		t.Fatalf("prewarm response.model = %q, want test-model", got)
	}
	if executor.streamCalls != 0 {
		t.Fatalf("stream calls after prewarm = %d, want 0", executor.streamCalls)
	}

	_, completedPayload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read prewarm completed message: %v", errReadMessage)
	}
	if ojson.GetBytesNoCopy(completedPayload, "type").String() != wsEventTypeCompleted {
		t.Fatalf("completed payload type = %s, want %s", ojson.GetBytesNoCopy(completedPayload, "type").String(), wsEventTypeCompleted)
	}
	if ojson.GetBytesNoCopy(completedPayload, "response.id").String() != prewarmResponseID {
		t.Fatalf("completed response id = %s, want %s", ojson.GetBytesNoCopy(completedPayload, "response.id").String(), prewarmResponseID)
	}
	if ojson.GetBytesNoCopy(completedPayload, "response.usage.total_tokens").Int() != 0 {
		t.Fatalf("prewarm total tokens = %d, want 0", ojson.GetBytesNoCopy(completedPayload, "response.usage.total_tokens").Int())
	}

	secondRequest := fmt.Sprintf(`{"type":"response.create","previous_response_id":%q,"input":[{"type":"message","id":"msg-1"}]}`, prewarmResponseID)
	errWrite = conn.WriteMessage(websocket.TextMessage, []byte(secondRequest))
	if errWrite != nil {
		t.Fatalf("write follow-up websocket message: %v", errWrite)
	}

	_, upstreamPayload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read upstream completed message: %v", errReadMessage)
	}
	if ojson.GetBytesNoCopy(upstreamPayload, "type").String() != wsEventTypeCompleted {
		t.Fatalf("upstream payload type = %s, want %s", ojson.GetBytesNoCopy(upstreamPayload, "type").String(), wsEventTypeCompleted)
	}
	if executor.streamCalls != 1 {
		t.Fatalf("stream calls after follow-up = %d, want 1", executor.streamCalls)
	}
	if len(executor.payloads) != 1 {
		t.Fatalf("captured upstream payloads = %d, want 1", len(executor.payloads))
	}
	forwarded := executor.payloads[0]
	if ojson.GetBytesNoCopy(forwarded, "previous_response_id").Exists() {
		t.Fatalf("previous_response_id leaked upstream: %s", forwarded)
	}
	if ojson.GetBytesNoCopy(forwarded, "generate").Exists() {
		t.Fatalf("generate leaked upstream: %s", forwarded)
	}
	if ojson.GetBytesNoCopy(forwarded, "model").String() != "test-model" {
		t.Fatalf("forwarded model = %s, want test-model", ojson.GetBytesNoCopy(forwarded, "model").String())
	}
	input := ojson.GetBytesNoCopy(forwarded, "input").Array()
	if len(input) != 1 || input[0].Get("id").String() != "msg-1" {
		t.Fatalf("unexpected forwarded input: %s", forwarded)
	}
}

func TestResponsesWebsocketMidConnectionPrewarmHandledLocallyForSSEUpstream(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketCaptureExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: "auth-sse", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	sessionKey := t.Name()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Session-Id": {sessionKey}})
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	// Frame 1: normal generation that completes upstream
	errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"test-model","input":[{"type":"message","id":"msg-initial"}]}`))
	if errWrite != nil {
		t.Fatalf("write frame 1 websocket message: %v", errWrite)
	}

	_, frame1Payload, errReadMessage := conn.ReadMessage()
	if errReadMessage != nil {
		t.Fatalf("read frame 1 response: %v", errReadMessage)
	}
	if ojson.GetBytesNoCopy(frame1Payload, "type").String() != wsEventTypeCompleted {
		t.Fatalf("frame 1 payload type = %s, want %s", ojson.GetBytesNoCopy(frame1Payload, "type").String(), wsEventTypeCompleted)
	}
	if executor.streamCalls != 1 {
		t.Fatalf("stream calls after frame 1 = %d, want 1", executor.streamCalls)
	}
	// Seed repair state from the old transcript before establishing the new root.
	cache := retainResponsesWebsocketToolCache("", sessionKey)
	defer cache.release()
	oldCall := []byte(`{"input":[{"type":"function_call","call_id":"old-call","name":"old_tool","arguments":"{}"}]}`)
	oldOutput := []byte(`{"input":[{"type":"function_call_output","call_id":"old-call","output":"old output"}]}`)
	for _, input := range [][]byte{oldCall, oldOutput} {
		_, turn := cache.prepareFallbackTurn(input, false)
		turn.commit()
	}

	// Frame 2: mid-connection prewarm (generate: false, self-contained, no previous_response_id)
	errWrite = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"test-model","generate":false,"input":[{"type":"message","id":"msg-prewarm"}]}`))
	if errWrite != nil {
		t.Fatalf("write frame 2 prewarm message: %v", errWrite)
	}

	_, createdPayload, errReadMessage := conn.ReadMessage()
	if errReadMessage != nil {
		t.Fatalf("read frame 2 created message: %v", errReadMessage)
	}
	if ojson.GetBytesNoCopy(createdPayload, "type").String() != "response.created" {
		t.Fatalf("frame 2 created payload type = %s, want response.created (got: %s)", ojson.GetBytesNoCopy(createdPayload, "type").String(), createdPayload)
	}
	prewarmResponseID := ojson.GetBytesNoCopy(createdPayload, "response.id").String()
	if prewarmResponseID == "" || !strings.HasPrefix(prewarmResponseID, "resp_prewarm_") {
		t.Fatalf("frame 2 prewarm response id unexpected: %q", prewarmResponseID)
	}
	if executor.streamCalls != 1 {
		t.Fatalf("stream calls after frame 2 prewarm = %d, want 1", executor.streamCalls)
	}

	_, completedPayload, errReadMessage := conn.ReadMessage()
	if errReadMessage != nil {
		t.Fatalf("read frame 2 completed message: %v", errReadMessage)
	}
	if ojson.GetBytesNoCopy(completedPayload, "type").String() != wsEventTypeCompleted {
		t.Fatalf("frame 2 completed payload type = %s, want %s", ojson.GetBytesNoCopy(completedPayload, "type").String(), wsEventTypeCompleted)
	}
	if ojson.GetBytesNoCopy(completedPayload, "response.id").String() != prewarmResponseID {
		t.Fatalf("frame 2 completed response id = %s, want %s", ojson.GetBytesNoCopy(completedPayload, "response.id").String(), prewarmResponseID)
	}
	if len(ojson.GetBytesNoCopy(completedPayload, "response.output").Array()) != 0 {
		t.Fatalf("frame 2 prewarm output should be empty, got: %s", ojson.GetBytesNoCopy(completedPayload, "response.output").Raw)
	}
	if ojson.GetBytesNoCopy(completedPayload, "response.usage.total_tokens").Int() != 0 {
		t.Fatalf("frame 2 prewarm total tokens = %d, want 0", ojson.GetBytesNoCopy(completedPayload, "response.usage.total_tokens").Int())
	}

	// Frame 3: follow-up referencing the mid-connection prewarm response id
	thirdRequest := fmt.Sprintf(`{"type":"response.create","previous_response_id":%q,"input":[{"type":"message","id":"msg-followup"}]}`, prewarmResponseID)
	errWrite = conn.WriteMessage(websocket.TextMessage, []byte(thirdRequest))
	if errWrite != nil {
		t.Fatalf("write frame 3 follow-up message: %v", errWrite)
	}

	_, frame3Payload, errReadMessage := conn.ReadMessage()
	if errReadMessage != nil {
		t.Fatalf("read frame 3 response: %v", errReadMessage)
	}
	if ojson.GetBytesNoCopy(frame3Payload, "type").String() != wsEventTypeCompleted {
		t.Fatalf("frame 3 payload type = %s, want %s", ojson.GetBytesNoCopy(frame3Payload, "type").String(), wsEventTypeCompleted)
	}
	if executor.streamCalls != 2 {
		t.Fatalf("stream calls after frame 3 = %d, want 2", executor.streamCalls)
	}
	// The follow-up is processed after the prewarm transaction commits.
	for _, input := range [][]byte{oldCall, oldOutput} {
		repaired, _ := cache.prepareFallbackTurn(input, false)
		assertJSONSemanticallyEqual(t, repaired, `{"input":[]}`)
	}
	if len(executor.payloads) != 2 {
		t.Fatalf("captured upstream payloads = %d, want 2", len(executor.payloads))
	}
	forwarded := executor.payloads[1]
	if ojson.GetBytesNoCopy(forwarded, "previous_response_id").Exists() {
		t.Fatalf("previous_response_id leaked upstream: %s", forwarded)
	}
	if ojson.GetBytesNoCopy(forwarded, "generate").Exists() {
		t.Fatalf("generate leaked upstream: %s", forwarded)
	}
	inputItems := ojson.GetBytesNoCopy(forwarded, "input").Array()
	hasPrewarm := false
	hasFollowup := false
	hasInitial := false
	hasOutput1 := false
	for _, item := range inputItems {
		switch item.Get("id").String() {
		case "msg-prewarm":
			hasPrewarm = true
		case "msg-followup":
			hasFollowup = true
		case "msg-initial":
			hasInitial = true
		case "out-1":
			hasOutput1 = true
		}
	}
	if !hasPrewarm || !hasFollowup {
		t.Fatalf("forwarded input missing prewarmed items: %s", forwarded)
	}
	if hasInitial || hasOutput1 {
		t.Fatalf("forwarded input leaked initial turn into self-contained prewarm: %s", forwarded)
	}
}

func TestResponsesWebsocketMidConnectionPrewarmEmptyInputFollowupForSSEUpstream(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketCaptureExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: "auth-sse", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	// Frame 1: normal minimal generation
	errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"test-model","input":[{"type":"message","id":"msg-initial"}]}`))
	if errWrite != nil {
		t.Fatalf("write frame 1 message: %v", errWrite)
	}
	_, _, errReadMessage := conn.ReadMessage()
	if errReadMessage != nil {
		t.Fatalf("read frame 1 response: %v", errReadMessage)
	}

	// Frame 2: mid-connection prewarm with self-contained input
	errWrite = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"test-model","generate":false,"input":[{"type":"message","id":"msg-prewarm"}]}`))
	if errWrite != nil {
		t.Fatalf("write frame 2 prewarm message: %v", errWrite)
	}
	_, createdPayload, errReadMessage := conn.ReadMessage()
	if errReadMessage != nil {
		t.Fatalf("read frame 2 created message: %v", errReadMessage)
	}
	prewarmID := ojson.GetBytesNoCopy(createdPayload, "response.id").String()
	_, completedPayload, errReadMessage := conn.ReadMessage()
	if errReadMessage != nil {
		t.Fatalf("read frame 2 completed message: %v", errReadMessage)
	}
	if len(ojson.GetBytesNoCopy(completedPayload, "response.output").Array()) != 0 {
		t.Fatalf("frame 2 prewarm output not empty: %s", completedPayload)
	}

	// Frame 3: continuation with previous_response_id and empty input (matching official probe)
	thirdRequest := fmt.Sprintf(`{"type":"response.create","previous_response_id":%q,"input":[]}`, prewarmID)
	errWrite = conn.WriteMessage(websocket.TextMessage, []byte(thirdRequest))
	if errWrite != nil {
		t.Fatalf("write frame 3 message: %v", errWrite)
	}
	_, _, errReadMessage = conn.ReadMessage()
	if errReadMessage != nil {
		t.Fatalf("read frame 3 response: %v", errReadMessage)
	}
	if executor.streamCalls != 2 {
		t.Fatalf("stream calls after frame 3 = %d, want 2", executor.streamCalls)
	}
	forwarded := executor.payloads[1]
	inputItems := ojson.GetBytesNoCopy(forwarded, "input").Array()
	if len(inputItems) != 1 || inputItems[0].Get("id").String() != "msg-prewarm" {
		t.Fatalf("unexpected forwarded input with empty continuation: %s", forwarded)
	}
}

func TestResponsesWebsocketMidConnectionIncrementalPrewarmHandledLocallyForSSEUpstream(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketCaptureExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: "auth-sse", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Session-Id": {t.Name()}})
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	incrementalPrewarm := func(parentID string) string {
		t.Helper()
		request := fmt.Sprintf(`{"type":"response.create","model":"test-model","previous_response_id":%q,"generate":false,"input":[{"type":"message","id":"msg-prewarm-incremental"}]}`, parentID)
		return sendResponsesWebsocketTestPrewarm(t, conn, request)
	}

	first := sendResponsesWebsocketTestRequest(t, conn, `{"type":"response.create","model":"test-model","input":[
		{"type":"message","id":"msg-initial","role":"user","content":"first task"},
		{"type":"function_call","call_id":"prior-call","name":"prior_tool","arguments":"{}"},
		{"type":"function_call_output","call_id":"prior-call","output":"first result"}]}`)
	warmID := incrementalPrewarm(ojson.GetBytesNoCopy(first, "response.id").String())
	if executor.streamCalls != 1 {
		t.Fatalf("upstream calls after local prewarm = %d, want 1", executor.streamCalls)
	}

	continued := sendResponsesWebsocketTestRequest(t, conn, fmt.Sprintf(`{"type":"response.create","previous_response_id":%q,"input":[{"type":"message","id":"msg-followup"}]}`, warmID))
	if len(executor.payloads) != 2 {
		t.Fatalf("upstream calls after continuation = %d, want 2", len(executor.payloads))
	}
	continuedInput := ojson.GetBytesNoCopy(executor.payloads[1], "input")
	for _, id := range []string{"msg-initial", "msg-prewarm-incremental", "msg-followup"} {
		if !continuedInput.Get(fmt.Sprintf(`#(id=="%s")`, id)).Exists() {
			t.Fatalf("continuation is missing %q: %s", id, continuedInput.Raw)
		}
	}

	// Omit the synthetic parent to start a separate transcript on the same socket.
	incrementalPrewarm(ojson.GetBytesNoCopy(continued, "response.id").String())
	root := sendResponsesWebsocketTestRequest(t, conn, `{"type":"response.create","input":[{"type":"message","id":"new-root","role":"user","content":"second task"}]}`)
	sendResponsesWebsocketTestRequest(t, conn, fmt.Sprintf(`{"type":"response.create","previous_response_id":%q,"input":[{"type":"function_call_output","call_id":"prior-call","output":"late result"},{"type":"message","id":"new-followup","role":"user","content":"continue"}]}`, ojson.GetBytesNoCopy(root, "response.id").String()))
	if len(executor.payloads) != 4 {
		t.Fatalf("upstream calls after the new transcript = %d, want 4", len(executor.payloads))
	}
	input := ojson.GetBytesNoCopy(executor.payloads[3], "input")
	if !input.Get(`#(id=="new-root")`).Exists() || !input.Get(`#(id=="new-followup")`).Exists() {
		t.Fatalf("missing current transcript: %s", input.Raw)
	}
	if input.Get(`#(call_id=="prior-call")`).Exists() {
		t.Fatalf("new transcript restored a tool call from the previous transcript: %s", input.Raw)
	}
}

func TestResponsesWebsocketMergesTranscriptForNonPassthroughUpstream(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketCaptureExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-ws",
		Provider:   executor.Identifier(),
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	requests := []string{
		`{"type":"response.create","model":"test-model","input":[{"type":"message","id":"msg-1"}]}`,
		`{"type":"response.create","input":[{"type":"message","id":"msg-2"}]}`,
	}
	for i := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(requests[i])); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", i+1, errWrite)
		}
		_, payload, errReadMessage := conn.ReadMessage()
		if errReadMessage != nil {
			t.Fatalf("read websocket message %d: %v", i+1, errReadMessage)
		}
		if got := ojson.GetBytesNoCopy(payload, "type").String(); got != wsEventTypeCompleted {
			t.Fatalf("message %d payload type = %s, want %s", i+1, got, wsEventTypeCompleted)
		}
	}

	if len(executor.payloads) != 2 {
		t.Fatalf("upstream payload count = %d, want 2", len(executor.payloads))
	}
	secondPayload := executor.payloads[1]
	if ojson.GetBytesNoCopy(secondPayload, "previous_response_id").Exists() {
		t.Fatalf("previous_response_id must not be sent on non-passthrough upstream: %s", secondPayload)
	}
	input := ojson.GetBytesNoCopy(secondPayload, "input").Array()
	if len(input) != 3 {
		t.Fatalf("second upstream input len = %d, want 3: %s", len(input), secondPayload)
	}
	if input[0].Get("id").String() != "msg-1" || input[1].Get("id").String() != "out-1" || input[2].Get("id").String() != "msg-2" {
		t.Fatalf("unexpected merged upstream input: %s", secondPayload)
	}
}

func TestResponsesWebsocketUsesObservedCompactionResponseForReplay(t *testing.T) {
	gin.SetMode(gin.TestMode)

	for _, tc := range []struct {
		name       string
		thirdModel string
		wantIDs    []string
	}{
		{name: "same model", wantIDs: []string{"cmp-1", "new-user"}},
		{name: "changed model", thirdModel: `,"model":"other-model"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := &websocketCaptureExecutor{responses: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"message","role":"assistant","id":"old-assistant"}]}}`),
				[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"compaction","id":"cmp-1","encrypted_content":"opaque"}]}}`),
				[]byte(`{"type":"response.completed","response":{"id":"resp-3","output":[{"type":"message","role":"assistant","id":"new-assistant"}]}}`),
			}}
			manager := coreauth.NewManager(nil, nil, nil)
			manager.RegisterExecutor(executor)
			auth := &coreauth.Auth{ID: "auth-sse-" + strings.ReplaceAll(tc.name, " ", "-"), Provider: executor.Identifier(), Status: coreauth.StatusActive}
			if _, err := manager.Register(context.Background(), auth); err != nil {
				t.Fatalf("Register auth: %v", err)
			}
			registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}, {ID: "other-model"}})
			t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })

			h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
			router := gin.New()
			router.GET("/v1/responses/ws", h.ResponsesWebsocket)
			server := httptest.NewServer(router)
			defer server.Close()

			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
			if err != nil {
				t.Fatalf("dial websocket: %v", err)
			}
			defer conn.Close()

			requests := []string{
				`{"type":"response.create","model":"test-model","input":[{"type":"message","role":"user","id":"old-user"}]}`,
				`{"type":"response.create","input":[{"type":"compaction_trigger"}]}`,
				`{"type":"response.create"` + tc.thirdModel + `,"input":[{"type":"compaction","id":"cmp-1","encrypted_content":"opaque"},{"type":"message","role":"user","id":"new-user"}]}`,
			}
			for index, request := range requests {
				if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
					t.Fatalf("write websocket message %d: %v", index+1, errWrite)
				}
				_, response, errRead := conn.ReadMessage()
				if errRead != nil {
					t.Fatalf("read websocket message %d: %v", index+1, errRead)
				}
				if index == 2 && tc.thirdModel != "" {
					if ojson.GetBytes(response, "type").String() != "error" || ojson.GetBytes(response, "status").Int() != http.StatusBadRequest {
						t.Fatalf("compact replay rejection = %s, want 400 error", response)
					}
					if len(executor.payloads) != 2 {
						t.Fatalf("upstream payloads = %d, want 2", len(executor.payloads))
					}
					return
				}
				if ojson.GetBytes(response, "type").String() != "response.completed" {
					t.Fatalf("response %d = %s, want response.completed", index+1, response)
				}
			}

			input := ojson.GetBytesNoCopy(executor.payloads[2], "input").Array()
			if len(input) != len(tc.wantIDs) {
				t.Fatalf("unexpected post-compaction input: %s", executor.payloads[2])
			}
			for index, wantID := range tc.wantIDs {
				if gotID := input[index].Get("id").String(); gotID != wantID {
					t.Fatalf("input[%d] id = %q, want %q: %s", index, gotID, wantID, executor.payloads[2])
				}
			}
			if tc.name == "same model" {
				if gotType := input[0].Get("type").String(); gotType != "compaction" {
					t.Fatalf("input[0] type = %q, want compaction", gotType)
				}
				if gotEnc := input[0].Get("encrypted_content").String(); gotEnc != "opaque" {
					t.Fatalf("input[0] encrypted_content = %q, want opaque", gotEnc)
				}
				if gotType := input[1].Get("type").String(); gotType != "message" {
					t.Fatalf("input[1] type = %q, want message", gotType)
				}
				if gotRole := input[1].Get("role").String(); gotRole != "user" {
					t.Fatalf("input[1] role = %q, want user", gotRole)
				}
			}
		})
	}
}

func TestResponsesWebsocketRetainsObservedCompactionAcrossSubsequentTurns(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketCaptureExecutor{responses: [][]byte{
		[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"message","role":"assistant","id":"old-assistant"}]}}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"compaction","id":"cmp-1","encrypted_content":"opaque"}]}}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp-3","output":[{"type":"message","role":"assistant","id":"assistant-turn-3"}]}}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp-4","output":[{"type":"message","role":"assistant","id":"assistant-turn-4"}]}}`),
	}}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: "auth-multi-compact", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	for _, request := range []string{
		`{"type":"response.create","model":"test-model","input":[{"type":"message","role":"user","id":"old-user"}]}`,
		`{"type":"response.create","input":[{"type":"compaction_trigger"}]}`,
		`{"type":"response.create","input":[{"type":"compaction","id":"cmp-1","encrypted_content":"opaque"},{"type":"message","role":"user","id":"turn-3-user"}]}`,
	} {
		sendResponsesWebsocketTestRequest(t, conn, request)
	}

	// The client warms the next turn with its checkpoint and sends only the user delta afterward.
	warmup := `{"type":"response.create","generate":false,"input":[{"type":"compaction","id":"cmp-1","encrypted_content":"opaque"}]}`
	parent := sendResponsesWebsocketTestPrewarm(t, conn, warmup)
	sendResponsesWebsocketTestRequest(t, conn, fmt.Sprintf(`{"type":"response.create","previous_response_id":%q,"input":[{"type":"message","role":"user","id":"turn-4-user"}]}`, parent))

	inputTurn4 := ojson.GetBytesNoCopy(executor.payloads[3], "input").Array()
	wantIDsTurn4 := []string{"cmp-1", "turn-4-user"}
	if len(inputTurn4) != len(wantIDsTurn4) {
		t.Fatalf("turn 4 post-compaction input len = %d, want %d: %s", len(inputTurn4), len(wantIDsTurn4), executor.payloads[3])
	}
	for index, wantID := range wantIDsTurn4 {
		if gotID := inputTurn4[index].Get("id").String(); gotID != wantID {
			t.Fatalf("turn 4 input[%d] id = %q, want %q: %s", index, gotID, wantID, executor.payloads[3])
		}
	}
	if gotType := inputTurn4[0].Get("type").String(); gotType != "compaction" {
		t.Fatalf("turn 4 input[0] type = %q, want compaction", gotType)
	}
	if gotEnc := inputTurn4[0].Get("encrypted_content").String(); gotEnc != "opaque" {
		t.Fatalf("turn 4 input[0] encrypted_content = %q, want opaque", gotEnc)
	}
	if gotType := inputTurn4[1].Get("type").String(); gotType != "message" {
		t.Fatalf("turn 4 input[1] type = %q, want message", gotType)
	}
	if gotRole := inputTurn4[1].Get("role").String(); gotRole != "user" {
		t.Fatalf("turn 4 input[1] role = %q, want user", gotRole)
	}
}

type websocketPluginRouteExecutorHost struct {
	mu          sync.Mutex
	streamCalls int
	payloads    [][]byte
	responses   [][]byte
}

func (h *websocketPluginRouteExecutorHost) HasModelRouters() bool { return true }

func (h *websocketPluginRouteExecutorHost) RouteModel(_ context.Context, req pluginapi.ModelRouteRequest) (pluginapi.ModelRouteResponse, bool) {
	if pluginID := strings.TrimSpace(ojson.GetBytesNoCopy(req.Body, "route_plugin_id").String()); pluginID != "" {
		return pluginapi.ModelRouteResponse{
			Handled:    true,
			TargetKind: pluginapi.ModelRouteTargetExecutor,
			Target:     pluginID,
		}, true
	}
	if !ojson.GetBytesNoCopy(req.Body, "route_to_plugin").Bool() {
		return pluginapi.ModelRouteResponse{}, false
	}
	return pluginapi.ModelRouteResponse{
		Handled:    true,
		TargetKind: pluginapi.ModelRouteTargetExecutor,
		Target:     "test-plugin-executor",
	}, true
}

func (h *websocketPluginRouteExecutorHost) ExecutePluginExecutor(context.Context, string, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (h *websocketPluginRouteExecutorHost) CountPluginExecutor(context.Context, string, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (h *websocketPluginRouteExecutorHost) ExecutePluginExecutorStream(_ context.Context, pluginID string, req coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.streamCalls++
	h.payloads = append(h.payloads, bytes.Clone(req.Payload))
	payload := []byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-plugin\",\"output\":[{\"type\":\"message\",\"id\":\"out-plugin\"}]}}\n\n")
	if len(h.responses) >= h.streamCalls {
		payload = []byte("data: " + string(h.responses[h.streamCalls-1]) + "\n\n")
	}
	chunks := make(chan coreexecutor.StreamChunk, 1)
	chunks <- coreexecutor.StreamChunk{Payload: payload}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func TestResponsesWebsocketUsesObservedCompactionResponseForPluginRouteOverride(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const model = "plugin-test-model"
	pluginHost := &websocketPluginRouteExecutorHost{
		responses: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"message","role":"assistant","id":"old-plugin-assistant"}]}}`),
			[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"compaction","id":"cmp-plugin-1","encrypted_content":"opaque"}]}}`),
			[]byte(`{"type":"response.completed","response":{"id":"resp-3","output":[{"type":"message","role":"assistant","id":"new-plugin-assistant"}]}}`),
		},
	}

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil)
	base.SetModelRouterHost(pluginHost)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	requests := []string{
		`{"type":"response.create","model":"` + model + `","route_to_plugin":true,"input":[{"type":"message","role":"user","id":"old-user"}]}`,
		`{"type":"response.create","route_to_plugin":true,"input":[{"type":"compaction_trigger"}]}`,
		`{"type":"response.create","route_to_plugin":true,"input":[{"type":"compaction","id":"cmp-plugin-1","encrypted_content":"opaque"},{"type":"message","role":"user","id":"new-user"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", index+1, errWrite)
		}
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read websocket message %d: %v", index+1, errRead)
		}
	}

	pluginHost.mu.Lock()
	defer pluginHost.mu.Unlock()
	if len(pluginHost.payloads) < 3 {
		t.Fatalf("expected at least 3 payloads on plugin host, got %d", len(pluginHost.payloads))
	}
	thirdPayload := pluginHost.payloads[2]
	input := ojson.GetBytesNoCopy(thirdPayload, "input").Array()
	wantIDs := []string{"cmp-plugin-1", "new-user"}
	if len(input) != len(wantIDs) {
		t.Fatalf("plugin-routed post-compaction input len = %d, want %d: %s", len(input), len(wantIDs), thirdPayload)
	}
	for index, wantID := range wantIDs {
		if gotID := input[index].Get("id").String(); gotID != wantID {
			t.Fatalf("plugin-routed input[%d] id = %q, want %q: %s", index, gotID, wantID, thirdPayload)
		}
	}
	if gotType := input[0].Get("type").String(); gotType != "compaction" {
		t.Fatalf("plugin-routed input[0] type = %q, want compaction", gotType)
	}
	if gotEnc := input[0].Get("encrypted_content").String(); gotEnc != "opaque" {
		t.Fatalf("plugin-routed input[0] encrypted_content = %q, want opaque", gotEnc)
	}
	if gotType := input[1].Get("type").String(); gotType != "message" {
		t.Fatalf("plugin-routed input[1] type = %q, want message", gotType)
	}
	if gotRole := input[1].Get("role").String(); gotRole != "user" {
		t.Fatalf("plugin-routed input[1] role = %q, want user", gotRole)
	}
}

func TestResponsesWebsocketPluginSwitchDoesNotInheritObservedCompaction(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const model = "plugin-switch-model"
	pluginHost := &websocketPluginRouteExecutorHost{
		responses: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"compaction","id":"cmp-a","encrypted_content":"opaque"}]}}`),
			[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"message","role":"assistant","id":"resp-b"}]}}`),
		},
	}

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil)
	base.SetModelRouterHost(pluginHost)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	// Request 1 targets plugin-a and receives a compaction
	// Request 2 targets plugin-b; because route target changed, observed capability on plugin-a must not leak
	requests := []string{
		`{"type":"response.create","model":"` + model + `","route_plugin_id":"plugin-a","input":[{"type":"message","role":"user","id":"old-user"}]}`,
		`{"type":"response.create","route_plugin_id":"plugin-b","input":[{"type":"compaction","id":"cmp-a","encrypted_content":"opaque"},{"type":"message","role":"user","id":"new-user"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", index+1, errWrite)
		}
		_, response, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read websocket message %d: %v", index+1, errRead)
		}
		if index == len(requests)-1 {
			if ojson.GetBytes(response, "type").String() != "error" || ojson.GetBytes(response, "status").Int() != http.StatusBadRequest {
				t.Fatalf("compact replay rejection = %s, want 400 error", response)
			}
		} else if ojson.GetBytes(response, "type").String() != "response.completed" {
			t.Fatalf("response %d = %s, want response.completed", index+1, response)
		}
	}

	pluginHost.mu.Lock()
	defer pluginHost.mu.Unlock()
	if len(pluginHost.payloads) != 1 {
		t.Fatalf("plugin payloads = %d, want 1", len(pluginHost.payloads))
	}
}

type websocketCustomProviderRouteHost struct {
	targetProvider string
	targetModel    string
}

func (h *websocketCustomProviderRouteHost) HasModelRouters() bool { return true }

func (h *websocketCustomProviderRouteHost) RouteModel(_ context.Context, req pluginapi.ModelRouteRequest) (pluginapi.ModelRouteResponse, bool) {
	if !ojson.GetBytesNoCopy(req.Body, "route_to_custom").Bool() {
		return pluginapi.ModelRouteResponse{}, false
	}
	return pluginapi.ModelRouteResponse{
		Handled:     true,
		TargetKind:  pluginapi.ModelRouteTargetProvider,
		Target:      h.targetProvider,
		TargetModel: h.targetModel,
	}, true
}

func TestResponsesWebsocketProviderRoutePinsCompactionAuth(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const model = "source-route-model"
	executor := &websocketProviderCaptureExecutor{
		provider: "openai",
		websocketCaptureExecutor: websocketCaptureExecutor{
			responses: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"compaction","id":"cmp-prov-1","encrypted_content":"opaque"}]}}`),
				[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"message","role":"assistant","id":"resp-2-out"}]}}`),
			},
		},
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	dummyAuth := &coreauth.Auth{ID: "auth-dummy-source", Provider: "codex", Status: coreauth.StatusActive}
	auth1 := &coreauth.Auth{ID: "auth-prov-1", Provider: "openai", Status: coreauth.StatusActive}
	auth2 := &coreauth.Auth{ID: "auth-prov-2", Provider: "openai", Status: coreauth.StatusActive}
	for _, auth := range []*coreauth.Auth{dummyAuth, auth1, auth2} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(dummyAuth.ID, dummyAuth.Provider, []*registry.ModelInfo{{ID: model}})
	// auth1 and auth2 ONLY support target-model (not source model), proving resolution targets target-model
	registry.GetGlobalRegistry().RegisterClient(auth1.ID, auth1.Provider, []*registry.ModelInfo{{ID: "target-model"}})
	registry.GetGlobalRegistry().RegisterClient(auth2.ID, auth2.Provider, []*registry.ModelInfo{{ID: "target-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(dummyAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(auth1.ID)
		registry.GetGlobalRegistry().UnregisterClient(auth2.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketCustomProviderRouteHost{
		targetProvider: "openai",
		targetModel:    "target-model",
	})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	requests := []string{
		`{"type":"response.create","model":"` + model + `","route_to_custom":true,"input":[{"type":"message","role":"user","id":"old-user"}]}`,
		`{"type":"response.create","route_to_custom":true,"input":[{"type":"compaction","id":"cmp-prov-1","encrypted_content":"opaque"},{"type":"message","role":"user","id":"new-user"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", index+1, errWrite)
		}
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read websocket message %d: %v", index+1, errRead)
		}
	}

	if len(executor.payloads) < 2 {
		t.Fatalf("expected 2 payloads, got %d", len(executor.payloads))
	}
	secondPayload := executor.payloads[1]
	input := ojson.GetBytesNoCopy(secondPayload, "input").Array()
	wantIDs := []string{"cmp-prov-1", "new-user"}
	if len(input) != len(wantIDs) {
		t.Fatalf("provider routed replay input len = %d, want %d: %s", len(input), len(wantIDs), secondPayload)
	}
	for index, wantID := range wantIDs {
		if gotID := input[index].Get("id").String(); gotID != wantID {
			t.Fatalf("provider routed input[%d] id = %q, want %q: %s", index, gotID, wantID, secondPayload)
		}
	}
	if gotType := input[0].Get("type").String(); gotType != "compaction" {
		t.Fatalf("provider routed input[0] type = %q, want compaction", gotType)
	}
	if gotEnc := input[0].Get("encrypted_content").String(); gotEnc != "opaque" {
		t.Fatalf("provider routed input[0] encrypted_content = %q, want opaque", gotEnc)
	}
	if len(executor.authIDs) < 2 {
		t.Fatalf("expected at least 2 recorded auth IDs on provider executor, got %d", len(executor.authIDs))
	}
	if executor.authIDs[1] != "auth-prov-1" {
		t.Fatalf("provider routed second turn auth = %q, want auth-prov-1 (pinned compaction auth)", executor.authIDs[1])
	}
}

func TestResponsesWebsocketSuccessiveCompactionsInSameSession(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketCaptureExecutor{responses: [][]byte{
		[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"message","role":"assistant","id":"old-assistant-1"}]}}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"compaction","id":"cmp-1","encrypted_content":"opaque-1"}]}}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp-3","output":[{"type":"message","role":"assistant","id":"mid-assistant"}]}}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp-4","output":[{"type":"compaction","id":"cmp-2","encrypted_content":"opaque-2"}]}}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp-5","output":[{"type":"message","role":"assistant","id":"final-assistant"}]}}`),
	}}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: "auth-successive-compact", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	// 1. Initial turn
	// 2. First compaction trigger -> returns cmp-1
	// 3. First replay -> returns mid-assistant
	// 4. Second compaction trigger -> returns cmp-2
	// 5. Second replay with cmp-2
	requests := []string{
		`{"type":"response.create","model":"test-model","input":[{"type":"message","role":"user","id":"turn-1-user"}]}`,
		`{"type":"response.create","input":[{"type":"compaction_trigger"}]}`,
		`{"type":"response.create","input":[{"type":"compaction","id":"cmp-1","encrypted_content":"opaque-1"},{"type":"message","role":"user","id":"turn-3-user"}]}`,
		`{"type":"response.create","input":[{"type":"compaction_trigger"}]}`,
		`{"type":"response.create","input":[{"type":"compaction","id":"cmp-2","encrypted_content":"opaque-2"},{"type":"message","role":"user","id":"turn-5-user"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", index+1, errWrite)
		}
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read websocket message %d: %v", index+1, errRead)
		}
	}

	if len(executor.payloads) < 5 {
		t.Fatalf("expected 5 payloads, got %d", len(executor.payloads))
	}
	fifthPayload := executor.payloads[4]
	inputFifth := ojson.GetBytesNoCopy(fifthPayload, "input").Array()
	wantIDsFifth := []string{"cmp-2", "turn-5-user"}
	if len(inputFifth) != len(wantIDsFifth) {
		t.Fatalf("second replay input len = %d, want %d: %s", len(inputFifth), len(wantIDsFifth), fifthPayload)
	}
	for index, wantID := range wantIDsFifth {
		if gotID := inputFifth[index].Get("id").String(); gotID != wantID {
			t.Fatalf("second replay input[%d] id = %q, want %q: %s", index, gotID, wantID, fifthPayload)
		}
	}
	if gotType := inputFifth[0].Get("type").String(); gotType != "compaction" {
		t.Fatalf("second replay input[0] type = %q, want compaction", gotType)
	}
	if gotEnc := inputFifth[0].Get("encrypted_content").String(); gotEnc != "opaque-2" {
		t.Fatalf("second replay input[0] encrypted_content = %q, want opaque-2", gotEnc)
	}
}

type homeHTTPResponsesWebsocketDispatcher struct {
	calls atomic.Int32
}

func (*homeHTTPResponsesWebsocketDispatcher) HeartbeatOK() bool { return true }

func (d *homeHTTPResponsesWebsocketDispatcher) RPopAuth(context.Context, string, string, http.Header, int) ([]byte, error) {
	d.calls.Add(1)
	return json.Marshal(coreauth.Auth{
		ID:       "home-runtime-auth",
		Provider: "openai",
		Status:   coreauth.StatusActive,
		Attributes: map[string]string{
			"websockets": "true",
		},
	})
}

func (*homeHTTPResponsesWebsocketDispatcher) AbortAmbiguousDispatch() {}

func TestResponsesWebsocketUsesObservedCompactionResponseForHomeRuntimeAuth(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const model = "gpt-5.4"
	dispatcher := &homeHTTPResponsesWebsocketDispatcher{}
	executor := &homeResponsesWebsocketExecutor{
		provider: "openai",
		responses: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"message","role":"assistant","id":"old-home-assistant"}]}}`),
			[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"compaction","id":"cmp-home-1","encrypted_content":"opaque"}]}}`),
			[]byte(`{"type":"response.completed","response":{"id":"resp-3","output":[{"type":"message","role":"assistant","id":"new-home-assistant"}]}}`),
		},
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(&internalconfig.Config{Home: internalconfig.HomeConfig{Enabled: true}})
	manager.PublishHomeDispatch(dispatcher, executionregistry.New(), 1)
	manager.RegisterExecutor(executor)
	// Home runtime credentials are not registered in the local client registry.
	// The test verifies that observed compaction replay succeeds based solely on Home execution session auth.

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	requests := []string{
		`{"type":"response.create","model":"` + model + `","input":[{"type":"message","role":"user","id":"old-home-user"}]}`,
		`{"type":"response.create","input":[{"type":"compaction_trigger"}]}`,
		`{"type":"response.create","input":[{"type":"compaction","id":"cmp-home-1","encrypted_content":"opaque"},{"type":"message","role":"user","id":"new-home-user"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", index+1, errWrite)
		}
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read websocket message %d: %v", index+1, errRead)
		}
	}

	executor.mu.Lock()
	defer executor.mu.Unlock()
	if len(executor.payloads) < 3 {
		t.Fatalf("expected at least 3 payloads on home executor, got %d", len(executor.payloads))
	}
	thirdPayload := executor.payloads[2]
	input := ojson.GetBytesNoCopy(thirdPayload, "input").Array()
	wantIDs := []string{"cmp-home-1", "new-home-user"}
	if len(input) != len(wantIDs) {
		t.Fatalf("home runtime post-compaction input len = %d, want %d: %s", len(input), len(wantIDs), thirdPayload)
	}
	for index, wantID := range wantIDs {
		if gotID := input[index].Get("id").String(); gotID != wantID {
			t.Fatalf("home runtime input[%d] id = %q, want %q: %s", index, gotID, wantID, thirdPayload)
		}
	}
	if gotType := input[0].Get("type").String(); gotType != "compaction" {
		t.Fatalf("home runtime input[0] type = %q, want compaction", gotType)
	}
	if gotEnc := input[0].Get("encrypted_content").String(); gotEnc != "opaque" {
		t.Fatalf("home runtime input[0] encrypted_content = %q, want opaque", gotEnc)
	}
	if gotType := input[1].Get("type").String(); gotType != "message" {
		t.Fatalf("home runtime input[1] type = %q, want message", gotType)
	}
	if gotRole := input[1].Get("role").String(); gotRole != "user" {
		t.Fatalf("home runtime input[1] role = %q, want user", gotRole)
	}
}

func TestResponsesWebsocketProviderRouteSwitchDoesNotInheritCompaction(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const model = "switch-provider-source-model"
	executorA := &websocketProviderCaptureExecutor{
		provider: "prov-a",
		websocketCaptureExecutor: websocketCaptureExecutor{
			responses: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"compaction","id":"cmp-a-1","encrypted_content":"opaque"}]}}`),
			},
		},
	}
	executorB := &websocketProviderCaptureExecutor{
		provider: "prov-b",
		websocketCaptureExecutor: websocketCaptureExecutor{
			responses: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"message","role":"assistant","id":"resp-b-out"}]}}`),
			},
		},
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executorA)
	manager.RegisterExecutor(executorB)
	authA := &coreauth.Auth{ID: "auth-a", Provider: "prov-a", Status: coreauth.StatusActive}
	authB := &coreauth.Auth{ID: "auth-b", Provider: "prov-b", Status: coreauth.StatusActive}
	for _, auth := range []*coreauth.Auth{authA, authB} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(authA.ID, authA.Provider, []*registry.ModelInfo{{ID: "target-model-a"}, {ID: model}})
	registry.GetGlobalRegistry().RegisterClient(authB.ID, authB.Provider, []*registry.ModelInfo{{ID: "target-model-b"}, {ID: model}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(authA.ID)
		registry.GetGlobalRegistry().UnregisterClient(authB.ID)
	})

	routerHost := &websocketDynamicProviderRouteHost{}
	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(routerHost)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	// 1. Route to provider prov-a; outputs compaction cmp-a-1
	// 2. Route to provider prov-b with compaction replay payload; target switched, so capability must NOT leak!
	requests := []string{
		`{"type":"response.create","model":"` + model + `","route_provider":"prov-a","route_target_model":"target-model-a","input":[{"type":"message","role":"user","id":"old-user"}]}`,
		`{"type":"response.create","route_provider":"prov-b","route_target_model":"target-model-b","input":[{"type":"compaction","id":"cmp-a-1","encrypted_content":"opaque"},{"type":"message","role":"user","id":"new-user"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", index+1, errWrite)
		}
		_, response, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read websocket message %d: %v", index+1, errRead)
		}
		if index == len(requests)-1 {
			if ojson.GetBytes(response, "type").String() != "error" || ojson.GetBytes(response, "status").Int() != http.StatusBadRequest {
				t.Fatalf("compact replay rejection = %s, want 400 error", response)
			}
		} else if ojson.GetBytes(response, "type").String() != "response.completed" {
			t.Fatalf("response %d = %s, want response.completed", index+1, response)
		}
	}

	if len(executorB.payloads) != 0 {
		t.Fatalf("switched provider payloads = %d, want 0", len(executorB.payloads))
	}
}
func TestResponsesWebsocketProviderRouteSwitchBackDoesNotInheritStaleCompaction(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const model = "switchback-provider-source-model"
	executorA := &websocketProviderCaptureExecutor{
		provider: "prov-a",
		websocketCaptureExecutor: websocketCaptureExecutor{
			responses: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"compaction","id":"cmp-a-1","encrypted_content":"opaque"}]}}`),
				[]byte(`{"type":"response.completed","response":{"id":"resp-3","output":[{"type":"message","role":"assistant","id":"resp-a-3"}]}}`),
			},
		},
	}
	executorB := &websocketProviderCaptureExecutor{
		provider: "prov-b",
		websocketCaptureExecutor: websocketCaptureExecutor{
			responses: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"message","role":"assistant","id":"resp-b-out"}]}}`),
			},
		},
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executorA)
	manager.RegisterExecutor(executorB)
	authA := &coreauth.Auth{ID: "auth-a-switchback", Provider: "prov-a", Status: coreauth.StatusActive}
	authB := &coreauth.Auth{ID: "auth-b-switchback", Provider: "prov-b", Status: coreauth.StatusActive}
	for _, auth := range []*coreauth.Auth{authA, authB} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(authA.ID, authA.Provider, []*registry.ModelInfo{{ID: "target-model-a"}, {ID: model}})
	registry.GetGlobalRegistry().RegisterClient(authB.ID, authB.Provider, []*registry.ModelInfo{{ID: "target-model-b"}, {ID: model}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(authA.ID)
		registry.GetGlobalRegistry().UnregisterClient(authB.ID)
	})

	routerHost := &websocketDynamicProviderRouteHost{}
	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(routerHost)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	// 1. prov-a produces compaction cmp-a-1
	// 2. prov-b executes normal response resp-b-out (invalidating prov-a's compaction)
	// 3. Switch back to prov-a with compact replay; the capability was cleared on turn 2, so compact replay is rejected.
	requests := []string{
		`{"type":"response.create","model":"` + model + `","route_provider":"prov-a","route_target_model":"target-model-a","input":[{"type":"message","role":"user","id":"turn-1-user"}]}`,
		`{"type":"response.create","route_provider":"prov-b","route_target_model":"target-model-b","input":[{"type":"message","role":"user","id":"turn-2-user"}]}`,
		`{"type":"response.create","route_provider":"prov-a","route_target_model":"target-model-a","input":[{"type":"compaction","id":"cmp-a-1","encrypted_content":"opaque"},{"type":"message","role":"user","id":"turn-3-user"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", index+1, errWrite)
		}
		_, response, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read websocket message %d: %v", index+1, errRead)
		}
		if index == len(requests)-1 {
			if ojson.GetBytes(response, "type").String() != "error" || ojson.GetBytes(response, "status").Int() != http.StatusBadRequest {
				t.Fatalf("compact replay rejection = %s, want 400 error", response)
			}
		} else if ojson.GetBytes(response, "type").String() != "response.completed" {
			t.Fatalf("response %d = %s, want response.completed", index+1, response)
		}
	}

	if len(executorA.payloads) != 1 || len(executorB.payloads) != 1 {
		t.Fatalf("provider payloads = %d/%d, want 1/1", len(executorA.payloads), len(executorB.payloads))
	}
}
func TestResponsesWebsocketProviderRouteIgnoresResidualPinnedAuth(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const model = "residual-pin-source-model"
	unroutedExecutor := &websocketProviderCaptureExecutor{
		provider: "xai",
		websocketCaptureExecutor: websocketCaptureExecutor{
			responses: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-unrouted","output":[{"type":"message","role":"assistant","id":"out-unrouted"}]}}`),
			},
		},
	}
	routedExecutor := &websocketProviderCaptureExecutor{
		provider: "openai",
		websocketCaptureExecutor: websocketCaptureExecutor{
			responses: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"compaction","id":"cmp-override-1","encrypted_content":"opaque"}]}}`),
				[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"message","role":"assistant","id":"out-2"}]}}`),
			},
		},
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(unroutedExecutor)
	manager.RegisterExecutor(routedExecutor)
	unroutedAuth := &coreauth.Auth{ID: "auth-unrouted-pin", Provider: "xai", Status: coreauth.StatusActive, Attributes: map[string]string{"websockets": "true"}}
	routedAuth := &coreauth.Auth{ID: "auth-routed-override", Provider: "openai", Status: coreauth.StatusActive}
	for _, auth := range []*coreauth.Auth{unroutedAuth, routedAuth} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("Register auth %s: %v", auth.ID, err)
		}
	}
	registry.GetGlobalRegistry().RegisterClient(unroutedAuth.ID, unroutedAuth.Provider, []*registry.ModelInfo{{ID: model}})
	registry.GetGlobalRegistry().RegisterClient(routedAuth.ID, routedAuth.Provider, []*registry.ModelInfo{{ID: "target-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(unroutedAuth.ID)
		registry.GetGlobalRegistry().UnregisterClient(routedAuth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(&websocketCustomProviderRouteHost{
		targetProvider: "openai",
		targetModel:    "target-model",
	})
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	// 1. Unrouted request pins unroutedAuth
	// 2. Routed request (route_to_custom: true) executes on routedAuth with model, outputs compaction
	// 3. Compact replay request (route_to_custom: true); residual unroutedAuth pin must not block routedAuth replay bypass!
	requests := []string{
		`{"type":"response.create","model":"` + model + `","input":[{"type":"message","role":"user","id":"unrouted-user"}]}`,
		`{"type":"response.create","model":"` + model + `","route_to_custom":true,"input":[{"type":"compaction_trigger"}]}`,
		`{"type":"response.create","route_to_custom":true,"input":[{"type":"compaction","id":"cmp-override-1","encrypted_content":"opaque"},{"type":"message","role":"user","id":"replay-user"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", index+1, errWrite)
		}
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read websocket message %d: %v", index+1, errRead)
		}
	}

	if len(routedExecutor.payloads) < 2 {
		t.Fatalf("expected at least 2 payloads on routed executor, got %d", len(routedExecutor.payloads))
	}
	thirdPayload := routedExecutor.payloads[1]
	input := ojson.GetBytesNoCopy(thirdPayload, "input").Array()
	wantIDs := []string{"cmp-override-1", "replay-user"}
	if len(input) != len(wantIDs) {
		t.Fatalf("replay input len = %d, want %d: %s", len(input), len(wantIDs), thirdPayload)
	}
	for index, wantID := range wantIDs {
		if gotID := input[index].Get("id").String(); gotID != wantID {
			t.Fatalf("replay input[%d] id = %q, want %q: %s", index, gotID, wantID, thirdPayload)
		}
	}
}

func TestResponsesWebsocketPluginToProviderOverrideSwitch(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const model = "plugin-to-provider-model"
	pluginHost := &websocketPluginRouteExecutorHost{
		responses: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"compaction","id":"cmp-plugin-1","encrypted_content":"opaque"}]}}`),
		},
	}
	provExecutor := &websocketProviderCaptureExecutor{
		provider: "prov-target",
		websocketCaptureExecutor: websocketCaptureExecutor{
			responses: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-2","output":[{"type":"message","role":"assistant","id":"resp-prov-out"}]}}`),
			},
		},
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(provExecutor)
	auth := &coreauth.Auth{ID: "auth-prov-target", Provider: "prov-target", Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "target-model"}, {ID: model}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	multiRouter := &websocketMultiKindRouteHost{pluginHost: pluginHost}
	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	base.SetModelRouterHost(multiRouter)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()

	// 1. Route to plugin executor; returns compaction
	// 2. Route to provider override; target kind changed from plugin to provider, capability must NOT leak!
	requests := []string{
		`{"type":"response.create","model":"` + model + `","route_to_plugin":true,"input":[{"type":"message","role":"user","id":"old-user"}]}`,
		`{"type":"response.create","route_to_provider":true,"input":[{"type":"compaction","id":"cmp-plugin-1","encrypted_content":"opaque"},{"type":"message","role":"user","id":"new-user"}]}`,
	}
	for index, request := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", index+1, errWrite)
		}
		_, response, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read websocket message %d: %v", index+1, errRead)
		}
		if index == len(requests)-1 {
			if ojson.GetBytes(response, "type").String() != "error" || ojson.GetBytes(response, "status").Int() != http.StatusBadRequest {
				t.Fatalf("compact replay rejection = %s, want 400 error", response)
			}
		} else if ojson.GetBytes(response, "type").String() != "response.completed" {
			t.Fatalf("response %d = %s, want response.completed", index+1, response)
		}
	}

	if len(provExecutor.payloads) != 0 {
		t.Fatalf("switched provider payloads = %d, want 0", len(provExecutor.payloads))
	}
}

type websocketMultiKindRouteHost struct {
	pluginHost *websocketPluginRouteExecutorHost
}

func (h *websocketMultiKindRouteHost) HasModelRouters() bool { return true }

func (h *websocketMultiKindRouteHost) RouteModel(ctx context.Context, req pluginapi.ModelRouteRequest) (pluginapi.ModelRouteResponse, bool) {
	if ojson.GetBytesNoCopy(req.Body, "route_to_plugin").Bool() {
		return h.pluginHost.RouteModel(ctx, req)
	}
	if ojson.GetBytesNoCopy(req.Body, "route_to_provider").Bool() {
		return pluginapi.ModelRouteResponse{
			Handled:     true,
			TargetKind:  pluginapi.ModelRouteTargetProvider,
			Target:      "prov-target",
			TargetModel: "target-model",
		}, true
	}
	return pluginapi.ModelRouteResponse{}, false
}

func (h *websocketMultiKindRouteHost) ExecutePluginExecutor(ctx context.Context, pluginID string, req coreexecutor.Request, opts coreexecutor.Options) (coreexecutor.Response, error) {
	return h.pluginHost.ExecutePluginExecutor(ctx, pluginID, req, opts)
}

func (h *websocketMultiKindRouteHost) CountPluginExecutor(ctx context.Context, pluginID string, req coreexecutor.Request, opts coreexecutor.Options) (coreexecutor.Response, error) {
	return h.pluginHost.CountPluginExecutor(ctx, pluginID, req, opts)
}

func (h *websocketMultiKindRouteHost) ExecutePluginExecutorStream(ctx context.Context, pluginID string, req coreexecutor.Request, opts coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	return h.pluginHost.ExecutePluginExecutorStream(ctx, pluginID, req, opts)
}

type websocketDynamicProviderRouteHost struct{}

func (h *websocketDynamicProviderRouteHost) HasModelRouters() bool { return true }

func (h *websocketDynamicProviderRouteHost) RouteModel(_ context.Context, req pluginapi.ModelRouteRequest) (pluginapi.ModelRouteResponse, bool) {
	provider := strings.TrimSpace(ojson.GetBytesNoCopy(req.Body, "route_provider").String())
	targetModel := strings.TrimSpace(ojson.GetBytesNoCopy(req.Body, "route_target_model").String())
	if provider == "" {
		return pluginapi.ModelRouteResponse{}, false
	}
	return pluginapi.ModelRouteResponse{
		Handled:     true,
		TargetKind:  pluginapi.ModelRouteTargetProvider,
		Target:      provider,
		TargetModel: targetModel,
	}, true
}

func TestResponsesWebsocketFullCreateReplacementSkipsToolRepairCache(t *testing.T) {
	gin.SetMode(gin.TestMode)

	sessionKey := t.Name()
	executor := &websocketCaptureExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-ws",
		Provider:   executor.Identifier(),
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsHeaders := http.Header{}
	wsHeaders.Set("X-Client-Request-Id", sessionKey)
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, wsHeaders)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"test-model","input":[{"type":"message","id":"msg-1"}]}`)); errWrite != nil {
		t.Fatalf("write initial websocket message: %v", errWrite)
	}
	_, payload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read initial websocket message: %v", errReadMessage)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("initial payload type = %s, want %s: %s", got, wsEventTypeCompleted, payload)
	}

	cache := retainResponsesWebsocketToolCache("", sessionKey)
	defer cache.release()
	_, turn := cache.prepareFallbackTurn([]byte(`{"input":[{"type":"function_call_output","call_id":"call-1","id":"old-output","output":"stale"}]}`), false)
	turn.commit()
	replacement := []byte(`{
		"type":"response.create",
		"model":"test-model",
		"input":[
			{"type":"function_call","id":"fc-replacement","call_id":"call-1","name":"tool"},
			{"type":"message","id":"msg-2","content":"new transcript"}
		],
		"tools":[],
		"tool_choice":"auto",
		"parallel_tool_calls":true,
		"store":false,
		"stream":true,
		"include":[],
		"client_metadata":{
			"x-codex-installation-id":"install-1",
			"x-codex-window-id":"thread-1:0"
		}
	}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, replacement); errWrite != nil {
		t.Fatalf("write replacement websocket message: %v", errWrite)
	}
	_, payload, errReadMessage = readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read replacement websocket message: %v", errReadMessage)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("replacement payload type = %s, want %s: %s", got, wsEventTypeCompleted, payload)
	}

	if len(executor.payloads) != 2 {
		t.Fatalf("upstream payload count = %d, want 2", len(executor.payloads))
	}
	forwarded := executor.payloads[1]
	input := ojson.GetBytes(forwarded, "input").Array()
	if len(input) != 2 {
		t.Fatalf("replacement input len = %d, want 2 without cached tool output: %s", len(input), forwarded)
	}
	if strings.Contains(ojson.GetBytes(forwarded, "input").Raw, "old-output") {
		t.Fatalf("replacement must not reuse stale tool repair cache: %s", forwarded)
	}
}

const (
	replayFirstRequest = `{"type":"response.create","model":"test-model","input":[{"type":"message","id":"msg-1","role":"user","content":"first"}]}`
	replayNextRequest  = `{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2","role":"user","content":"second"}]}`
)

func assertWebsocketReplay(t *testing.T, payload []byte, wantIDs ...string) {
	t.Helper()
	if ojson.GetBytesNoCopy(payload, "previous_response_id").Exists() {
		t.Fatalf("replay retained a stale parent: %s", payload)
	}
	var ids []string
	for _, item := range ojson.GetBytesNoCopy(payload, "input").Array() {
		ids = append(ids, item.Get("id").String())
	}
	if !slices.Equal(ids, wantIDs) {
		t.Fatalf("replayed input IDs = %q, want %q", ids, wantIDs)
	}
}

func TestResponsesWebsocketReplaysTranscriptAfterUpstreamGenerationChange(t *testing.T) {
	for _, tc := range []struct {
		name        string
		incremental bool
		wantIDs     []string
	}{
		{"initial response", false, []string{"msg-1", "out-1", "msg-2"}},
		{"incremental response", true, []string{"msg-1", "out-1", "msg-2", "out-2", "msg-3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := &websocketGenerationReplayExecutor{attempts: []websocketReplayAttempt{
				websocketReplaySuccess(1), websocketReplaySuccess(2), websocketReplaySuccess(3),
			}}
			conn := newResponsesWebsocketReplayTestConn(t, executor)
			sendResponsesWebsocketTestRequest(t, conn, replayFirstRequest, "response.output_item.done")
			next := replayNextRequest
			wantAttempts := 2
			if tc.incremental {
				sendResponsesWebsocketTestRequest(t, conn, next, "response.output_item.done")
				next = `{"type":"response.create","previous_response_id":"resp-2","input":[{"type":"message","id":"msg-3","role":"user","content":"third"}]}`
				wantAttempts++
			}

			executor.BumpGeneration()
			sendResponsesWebsocketTestRequest(t, conn, next, "response.output_item.done")
			payloads := executor.Payloads()
			if len(payloads) != wantAttempts {
				t.Fatalf("upstream attempts = %d, want %d", len(payloads), wantAttempts)
			}
			if tc.incremental {
				if got := ojson.GetBytesNoCopy(payloads[1], "previous_response_id").String(); got != "resp-1" {
					t.Fatalf("incremental parent = %q, want resp-1", got)
				}
				assertJSONSemanticallyEqual(t, []byte(ojson.GetBytesNoCopy(payloads[1], "input").Raw), ojson.Get(replayNextRequest, "input").Raw)
			}
			assertWebsocketReplay(t, payloads[wantAttempts-1], tc.wantIDs...)
		})
	}
}

func websocketPreviousResponseError() coreexecutor.StreamChunk {
	return coreexecutor.StreamChunk{Err: websocketPinnedFailoverStatusError{
		status: http.StatusBadRequest,
		msg:    `{"error":{"message":"expired parent","type":"invalid_request_error","code":"previous_response_not_found"}}`,
	}}
}

func TestResponsesWebsocketRetriesPreviousResponseNotFoundWithTranscriptReplay(t *testing.T) {
	executor := &websocketGenerationReplayExecutor{attempts: []websocketReplayAttempt{
		websocketReplaySuccess(1),
		{chunks: []coreexecutor.StreamChunk{websocketPreviousResponseError()}},
		websocketReplaySuccess(3),
	}}
	conn := newResponsesWebsocketReplayTestConn(t, executor)
	sendResponsesWebsocketTestRequest(t, conn, replayFirstRequest, "response.output_item.done")
	sendResponsesWebsocketTestRequest(t, conn, replayNextRequest, "response.output_item.done")
	payloads := executor.Payloads()
	if len(payloads) != 3 || ojson.GetBytesNoCopy(payloads[1], "previous_response_id").String() != "resp-1" {
		t.Fatalf("expected one delta followed by a single replay: %q", payloads)
	}
	assertWebsocketReplay(t, payloads[2], "msg-1", "out-1", "msg-2")
}

func expectReplaySocketClosed(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	_, frame, err := readResponsesWebsocketTestMessage(t, conn)
	var closed *websocket.CloseError
	if !errors.As(err, &closed) {
		t.Fatalf("expected websocket closure, got frame %s and error %v", frame, err)
	}
}

func TestResponsesWebsocketPreviousResponseErrorAfterOutputEndsTurn(t *testing.T) {
	executor := &websocketGenerationReplayExecutor{attempts: []websocketReplayAttempt{
		websocketReplaySuccess(1),
		{chunks: []coreexecutor.StreamChunk{
			{Payload: []byte(`{"type":"response.output_item.done","item":{"id":"out-partial","type":"message","role":"assistant","content":[{"type":"output_text","text":"partial"}]},"output_index":0}`)},
			websocketPreviousResponseError(),
		}},
	}}
	conn := newResponsesWebsocketReplayTestConn(t, executor)
	sendResponsesWebsocketTestRequest(t, conn, replayFirstRequest, "response.output_item.done")
	if err := conn.WriteMessage(websocket.TextMessage, []byte(replayNextRequest)); err != nil {
		t.Fatal(err)
	}
	readResponsesWebsocketTestEvent(t, conn, "response.output_item.done")
	readResponsesWebsocketTestEvent(t, conn, wsEventTypeError)
	expectReplaySocketClosed(t, conn)
	payloads := executor.Payloads()
	if len(payloads) != 2 || ojson.GetBytesNoCopy(payloads[1], "previous_response_id").String() != "resp-1" {
		t.Fatalf("expected only the initial request and a delta: %q", payloads)
	}
}

func TestResponsesWebsocketRetriesUpstreamResetAfterTurnStateMetadata(t *testing.T) {
	metadata := func(state string) []coreexecutor.StreamChunk {
		return []coreexecutor.StreamChunk{
			{Payload: []byte(fmt.Sprintf(`{"type":"response.metadata","headers":{"x-codex-turn-state":%q}}`, state))},
			{Payload: []byte(`{"type":"codex.rate_limits","rate_limits":[]}`)},
		}
	}
	executor := &websocketGenerationReplayExecutor{attempts: []websocketReplayAttempt{
		websocketReplaySuccess(1),
		{chunks: append(metadata("stale-state"), coreexecutor.StreamChunk{Err: &coreexecutor.WebsocketTranscriptReplayError{Reason: "read_error"}})},
		{chunks: append(metadata("fresh-state"), websocketReplaySuccess(3).chunks...)},
	}}
	conn := newResponsesWebsocketReplayTestConn(t, executor)
	sendResponsesWebsocketTestRequest(t, conn, replayFirstRequest, "response.output_item.done")
	if err := conn.WriteMessage(websocket.TextMessage, []byte(replayNextRequest)); err != nil {
		t.Fatal(err)
	}
	frame := readResponsesWebsocketTestEvent(t, conn, "response.metadata")
	if got := ojson.GetBytesNoCopy(frame, "headers").Get(wsTurnStateHeader).String(); got != "fresh-state" {
		t.Fatalf("replayed turn state = %q, want fresh-state", got)
	}
	readResponsesWebsocketTestEvent(t, conn, "codex.rate_limits")
	readResponsesWebsocketTestEvent(t, conn, "response.output_item.done")
	frame = readResponsesWebsocketTestEvent(t, conn, wsEventTypeCompleted)
	if got := ojson.GetBytesNoCopy(frame, "response.id").String(); got != "resp-3" {
		t.Fatalf("replayed response id = %q, want resp-3", got)
	}
	payloads := executor.Payloads()
	if len(payloads) != 3 || ojson.GetBytesNoCopy(payloads[1], "previous_response_id").String() != "resp-1" {
		t.Fatalf("expected one delta followed by a single replay: %q", payloads)
	}
	assertWebsocketReplay(t, payloads[2], "msg-1", "out-1", "msg-2")
}

func TestResponsesWebsocketRetriesUpstreamResetDuringForcedTranscriptReplay(t *testing.T) {
	reset := websocketReplayAttempt{err: &coreexecutor.WebsocketTranscriptReplayError{Reason: "send_error"}}
	for _, tc := range []struct {
		name           string
		attempts       []websocketReplayAttempt
		wantCompletion bool
	}{
		{"recovery", []websocketReplayAttempt{websocketReplaySuccess(1), reset, websocketReplaySuccess(3)}, true},
		{"exhaustion", []websocketReplayAttempt{websocketReplaySuccess(1), reset, reset, reset}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := &websocketGenerationReplayExecutor{attempts: tc.attempts}
			conn := newResponsesWebsocketReplayTestConn(t, executor)
			sendResponsesWebsocketTestRequest(t, conn, replayFirstRequest, "response.output_item.done")
			executor.BumpGeneration()
			if err := conn.WriteMessage(websocket.TextMessage, []byte(replayNextRequest)); err != nil {
				t.Fatal(err)
			}
			if tc.wantCompletion {
				readResponsesWebsocketTestEvent(t, conn, "response.output_item.done")
				readResponsesWebsocketTestEvent(t, conn, wsEventTypeCompleted)
			} else {
				expectReplaySocketClosed(t, conn)
			}
			payloads := executor.Payloads()
			if len(payloads) != len(tc.attempts) {
				t.Fatalf("upstream attempts = %d, want %d", len(payloads), len(tc.attempts))
			}
			for _, replayed := range payloads[1:] {
				assertWebsocketReplay(t, replayed, "msg-1", "out-1", "msg-2")
			}
		})
	}
}

func TestResponsesWebsocketReplayUsesOnlyDeliveredItems(t *testing.T) {
	for _, tc := range []struct {
		name, terminal string
	}{
		{"completed", `{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"message","id":"snapshot","role":"assistant","content":[{"type":"output_text","text":"snapshot only"}]}]}}`},
		{"interrupted", `{"type":"response.incomplete","response":{"id":"resp-1","status":"incomplete","incomplete_details":{"reason":"interrupted"},"output":[{"type":"message","id":"partial","status":"incomplete","role":"assistant","content":[{"type":"output_text","text":"unfinished"}]}]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := &websocketProviderCaptureExecutor{provider: "codex"}
			executor.responses = [][]byte{
				[]byte(tc.terminal),
				[]byte(`{"type":"error","error":{"code":"previous_response_not_found","message":"expired"}}`),
			}
			conn := newResponsesWebsocketReplayTestConn(t, executor)
			if err := conn.WriteMessage(websocket.TextMessage, []byte(replayFirstRequest)); err != nil {
				t.Fatal(err)
			}
			_, payload, err := readResponsesWebsocketTestMessage(t, conn)
			if err != nil {
				t.Fatal(err)
			}
			assertJSONSemanticallyEqual(t, payload, tc.terminal)
			sendResponsesWebsocketTestRequest(t, conn, replayNextRequest)
			executor.mu.Lock()
			defer executor.mu.Unlock()
			if len(executor.payloads) != 3 {
				t.Fatalf("received %d requests, want one retry", len(executor.payloads))
			}
			assertWebsocketReplay(t, executor.payloads[2], "msg-1", "msg-2")
		})
	}
}

func TestResponsesWebsocketRetriesRealCodexUpstreamReadResetWithTranscriptReplay(t *testing.T) {
	gin.SetMode(gin.TestMode)

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var upstreamMu sync.Mutex
	upstreamPayloads := make([][]byte, 0, 3)
	// Use the same envelope shape the executor accepts for GPT reasoning.
	envelope := [1 + 8 + 16 + 16 + 32]byte{0x80}
	encrypted := base64.RawURLEncoding.EncodeToString(envelope[:])
	reasoning := `{"type":"reasoning","id":"rs_1","summary":[],"encrypted_content":"` + encrypted + `"}`
	const message = `{"type":"message","id":"out-1","role":"assistant","content":[{"type":"output_text","text":"first"}]}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade upstream websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			_, payload, errRead := conn.ReadMessage()
			if errRead != nil {
				return
			}
			upstreamMu.Lock()
			upstreamPayloads = append(upstreamPayloads, bytes.Clone(payload))
			call := len(upstreamPayloads)
			upstreamMu.Unlock()

			switch call {
			case 1:
				for index, item := range []string{reasoning, message} {
					event := fmt.Sprintf(`{"type":"response.output_item.done","output_index":%d,"item":%s}`, index, item)
					if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(event)); errWrite != nil {
						t.Errorf("write upstream item: %v", errWrite)
						return
					}
				}
				completed := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[` + message + `]}}`)
				if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
					t.Errorf("write initial upstream response: %v", errWrite)
					return
				}
			case 2:
				return
			default:
				completed := []byte(`{"type":"response.completed","response":{"id":"resp-replayed","output":[{"type":"message","id":"out-replayed","role":"assistant","content":[{"type":"output_text","text":"replayed"}]}]}}`)
				if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
					t.Errorf("write replayed upstream response: %v", errWrite)
				}
				return
			}
		}
	}))
	defer upstream.Close()

	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(codexexecutor.NewCodexAutoExecutor(&internalconfig.Config{
		SDKConfig: internalconfig.SDKConfig{DisableImageGeneration: internalconfig.DisableImageGenerationAll},
		Codex:     internalconfig.CodexConfig{StreamBootstrapBuffering: true},
	}))
	auth := &coreauth.Auth{
		ID:       "auth-real-codex-ws-reset",
		Provider: "codex",
		Status:   coreauth.StatusActive,
		Attributes: map[string]string{
			"api_key":    "sk-test",
			"base_url":   upstream.URL,
			"websockets": "true",
		},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "gpt-5-codex"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	downstream := httptest.NewServer(router)
	defer downstream.Close()

	wsURL := "ws" + strings.TrimPrefix(downstream.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Originator": {"codex-tui"}})
	if err != nil {
		t.Fatalf("dial downstream websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"gpt-5-codex","input":[{"type":"message","id":"msg-1"}]}`)); errWrite != nil {
		t.Fatalf("write initial downstream request: %v", errWrite)
	}
	for _, want := range []string{"response.output_item.done", "response.output_item.done", wsEventTypeCompleted} {
		_, payload, errRead := readResponsesWebsocketTestMessage(t, conn)
		if errRead != nil || ojson.GetBytes(payload, "type").String() != want {
			t.Fatalf("initial response = %s, %v, want %s", payload, errRead, want)
		}
		if want == wsEventTypeCompleted && ojson.GetBytes(payload, "response.output.#").Int() != 1 {
			t.Fatalf("replay items leaked into downstream completion: %s", payload)
		}
	}

	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`)); errWrite != nil {
		t.Fatalf("write follow-up downstream request: %v", errWrite)
	}
	_, payload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read replayed downstream response: %v", errReadMessage)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("replayed downstream payload type = %s, want %s: %s", got, wsEventTypeCompleted, payload)
	}

	upstreamMu.Lock()
	payloads := slices.Clone(upstreamPayloads)
	upstreamMu.Unlock()

	if len(payloads) != 3 {
		t.Fatalf("captured upstream payloads = %d, want 3", len(payloads))
	}
	if got := ojson.GetBytes(payloads[1], "previous_response_id").String(); got != "resp-1" {
		t.Fatalf("second upstream previous_response_id = %s, want resp-1: %s", got, payloads[1])
	}
	replayed := payloads[2]
	if ojson.GetBytes(replayed, "previous_response_id").Exists() {
		t.Fatalf("previous_response_id leaked after real upstream read reset: %s", replayed)
	}
	input := ojson.GetBytes(replayed, "input")
	assertJSONSemanticallyEqual(t, []byte(input.Get("#.id").Raw), `["msg-1","rs_1","msg_out-1","msg-2"]`)
	if input.Get("1.encrypted_content").String() != encrypted {
		t.Fatalf("reasoning content lost during replay: %s", input.Raw)
	}
}

func TestResponsesWebsocketMediatesCodex426Fallback(t *testing.T) {
	gin.SetMode(gin.TestMode)

	var upstreamMu sync.Mutex
	var websocketUpgrades int
	var httpPayloads [][]byte
	var httpHeaders []http.Header
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			upstreamMu.Lock()
			websocketUpgrades++
			upstreamMu.Unlock()
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}

		body, errRead := io.ReadAll(r.Body)
		if errRead != nil {
			t.Errorf("read upstream HTTP body: %v", errRead)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		upstreamMu.Lock()
		httpPayloads = append(httpPayloads, bytes.Clone(body))
		httpHeaders = append(httpHeaders, r.Header.Clone())
		call := len(httpPayloads)
		upstreamMu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set(wsTurnStateHeader, "state-1")
		switch call {
		case 1:
			const message = `{"type":"message","id":"out-1","role":"assistant","content":[{"type":"output_text","text":"first"}]}`
			_, _ = fmt.Fprintf(w, "data: %s\n\n", `{"type":"response.output_item.done","output_index":0,"item":`+message+`}`)
			_, _ = fmt.Fprintf(w, "data: %s\n\n", `{"type":"response.completed","response":{"id":"resp-1","output":[`+message+`],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`)
		case 2:
			_, _ = w.Write([]byte("data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"compaction\",\"encrypted_content\":\"compact-summary\"}}\n\n"))
			_, _ = w.Write([]byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-compact\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n"))
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer upstream.Close()

	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(codexexecutor.NewCodexAutoExecutor(&internalconfig.Config{
		SDKConfig: internalconfig.SDKConfig{DisableImageGeneration: internalconfig.DisableImageGenerationAll},
	}))
	auth := &coreauth.Auth{
		ID:       "auth-real-codex-426",
		Provider: "codex",
		Status:   coreauth.StatusActive,
		Attributes: map[string]string{
			"api_key":    "sk-test",
			"base_url":   upstream.URL,
			"websockets": "true",
		},
	}
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("Register auth: %v", errRegister)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "gpt-5-codex"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	downstream := httptest.NewServer(router)
	defer downstream.Close()

	wsURL := "ws" + strings.TrimPrefix(downstream.URL, "http") + "/v1/responses/ws"
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, http.Header{"User-Agent": []string{"codex_cli_rs/1.0"}})
	if errDial != nil {
		t.Fatalf("dial downstream websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()

	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"gpt-5-codex","generate":false,"input":[]}`)); errWrite != nil {
		t.Fatalf("write downstream prewarm: %v", errWrite)
	}
	_, prewarmCreated, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read prewarm created: %v", errReadMessage)
	}
	if got := ojson.GetBytes(prewarmCreated, "type").String(); got != "response.created" {
		t.Fatalf("prewarm first payload type = %s, want response.created: %s", got, prewarmCreated)
	}
	prewarmResponseID := ojson.GetBytes(prewarmCreated, "response.id").String()
	if prewarmResponseID == "" {
		t.Fatal("prewarm response id is empty")
	}
	_, prewarmCompleted, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read prewarm completed: %v", errReadMessage)
	}
	if got := ojson.GetBytes(prewarmCompleted, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("prewarm second payload type = %s, want %s: %s", got, wsEventTypeCompleted, prewarmCompleted)
	}
	upstreamMu.Lock()
	prewarmHTTPCalls := len(httpPayloads)
	upstreamMu.Unlock()
	if prewarmHTTPCalls != 0 {
		t.Fatalf("upstream HTTP calls after prewarm = %d, want 0", prewarmHTTPCalls)
	}

	firstRequest := fmt.Sprintf(`{"type":"response.create","model":"gpt-5-codex","previous_response_id":%q,"input":[{"type":"message","id":"msg-1","role":"user","content":[{"type":"input_text","text":"hello"}]}]}`, prewarmResponseID)
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(firstRequest)); errWrite != nil {
		t.Fatalf("write first downstream request: %v", errWrite)
	}
	_, metadataPayload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read first turn-state metadata: %v", errReadMessage)
	}
	if got := ojson.GetBytes(metadataPayload, "type").String(); got != "response.metadata" {
		t.Fatalf("first fallback payload type = %s, want response.metadata: %s", got, metadataPayload)
	}
	if got := ojson.GetBytes(metadataPayload, "headers").Get(wsTurnStateHeader).String(); got != "state-1" {
		t.Fatalf("turn-state metadata = %q, want state-1: %s", got, metadataPayload)
	}
	if got := len(ojson.GetBytes(metadataPayload, "headers").Map()); got != 1 {
		t.Fatalf("metadata header count = %d, want 1: %s", got, metadataPayload)
	}
	readResponsesWebsocketTestEvent(t, conn, "response.output_item.done")
	firstCompleted := readResponsesWebsocketTestEvent(t, conn, wsEventTypeCompleted)
	if got := ojson.GetBytes(firstCompleted, "response.id").String(); got != "resp-1" {
		t.Fatalf("first response id = %q, want resp-1: %s", got, firstCompleted)
	}

	compactRequest := []byte(`{"type":"response.create","model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"compaction_trigger"}],"client_metadata":{"x-codex-turn-state":"state-1"}}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, compactRequest); errWrite != nil {
		t.Fatalf("write compact downstream request: %v", errWrite)
	}
	sawCompactMetadata := false
	sawCompactionItem := false
compactResponse:
	for i := 0; i < 4; i++ {
		_, payload, errRead := readResponsesWebsocketTestMessage(t, conn)
		if errRead != nil {
			t.Fatalf("read compact downstream response: %v", errRead)
		}
		switch ojson.GetBytes(payload, "type").String() {
		case "response.metadata":
			sawCompactMetadata = ojson.GetBytes(payload, "headers").Get(wsTurnStateHeader).String() == "state-1"
		case "response.output_item.done":
			sawCompactionItem = ojson.GetBytes(payload, "item.type").String() == "compaction"
		case wsEventTypeCompleted:
			break compactResponse
		}
	}
	if !sawCompactMetadata {
		t.Fatal("compact response did not bridge turn-state metadata")
	}
	if !sawCompactionItem {
		t.Fatal("compact response did not forward compaction output item")
	}

	upstreamMu.Lock()
	payloads := make([][]byte, len(httpPayloads))
	for i := range httpPayloads {
		payloads[i] = bytes.Clone(httpPayloads[i])
	}
	headers := make([]http.Header, len(httpHeaders))
	for i := range httpHeaders {
		headers[i] = httpHeaders[i].Clone()
	}
	upgradeCount := websocketUpgrades
	upstreamMu.Unlock()
	if upgradeCount != 1 {
		t.Fatalf("upstream websocket upgrade count = %d, want 1", upgradeCount)
	}
	if len(payloads) != 2 {
		t.Fatalf("upstream HTTP payload count = %d, want 2", len(payloads))
	}
	for i, payload := range payloads {
		if ojson.GetBytes(payload, "type").Exists() {
			t.Fatalf("HTTP payload %d contains websocket type: %s", i, payload)
		}
		if ojson.GetBytes(payload, "previous_response_id").Exists() {
			t.Fatalf("HTTP payload %d contains previous_response_id: %s", i, payload)
		}
		if ojson.GetBytes(payload, "generate").Exists() {
			t.Fatalf("HTTP payload %d contains generate: %s", i, payload)
		}
	}
	firstInput := ojson.GetBytes(payloads[0], "input").Array()
	if len(firstInput) != 1 || firstInput[0].Get("id").String() != "msg-1" {
		t.Fatalf("first HTTP input is not the mediated user transcript: %s", payloads[0])
	}
	compactInput := ojson.GetBytes(payloads[1], "input").Array()
	if len(compactInput) != 3 ||
		compactInput[0].Get("id").String() != "msg-1" ||
		compactInput[1].Get("id").String() != "msg_out-1" ||
		compactInput[2].Get("type").String() != "compaction_trigger" {
		t.Fatalf("compact HTTP input is not the full transcript plus trigger: %s", payloads[1])
	}
	triggerCount := 0
	for _, item := range compactInput {
		if item.Get("type").String() == "compaction_trigger" {
			triggerCount++
		}
	}
	if triggerCount != 1 {
		t.Fatalf("compact trigger count = %d, want 1: %s", triggerCount, payloads[1])
	}
	if got := headers[0].Get(wsTurnStateHeader); got != "" {
		t.Fatalf("first HTTP request turn-state = %q, want empty", got)
	}
	if got := headers[1].Get(wsTurnStateHeader); got != "state-1" {
		t.Fatalf("compact HTTP request turn-state = %q, want state-1", got)
	}
}

func TestResponsesWebsocketStripsGenerateWhenWebsocketAttemptFallsBackToHTTP(t *testing.T) {
	gin.SetMode(gin.TestMode)

	selector := &orderedWebsocketSelector{order: []string{"auth-ws", "auth-http", "auth-http"}}
	executor := &websocketBootstrapFallbackExecutor{}
	manager := coreauth.NewManager(nil, selector, nil)
	manager.RegisterExecutor(executor)

	authWS := &coreauth.Auth{
		ID:         "auth-ws",
		Provider:   executor.Identifier(),
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), authWS); err != nil {
		t.Fatalf("Register websocket auth: %v", err)
	}
	authHTTP := &coreauth.Auth{ID: "auth-http", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), authHTTP); err != nil {
		t.Fatalf("Register HTTP auth: %v", err)
	}

	registry.GetGlobalRegistry().RegisterClient(authWS.ID, authWS.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	registry.GetGlobalRegistry().RegisterClient(authHTTP.ID, authHTTP.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(authWS.ID)
		registry.GetGlobalRegistry().UnregisterClient(authHTTP.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	request := `{"type":"response.create","model":"test-model","generate":true,"input":[{"type":"message","id":"msg-1"}]}`
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(request)); errWrite != nil {
		t.Fatalf("write websocket message: %v", errWrite)
	}
	_, payload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read websocket message: %v", errReadMessage)
	}
	if got := ojson.GetBytesNoCopy(payload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("payload type = %s, want %s: %s", got, wsEventTypeCompleted, payload)
	}

	if got := executor.AuthIDs(); len(got) != 2 || got[0] != "auth-ws" || got[1] != "auth-http" {
		t.Fatalf("selected auth IDs = %v, want [auth-ws auth-http]", got)
	}

	wsPayloads := executor.Payloads("auth-ws")
	if len(wsPayloads) != 1 {
		t.Fatalf("auth-ws payload count = %d, want 1", len(wsPayloads))
	}
	if !ojson.GetBytesNoCopy(wsPayloads[0], "generate").Exists() {
		t.Fatalf("websocket attempt payload unexpectedly stripped generate: %s", wsPayloads[0])
	}

	httpPayloads := executor.Payloads("auth-http")
	if len(httpPayloads) != 1 {
		t.Fatalf("auth-http payload count = %d, want 1", len(httpPayloads))
	}
	if ojson.GetBytesNoCopy(httpPayloads[0], "generate").Exists() {
		t.Fatalf("generate leaked after HTTP fallback: %s", httpPayloads[0])
	}

	secondRequest := `{"type":"response.create","previous_response_id":"resp-http","input":[{"type":"message","id":"msg-2"}]}`
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(secondRequest)); errWrite != nil {
		t.Fatalf("write second websocket message: %v", errWrite)
	}
	_, secondPayload, errReadSecond := conn.ReadMessage()
	if errReadSecond != nil {
		t.Fatalf("read second websocket message: %v", errReadSecond)
	}
	if got := ojson.GetBytesNoCopy(secondPayload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("second payload type = %s, want %s: %s", got, wsEventTypeCompleted, secondPayload)
	}
	if got := executor.AuthIDs(); len(got) != 3 || got[2] != "auth-http" {
		t.Fatalf("selected auth IDs after HTTP retry = %v, want [auth-ws auth-http auth-http]", got)
	}
}

func TestWebsocketClientAddressUsesGinClientIP(t *testing.T) {
	gin.SetMode(gin.TestMode)

	recorder := httptest.NewRecorder()
	c, engine := gin.CreateTestContext(recorder)
	if err := engine.SetTrustedProxies([]string{"0.0.0.0/0", "::/0"}); err != nil {
		t.Fatalf("SetTrustedProxies: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/responses/ws", nil)
	req.RemoteAddr = "172.18.0.1:34282"
	req.Header.Set("X-Forwarded-For", "203.0.113.7")
	c.Request = req

	if got := websocketClientAddress(c); got != strings.TrimSpace(c.ClientIP()) {
		t.Fatalf("websocketClientAddress = %q, ClientIP = %q", got, c.ClientIP())
	}
}

func TestWebsocketClientAddressReturnsEmptyForNilContext(t *testing.T) {
	if got := websocketClientAddress(nil); got != "" {
		t.Fatalf("websocketClientAddress(nil) = %q, want empty", got)
	}
}

func TestResponsesWebsocketPinsOnlyWebsocketCapableAuth(t *testing.T) {
	gin.SetMode(gin.TestMode)

	selector := &orderedWebsocketSelector{order: []string{"auth-sse", "auth-ws"}}
	executor := &websocketAuthCaptureExecutor{}
	manager := coreauth.NewManager(nil, selector, nil)
	manager.RegisterExecutor(executor)

	authSSE := &coreauth.Auth{ID: "auth-sse", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), authSSE); err != nil {
		t.Fatalf("Register SSE auth: %v", err)
	}
	authWS := &coreauth.Auth{
		ID:         "auth-ws",
		Provider:   executor.Identifier(),
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), authWS); err != nil {
		t.Fatalf("Register websocket auth: %v", err)
	}

	registry.GetGlobalRegistry().RegisterClient(authSSE.ID, authSSE.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	registry.GetGlobalRegistry().RegisterClient(authWS.ID, authWS.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(authSSE.ID)
		registry.GetGlobalRegistry().UnregisterClient(authWS.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	requests := []string{
		`{"type":"response.create","model":"test-model","input":[{"type":"message","id":"msg-1"}]}`,
		`{"type":"response.create","input":[{"type":"message","id":"msg-2"}]}`,
	}
	for i := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(requests[i])); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", i+1, errWrite)
		}
		_, payload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
		if errReadMessage != nil {
			t.Fatalf("read websocket message %d: %v", i+1, errReadMessage)
		}
		if got := ojson.GetBytesNoCopy(payload, "type").String(); got != wsEventTypeCompleted {
			t.Fatalf("message %d payload type = %s, want %s", i+1, got, wsEventTypeCompleted)
		}
	}

	if got := executor.AuthIDs(); len(got) != 2 || got[0] != "auth-sse" || got[1] != "auth-ws" {
		t.Fatalf("selected auth IDs = %v, want [auth-sse auth-ws]", got)
	}
}

func TestResponsesWebsocketUsesNativeIncrementalAfterPinningWebsocketAuthFromMixedPool(t *testing.T) {
	gin.SetMode(gin.TestMode)

	modelName := "xai-mixed-pool-model"
	selector := &orderedWebsocketSelector{order: []string{"auth-http", "auth-ws"}}
	executor := &websocketDirectCaptureExecutor{provider: "xai"}
	manager := coreauth.NewManager(nil, selector, nil)
	manager.RegisterExecutor(executor)
	authHTTP := &coreauth.Auth{ID: "auth-http", Provider: "xai", Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), authHTTP); err != nil {
		t.Fatalf("Register HTTP auth: %v", err)
	}
	authWS := &coreauth.Auth{
		ID:         "auth-ws",
		Provider:   "xai",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), authWS); err != nil {
		t.Fatalf("Register websocket auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(authHTTP.ID, authHTTP.Provider, []*registry.ModelInfo{{ID: modelName}})
	registry.GetGlobalRegistry().RegisterClient(authWS.ID, authWS.Provider, []*registry.ModelInfo{{ID: modelName}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(authHTTP.ID)
		registry.GetGlobalRegistry().UnregisterClient(authWS.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	requests := []string{
		fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, modelName),
		`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`,
		`{"type":"response.create","previous_response_id":"resp-2","input":[{"type":"message","id":"msg-3"}]}`,
	}
	for i := range requests {
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(requests[i])); errWrite != nil {
			t.Fatalf("write websocket message %d: %v", i+1, errWrite)
		}
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read websocket response %d: %v", i+1, errRead)
		}
	}

	if got := executor.AuthIDs(); len(got) != 3 || got[0] != "auth-http" || got[1] != "auth-ws" || got[2] != "auth-ws" {
		t.Fatalf("selected auth IDs = %v, want [auth-http auth-ws auth-ws]", got)
	}
	payloads := executor.Payloads()
	if len(payloads) != 3 {
		t.Fatalf("payload count = %d, want 3", len(payloads))
	}
	if ojson.GetBytesNoCopy(payloads[1], "previous_response_id").Exists() || len(ojson.GetBytesNoCopy(payloads[1], "input").Array()) != 3 {
		t.Fatalf("first request on newly selected websocket auth must be canonical: %s", payloads[1])
	}
	if got := ojson.GetBytesNoCopy(payloads[2], "previous_response_id").String(); got != "resp-2" {
		t.Fatalf("stable pinned websocket previous_response_id = %q, want resp-2: %s", got, payloads[2])
	}
	input := ojson.GetBytesNoCopy(payloads[2], "input").Array()
	if len(input) != 1 || input[0].Get("id").String() != "msg-3" {
		t.Fatalf("stable pinned websocket request is not incremental: %s", payloads[2])
	}
}

func TestResponsesWebsocketReplaysImmediatelyAfterPinnedAuthFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)

	tests := []struct {
		name            string
		status          int
		backupWebsocket bool
	}{
		{name: "unauthorized to websocket", status: http.StatusUnauthorized, backupWebsocket: true},
		{name: "unauthorized to http", status: http.StatusUnauthorized, backupWebsocket: false},
		{name: "rate limit to websocket", status: http.StatusTooManyRequests, backupWebsocket: true},
		{name: "rate limit to http", status: http.StatusTooManyRequests, backupWebsocket: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			modelName := fmt.Sprintf("credential-failure-%d-%t-model", tc.status, tc.backupWebsocket)
			selector := &orderedWebsocketSelector{order: []string{"auth-a", "auth-b"}}
			executor := &websocketPinnedFailoverExecutor{failStatus: tc.status}
			manager := coreauth.NewManager(nil, selector, nil)
			manager.RegisterExecutor(executor)

			authA := &coreauth.Auth{
				ID:         "auth-a",
				Provider:   executor.Identifier(),
				Status:     coreauth.StatusActive,
				Attributes: map[string]string{"websockets": "true"},
			}
			if _, err := manager.Register(context.Background(), authA); err != nil {
				t.Fatalf("Register auth A: %v", err)
			}
			authB := &coreauth.Auth{
				ID:         "auth-b",
				Provider:   executor.Identifier(),
				Status:     coreauth.StatusActive,
				Attributes: map[string]string{"websockets": strconv.FormatBool(tc.backupWebsocket)},
			}
			if _, err := manager.Register(context.Background(), authB); err != nil {
				t.Fatalf("Register auth B: %v", err)
			}

			registry.GetGlobalRegistry().RegisterClient(authA.ID, authA.Provider, []*registry.ModelInfo{{ID: modelName}})
			registry.GetGlobalRegistry().RegisterClient(authB.ID, authB.Provider, []*registry.ModelInfo{{ID: modelName}})
			t.Cleanup(func() {
				registry.GetGlobalRegistry().UnregisterClient(authA.ID)
				registry.GetGlobalRegistry().UnregisterClient(authB.ID)
			})

			base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
			h := NewOpenAIResponsesAPIHandler(base)
			router := gin.New()
			router.GET("/v1/responses/ws", h.ResponsesWebsocket)

			server := httptest.NewServer(router)
			defer server.Close()

			wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
			conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				t.Fatalf("dial websocket: %v", err)
			}
			defer func() { _ = conn.Close() }()

			firstRequest := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"}]}`, modelName)
			if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(firstRequest)); errWrite != nil {
				t.Fatalf("write first websocket message: %v", errWrite)
			}
			if _, payload, errRead := conn.ReadMessage(); errRead != nil || ojson.GetBytesNoCopy(payload, "type").String() != wsEventTypeCompleted {
				t.Fatalf("first websocket response = %s, err=%v", payload, errRead)
			}

			secondRequest := `{"type":"response.create","previous_response_id":"resp-auth-a-1","input":[{"type":"message","id":"msg-2"}]}`
			if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(secondRequest)); errWrite != nil {
				t.Fatalf("write second websocket message: %v", errWrite)
			}
			_, _, errReadClose := conn.ReadMessage()
			var replayClose *websocket.CloseError
			if !errors.As(errReadClose, &replayClose) || replayClose.Code != websocket.CloseServiceRestart || replayClose.Text != wsHTTPReplayRequiredCloseReason {
				t.Fatalf("credential failure response = %v, want replay close %d %q", errReadClose, websocket.CloseServiceRestart, wsHTTPReplayRequiredCloseReason)
			}
			if got := executor.AuthIDs(); len(got) != 2 || got[0] != "auth-a" || got[1] != "auth-a" {
				t.Fatalf("selected auth IDs before replay = %v, want [auth-a auth-a]", got)
			}

			replayConn, _, errDialReplay := websocket.DefaultDialer.Dial(wsURL, nil)
			if errDialReplay != nil {
				t.Fatalf("dial replay websocket: %v", errDialReplay)
			}
			defer func() { _ = replayConn.Close() }()
			fullReplay := fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"message","id":"msg-1"},{"type":"message","id":"out-auth-a-1"},{"type":"message","id":"msg-2"}]}`, modelName)
			if errWrite := replayConn.WriteMessage(websocket.TextMessage, []byte(fullReplay)); errWrite != nil {
				t.Fatalf("write full replay: %v", errWrite)
			}
			if _, replayPayload, errReadReplay := replayConn.ReadMessage(); errReadReplay != nil || ojson.GetBytesNoCopy(replayPayload, "type").String() != wsEventTypeCompleted {
				t.Fatalf("full replay response = %s, err=%v", replayPayload, errReadReplay)
			}
			if got := executor.AuthIDs(); len(got) != 3 || got[2] != "auth-b" {
				t.Fatalf("selected auth IDs after replay = %v, want [auth-a auth-a auth-b]", got)
			}
			authBPayloads := executor.Payloads("auth-b")
			if len(authBPayloads) != 1 {
				t.Fatalf("auth-b payloads = %d, want 1", len(authBPayloads))
			}
			authBPayload := authBPayloads[0]
			if ojson.GetBytesNoCopy(authBPayload, "previous_response_id").Exists() || len(ojson.GetBytesNoCopy(authBPayload, "input").Array()) != 3 {
				t.Fatalf("auth-b did not receive full replay: %s", authBPayload)
			}
		})
	}
}

func TestShouldReplayResponsesWebsocketPinnedAuthFailure(t *testing.T) {
	cases := []struct {
		name string
		err  *interfaces.ErrorMessage
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "unauthorized", err: &interfaces.ErrorMessage{StatusCode: http.StatusUnauthorized}, want: true},
		{name: "rate limit", err: &interfaces.ErrorMessage{StatusCode: http.StatusTooManyRequests}, want: true},
		{name: "forbidden", err: &interfaces.ErrorMessage{StatusCode: http.StatusForbidden}, want: false},
		{name: "service unavailable", err: &interfaces.ErrorMessage{StatusCode: http.StatusServiceUnavailable}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldReplayResponsesWebsocketPinnedAuthFailure(tc.err); got != tc.want {
				t.Fatalf("shouldReplayResponsesWebsocketPinnedAuthFailure() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestShouldReleaseResponsesWebsocketPinnedAuth(t *testing.T) {
	cases := []struct {
		name string
		err  *interfaces.ErrorMessage
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "request timeout", err: &interfaces.ErrorMessage{StatusCode: http.StatusRequestTimeout, Error: fmt.Errorf("stream closed before response.completed")}, want: true},
		{name: "service unavailable", err: &interfaces.ErrorMessage{StatusCode: http.StatusServiceUnavailable, Error: fmt.Errorf("websocket bootstrap failed")}, want: true},
		{name: "bad request", err: &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: fmt.Errorf("invalid request")}, want: false},
		{name: "previous response missing", err: &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: errors.New(`{"error":{"code":"previous_response_not_found"}}`)}, want: true},
		{name: "empty stream", err: &interfaces.ErrorMessage{StatusCode: http.StatusInternalServerError, Error: fmt.Errorf("empty_stream: upstream stream closed before first payload")}, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldReleaseResponsesWebsocketPinnedAuth(tc.err); got != tc.want {
				t.Fatalf("shouldReleaseResponsesWebsocketPinnedAuth() = %v, want %v", got, tc.want)
			}
		})
	}
}

type websocketPinnedPrematureCloseExecutor struct {
	mu       sync.Mutex
	authIDs  []string
	calls    map[string]int
	payloads map[string][][]byte
}

func (e *websocketPinnedPrematureCloseExecutor) Identifier() string { return "xai" }

func (e *websocketPinnedPrematureCloseExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketPinnedPrematureCloseExecutor) ExecuteStream(_ context.Context, auth *coreauth.Auth, req coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	authID := ""
	if auth != nil {
		authID = auth.ID
	}

	e.mu.Lock()
	if e.calls == nil {
		e.calls = make(map[string]int)
	}
	if e.payloads == nil {
		e.payloads = make(map[string][][]byte)
	}
	e.authIDs = append(e.authIDs, authID)
	e.calls[authID]++
	call := e.calls[authID]
	e.payloads[authID] = append(e.payloads[authID], bytes.Clone(req.Payload))
	e.mu.Unlock()

	if authID == "auth-a" && call == 2 {
		chunks := make(chan coreexecutor.StreamChunk, 1)
		chunks <- coreexecutor.StreamChunk{Payload: []byte(`{"type":"response.output_item.added","item":{"id":"partial-1","type":"message"}}`)}
		close(chunks)
		return &coreexecutor.StreamResult{Chunks: chunks}, nil
	}

	chunks := make(chan coreexecutor.StreamChunk, 1)
	chunks <- coreexecutor.StreamChunk{Payload: []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp-%s-%d","output":[{"type":"message","id":"out-%s-%d"}]}}`, authID, call, authID, call))}
	close(chunks)
	return &coreexecutor.StreamResult{Chunks: chunks}, nil
}

func (e *websocketPinnedPrematureCloseExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *websocketPinnedPrematureCloseExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (e *websocketPinnedPrematureCloseExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func (e *websocketPinnedPrematureCloseExecutor) AuthIDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.authIDs...)
}

func (e *websocketPinnedPrematureCloseExecutor) Payloads(authID string) [][]byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	src := e.payloads[authID]
	out := make([][]byte, len(src))
	for i := range src {
		out[i] = bytes.Clone(src[i])
	}
	return out
}

func TestResponsesWebsocketReleasesPinnedAuthAfterStreamClosed408(t *testing.T) {
	gin.SetMode(gin.TestMode)

	selector := &orderedWebsocketSelector{order: []string{"auth-a", "auth-b"}}
	executor := &websocketPinnedPrematureCloseExecutor{}
	manager := coreauth.NewManager(nil, selector, nil)
	manager.RegisterExecutor(executor)

	authA := &coreauth.Auth{
		ID:         "auth-a",
		Provider:   executor.Identifier(),
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), authA); err != nil {
		t.Fatalf("Register auth A: %v", err)
	}
	authB := &coreauth.Auth{
		ID:         "auth-b",
		Provider:   executor.Identifier(),
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), authB); err != nil {
		t.Fatalf("Register auth B: %v", err)
	}

	registry.GetGlobalRegistry().RegisterClient(authA.ID, authA.Provider, []*registry.ModelInfo{{ID: "stream-model"}})
	registry.GetGlobalRegistry().RegisterClient(authB.ID, authB.Provider, []*registry.ModelInfo{{ID: "stream-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(authA.ID)
		registry.GetGlobalRegistry().UnregisterClient(authB.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	firstRequest := `{"type":"response.create","model":"stream-model","input":[{"type":"message","id":"msg-1"}]}`
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(firstRequest)); errWrite != nil {
		t.Fatalf("write first websocket message: %v", errWrite)
	}
	if _, payload, errRead := conn.ReadMessage(); errRead != nil || ojson.GetBytesNoCopy(payload, "type").String() != wsEventTypeCompleted {
		t.Fatalf("first websocket response = %s, err=%v", payload, errRead)
	}

	secondRequest := `{"type":"response.create","previous_response_id":"resp-auth-a-1","input":[{"type":"message","id":"msg-2"}]}`
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(secondRequest)); errWrite != nil {
		t.Fatalf("write second websocket message: %v", errWrite)
	}
	for {
		_, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			break
		}
		if ojson.GetBytesNoCopy(payload, "type").String() == wsEventTypeError {
			t.Fatalf("stream transport failure was exposed to the client: %s", payload)
		}
	}
	if got := executor.AuthIDs(); len(got) != 2 || got[0] != "auth-a" || got[1] != "auth-a" {
		t.Fatalf("selected auth IDs before replay = %v, want [auth-a auth-a]", got)
	}

	replayConn, _, errDialReplay := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDialReplay != nil {
		t.Fatalf("dial replay websocket: %v", errDialReplay)
	}
	defer func() { _ = replayConn.Close() }()
	fullReplay := `{"type":"response.create","model":"stream-model","input":[{"type":"message","id":"msg-1"},{"type":"message","id":"out-auth-a-1"},{"type":"message","id":"msg-2"}]}`
	if errWrite := replayConn.WriteMessage(websocket.TextMessage, []byte(fullReplay)); errWrite != nil {
		t.Fatalf("write full replay: %v", errWrite)
	}
	if _, replayResponse, errReadReplay := replayConn.ReadMessage(); errReadReplay != nil || ojson.GetBytesNoCopy(replayResponse, "type").String() != wsEventTypeCompleted {
		t.Fatalf("full replay response = %s, err=%v", replayResponse, errReadReplay)
	}
	authIDs := executor.AuthIDs()
	if len(authIDs) != 3 || authIDs[0] != "auth-a" || authIDs[1] != "auth-a" {
		t.Fatalf("selected auth IDs after replay = %v, want auth-a for the first two turns", authIDs)
	}
	replayAuthID := authIDs[2]
	replayPayloads := executor.Payloads(replayAuthID)
	replayPayload := replayPayloads[len(replayPayloads)-1]
	if ojson.GetBytesNoCopy(replayPayload, "previous_response_id").Exists() || len(ojson.GetBytesNoCopy(replayPayload, "input").Array()) != 3 {
		t.Fatalf("replay auth %s did not receive full replay: %s", replayAuthID, replayPayload)
	}
}

func TestNormalizeResponsesWebsocketRequestTreatsTranscriptReplacementAsReset(t *testing.T) {
	last := []byte(`{"model":"test-model","input":[
		{"type":"message","id":"msg-1"},
		{"type":"function_call","id":"fc-1","call_id":"call-1","name":"lookup","arguments":"{}"},
		{"type":"function_call_output","call_id":"call-1","output":"old"}
	]}`)
	completed := []byte(`[{"type":"message","id":"assistant-1","role":"assistant"}]`)
	for _, tc := range []struct{ name, input string }{
		{"function", `[{"type":"function_call","call_id":"call-1","name":"tool","arguments":"{}"},{"type":"message","id":"msg-2"}]`},
		{"custom", `[{"type":"custom_tool_call","call_id":"call-1","name":"apply_patch","input":"patch"},{"type":"custom_tool_call_output","call_id":"call-1","output":"ok"},{"type":"message","id":"msg-2"}]`},
		{"local shell", `[{"type":"local_shell_call","call_id":"call-1","action":{"type":"exec","command":["pwd"]}},{"type":"function_call_output","call_id":"call-1","output":"/tmp"}]`},
		{"client search", `[{"type":"tool_search_call","execution":"client","call_id":"call-1","arguments":{"query":"shell"}},{"type":"tool_search_output","execution":"client","call_id":"call-1","status":"completed","tools":[]}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(`{"type":"response.create","input":` + tc.input + `}`)
			got, errMsg := normalizeResponsesWebsocketRequest(raw, last, completed, true)
			if errMsg != nil {
				t.Fatal(errMsg.Error)
			}
			assertJSONSemanticallyEqual(t, got, `{"model":"test-model","stream":true,"input":`+tc.input+`}`)
		})
	}
}

func TestNormalizeResponsesWebsocketRequestDoesNotTreatDeveloperMessageAsReplacement(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[{"type":"message","id":"msg-1"}]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","id":"assistant-1","role":"assistant"}
	]`)
	raw := []byte(`{"type":"response.create","input":[{"type":"message","id":"dev-1","role":"developer"},{"type":"message","id":"msg-2"}]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	items := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(items) != 4 {
		t.Fatalf("merged input len = %d, want 4: %s", len(items), normalized)
	}
	if items[0].Get("id").String() != "msg-1" ||
		items[1].Get("id").String() != "assistant-1" ||
		items[2].Get("id").String() != "dev-1" ||
		items[3].Get("id").String() != "msg-2" {
		t.Fatalf("developer follow-up should preserve merge behavior: %s", normalized)
	}
}

func TestNormalizeResponsesWebsocketRequestScopesToolCallsByOutputType(t *testing.T) {
	const (
		function = `{"type":"function_call","id":"fc-1","call_id":"shared","name":"lookup","arguments":"{}"}`
		result   = `{"type":"function_call_output","call_id":"shared","output":"found"}`
		custom   = `{"type":"custom_tool_call","id":"ctc-1","call_id":"shared","name":"apply_patch","input":"patch"}`
		applied  = `{"type":"custom_tool_call_output","call_id":"shared","output":"applied"}`
		message  = `{"type":"message","id":"msg-2","role":"user","content":"new"}`
	)
	items := func(values ...string) string { return "[" + strings.Join(values, ",") + "]" }
	history := items(function, result, custom, applied)
	duplicates := items(
		`{"type":"function_call","id":"fc-2","call_id":"shared","name":"lookup","arguments":"{}"}`,
		`{"type":"custom_tool_call","id":"ctc-2","call_id":"shared","name":"apply_patch","input":"patch"}`,
	)
	for _, tc := range []struct{ name, previous, completed, next, want string }{
		{"replay both kinds", items(function, result), items(custom), applied, history},
		{"prior function result leaves custom call pending", items(function, result), items(custom), message, items(message)},
		{"deduplicate within each kind", history, duplicates, message, items(function, result, custom, applied, message)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			last := []byte(`{"model":"test-model","input":` + tc.previous + `}`)
			request := []byte(`{"type":"response.create","input":[` + tc.next + `]}`)
			got, errMsg := normalizeResponsesWebsocketRequest(request, last, []byte(tc.completed), true)
			if errMsg != nil {
				t.Fatal(errMsg.Error)
			}
			assertJSONSemanticallyEqual(t, []byte(ojson.GetBytesNoCopy(got, "input").Raw), tc.want)
		})
	}
}

func TestNormalizeResponsesWebsocketRequestDropsDuplicateInputItemsByID(t *testing.T) {
	lastRequest := []byte(`{"model":"test-model","stream":true,"input":[{"type":"message","id":"msg-1","role":"user"}]}`)
	lastResponseOutput := []byte(`[
		{"type":"function_call","id":"fc-1","call_id":"call-1","name":"tool"}
	]`)
	raw := []byte(`{"type":"response.create","previous_response_id":"resp-1","input":[{"type":"function_call","id":"fc-1","call_id":"call-2","name":"tool"},{"type":"function_call_output","id":"tool-out-1","call_id":"call-2"}]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}

	items := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(items) != 3 {
		t.Fatalf("merged input len = %d, want 3: %s", len(items), normalized)
	}
	if items[0].Get("id").String() != "msg-1" ||
		items[1].Get("id").String() != "fc-1" ||
		items[1].Get("call_id").String() != "call-2" ||
		items[2].Get("id").String() != "tool-out-1" {
		t.Fatalf("unexpected merged input order: %s", normalized)
	}
}

func TestResponsesWebsocketReplacementKeepsPairedTools(t *testing.T) {
	const (
		callA            = `{"type":"function_call","id":"shared","call_id":"a","name":"lookup","arguments":"{}"}`
		callB            = `{"type":"function_call","id":"shared","call_id":"b","name":"lookup","arguments":"{}"}`
		customA          = `{"type":"custom_tool_call","id":"shared","call_id":"a","name":"apply_patch","input":"patch"}`
		customB          = `{"type":"custom_tool_call","id":"shared","call_id":"b","name":"apply_patch","input":"patch"}`
		outA             = `{"type":"function_call_output","id":"out-a","call_id":"a","output":"ok"}`
		outB             = `{"type":"function_call_output","id":"out-b","call_id":"b","output":"ok"}`
		customOutA       = `{"type":"custom_tool_call_output","id":"out-a","call_id":"a","output":"ok"}`
		customOutB       = `{"type":"custom_tool_call_output","id":"out-b","call_id":"b","output":"ok"}`
		sharedOutA       = `{"type":"function_call_output","id":"shared","call_id":"a","output":"ok"}`
		search           = `{"type":"tool_search_call","execution":"client","id":"shared","call_id":"a","arguments":{"query":"shell"}}`
		searchOut        = `{"type":"tool_search_output","execution":"client","id":"shared","call_id":"a","status":"completed","tools":[]}`
		callAWithoutID   = `{"type":"function_call","call_id":"a","name":"lookup","arguments":"{}"}`
		customAWithoutID = `{"type":"custom_tool_call","call_id":"a","name":"apply_patch","input":"patch"}`
	)
	request := func(items ...string) string {
		return `{"input":[` + strings.Join(items, ",") + `]}`
	}
	for _, tc := range []struct {
		name  string
		input string
		want  string
	}{
		{"first call referenced", request(callA, callB, outA), request(callA, outA)},
		{"second call referenced", request(customA, customB, customOutB), request(customB, customOutB)},
		{"both calls referenced", request(callA, outA, callB, outB), request(callAWithoutID, outA, callB, outB)},
		{"both custom calls referenced", request(customA, customOutA, customB, customOutB), request(customAWithoutID, customOutA, customB, customOutB)},
		{"shared item and call IDs across kinds", request(callA, outA, customA, customOutA),
			request(callAWithoutID, `{"type":"function_call_output","call_id":"a","output":"ok"}`, customA, customOutA)},
		{"call and output share id", request(callA, sharedOutA), request(callAWithoutID, sharedOutA)},
		{"search call and output share id", request(search, searchOut),
			request(`{"type":"tool_search_call","execution":"client","call_id":"a","arguments":{"query":"shell"}}`, searchOut)},
		{"output and next call share id", request(callAWithoutID, sharedOutA, customB, customOutB),
			request(callAWithoutID, `{"type":"function_call_output","call_id":"a","output":"ok"}`, customB, customOutB)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cache responsesWebsocketToolCache
			got, _ := cache.prepareFallbackTurn([]byte(tc.input), true)
			assertJSONSemanticallyEqual(t, got, tc.want)
		})
	}
}

func TestResponsesWebsocketCompactionResetsTurnStateOnTranscriptReplacement(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
	}{
		{"function call starts fresh", `[{"type":"function_call","id":"fc-compact","call_id":"call-1","name":"tool","arguments":"{}"},{"type":"message","id":"msg-2"}]`},
		{"custom pair reuses call ID", `[{"type":"custom_tool_call","id":"ctc-compact","call_id":"call-1","name":"apply_patch","input":"patch"},{"type":"custom_tool_call_output","id":"tool-out-compact","call_id":"call-1","output":"applied"},{"type":"message","id":"msg-2"}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gin.SetMode(gin.TestMode)

			executor := &websocketCompactionCaptureExecutor{}
			executor.responses = [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp-1","output":[{"type":"function_call","id":"fc-1","call_id":"call-1","name":"tool","arguments":"{}"}]}}`),
			}
			manager := coreauth.NewManager(nil, nil, nil)
			manager.RegisterExecutor(executor)
			auth := &coreauth.Auth{ID: "auth-sse", Provider: executor.Identifier(), Status: coreauth.StatusActive}
			if _, err := manager.Register(context.Background(), auth); err != nil {
				t.Fatalf("Register auth: %v", err)
			}
			registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
			t.Cleanup(func() {
				registry.GetGlobalRegistry().UnregisterClient(auth.ID)
			})

			base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
			h := NewOpenAIResponsesAPIHandler(base)
			router := gin.New()
			router.GET("/v1/responses/ws", h.ResponsesWebsocket)
			router.POST("/v1/responses/compact", h.Compact)

			server := httptest.NewServer(router)
			defer server.Close()

			sessionID := t.Name()
			threadID := "thread-" + t.Name()
			wsHeaders := http.Header{}
			wsHeaders.Set("X-Client-Request-Id", threadID)
			wsHeaders.Set("Session-Id", sessionID)
			wsHeaders.Set("Thread-Id", threadID)
			wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
			conn, _, err := websocket.DefaultDialer.Dial(wsURL, wsHeaders)
			if err != nil {
				t.Fatalf("dial websocket: %v", err)
			}
			defer func() {
				if errClose := conn.Close(); errClose != nil {
					t.Fatalf("close websocket: %v", errClose)
				}
			}()

			send := func(request string) {
				t.Helper()
				if err := conn.WriteMessage(websocket.TextMessage, []byte(request)); err != nil {
					t.Fatal(err)
				}
				_, payload, errRead := readResponsesWebsocketTestMessage(t, conn)
				if errRead != nil {
					t.Fatal(errRead)
				}
				if got := ojson.GetBytesNoCopy(payload, "type").String(); got != wsEventTypeCompleted {
					t.Fatalf("response type = %s, want %s", got, wsEventTypeCompleted)
				}
			}

			send(`{"type":"response.create","model":"test-model","input":[{"type":"message","id":"msg-1"}]}`)
			send(`{"type":"response.create","input":[{"type":"function_call_output","call_id":"call-1","id":"tool-out-1","output":"old result"}]}`)

			compactReq, errReq := http.NewRequest(
				http.MethodPost,
				server.URL+"/v1/responses/compact",
				strings.NewReader(`{"model":"test-model","input":[{"type":"message","id":"summary-1"}]}`),
			)
			if errReq != nil {
				t.Fatalf("create compact request: %v", errReq)
			}
			compactReq.Header.Set("Content-Type", "application/json")
			compactReq.Header.Set("Session-Id", sessionID)
			compactReq.Header.Set("Thread-Id", threadID)
			compactResp, errPost := server.Client().Do(compactReq)
			if errPost != nil {
				t.Fatalf("compact request failed: %v", errPost)
			}
			if errClose := compactResp.Body.Close(); errClose != nil {
				t.Fatalf("close compact response body: %v", errClose)
			}
			if compactResp.StatusCode != http.StatusOK {
				t.Fatalf("compact status = %d, want %d", compactResp.StatusCode, http.StatusOK)
			}

			// The replacement owns its tools, even when it reuses a pre-compact call ID.
			send(`{"type":"response.create","input":` + tc.input + `}`)
			executor.mu.Lock()
			defer executor.mu.Unlock()
			if executor.compactPayload == nil || len(executor.payloads) != 3 {
				t.Fatalf("compact captured = %t, stream requests = %d", executor.compactPayload != nil, len(executor.payloads))
			}
			if !slices.Equal(executor.dropReasons, []string{"compact_replay"}) {
				t.Fatalf("upstream drops = %v, want one compact_replay", executor.dropReasons)
			}
			before := ojson.GetBytesNoCopy(executor.payloads[1], "input")
			if before.Get("1.type").String() != "function_call" || before.Get("2.output").String() != "old result" {
				t.Fatalf("pre-compact transcript lost the function pair: %s", before.Raw)
			}
			after := ojson.GetBytesNoCopy(executor.payloads[2], "input")
			assertJSONSemanticallyEqual(t, []byte(after.Raw), tc.input)
		})
	}
}

func TestResponsesWebsocketMarkerlessFullTranscriptDropsUpstream(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketCompactionCaptureExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: "auth-markerless-compact", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Fatalf("close websocket: %v", errClose)
		}
	}()

	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"test-model","input":[{"type":"message","role":"user","id":"msg-1","content":"old prompt"}]}`)); errWrite != nil {
		t.Fatalf("write initial websocket message: %v", errWrite)
	}
	_, payload, errReadMessage := readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read initial websocket message: %v", errReadMessage)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("initial payload type = %s, want %s", got, wsEventTypeCompleted)
	}

	// A rejected frame can carry a compaction item without replacing the session.
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.replace","input":[{"type":"compaction_summary","summary":"unused"}]}`)); errWrite != nil {
		t.Fatalf("send unsupported frame: %v", errWrite)
	}
	_, rejected, errRead := readResponsesWebsocketTestMessage(t, conn)
	if errRead != nil || ojson.GetBytesNoCopy(rejected, "type").String() != "error" {
		t.Fatalf("expected an error frame, got %s (read error %v)", rejected, errRead)
	}

	markerlessCompact := fmt.Sprintf(
		`{"type":"response.create","input":[{"type":"message","role":"user","id":"summary-msg","content":[{"type":"input_text","text":%q}]},{"type":"message","role":"user","id":"msg-2","content":"question after compact"}]}`,
		codexLocalCompactionSummaryPrefix+"\ncompacted summary",
	)
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(markerlessCompact)); errWrite != nil {
		t.Fatalf("write markerless compact websocket message: %v", errWrite)
	}
	_, payload, errReadMessage = readResponsesWebsocketTestMessage(t, conn)
	if errReadMessage != nil {
		t.Fatalf("read markerless compact websocket message: %v", errReadMessage)
	}
	if got := ojson.GetBytes(payload, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("markerless compact payload type = %s, want %s", got, wsEventTypeCompleted)
	}

	executor.mu.Lock()
	defer executor.mu.Unlock()

	if len(executor.payloads) != 2 {
		t.Fatalf("stream payload count = %d, want 2", len(executor.payloads))
	}
	if !slices.Equal(executor.dropReasons, []string{"compact_replay"}) {
		t.Fatalf("upstream drops = %v, want one compact_replay", executor.dropReasons)
	}

	merged := executor.payloads[1]
	items := ojson.GetBytes(merged, "input").Array()
	if len(items) != 2 {
		t.Fatalf("markerless compact input len = %d, want compact replacement items without stale merge: %s", len(items), merged)
	}
	if items[0].Get("id").String() != "summary-msg" || items[1].Get("id").String() != "msg-2" {
		t.Fatalf("unexpected markerless compact input: %s", merged)
	}
}

func TestInputContainsFullTranscriptFalseForAssistantMessageOnly(t *testing.T) {
	input := ojson.Parse(`[
		{"type":"message","role":"user","content":"hello"},
		{"type":"message","role":"assistant","content":"hi there"}
	]`)
	if inputContainsFullTranscript(input) {
		t.Fatal("assistant message alone must not be treated as full transcript")
	}
}

func TestInputContainsFullTranscriptDetectsCompactionReplayItem(t *testing.T) {
	for _, typ := range []string{"compaction", "compaction_summary", "context_compaction"} {
		input := ojson.Parse(`[{"type":"message","role":"user","content":"hello"},{"type":"` + typ + `","encrypted_content":"summary"}]`)
		if !inputContainsFullTranscript(input) {
			t.Fatalf("expected full transcript for type=%s", typ)
		}
	}
}

func TestInputContainsFullTranscriptFalseForCompactionTriggerOnly(t *testing.T) {
	input := ojson.Parse(`[{"type":"compaction_trigger"}]`)
	if inputContainsFullTranscript(input) {
		t.Fatal("compaction_trigger alone must not be treated as full transcript")
	}
}

func TestInputContainsFullTranscriptFalseForIncremental(t *testing.T) {
	// Normal incremental turns: user messages or function_call_output only.
	for _, raw := range []string{
		`[{"type":"function_call_output","call_id":"call-1","output":"result"}]`,
		`[{"type":"message","role":"user","content":"next question"}]`,
		`[]`,
	} {
		if inputContainsFullTranscript(ojson.Parse(raw)) {
			t.Fatalf("incremental input must not be detected as full transcript: %s", raw)
		}
	}
}

func TestResponsesWebsocketTurnStateMetadataPayloadIsScopedAndDeduplicated(t *testing.T) {
	headers := http.Header{}
	headers.Set(wsTurnStateHeader, "state-1")
	headers.Set("Set-Cookie", "secret=value")
	payload := responsesWebsocketTurnStateMetadataPayload(headers, nil, []byte(`{"type":"response.created"}`))
	if got := ojson.GetBytes(payload, "type").String(); got != "response.metadata" {
		t.Fatalf("metadata type = %q, want response.metadata: %s", got, payload)
	}
	metadataHeaders := ojson.GetBytes(payload, "headers").Map()
	if len(metadataHeaders) != 1 || metadataHeaders[wsTurnStateHeader].String() != "state-1" {
		t.Fatalf("metadata headers = %v, want only turn-state: %s", metadataHeaders, payload)
	}
	for _, event := range []string{
		`{"type":"response.metadata","headers":{"x-codex-turn-state":"state-1"}}`,
		`{"type":"response.metadata","headers":{"X-Codex-Turn-State":"state-1"}}`,
		`{"type":"response.metadata","headers":{"x-codex-turn-state":["state-1","state-2"]}}`,
	} {
		matching := []byte(event)
		if duplicate := responsesWebsocketTurnStateMetadataPayload(headers, nil, matching); len(duplicate) != 0 {
			t.Errorf("duplicated incoming turn state for %s", event)
		}
		if duplicate := responsesWebsocketTurnStateMetadataPayload(headers, [][]byte{matching}, []byte(`{"type":"response.created"}`)); len(duplicate) != 0 {
			t.Errorf("duplicated buffered turn state for %s", event)
		}
	}
	different := []byte(`{"type":"response.metadata","headers":{"x-codex-turn-state":["state-2","state-1"]}}`)
	if got := responsesWebsocketTurnStateMetadataPayload(headers, nil, different); len(got) == 0 {
		t.Fatal("handshake state must precede a different first metadata value")
	}
	if got := responsesWebsocketTurnStateMetadataPayload(headers, [][]byte{different}, payload); len(got) == 0 {
		t.Fatal("Codex keeps the first state even when a later frame matches the handshake")
	}
}

func TestResponsesWebsocketPreviousResponseReplayUsesStructuredErrorCode(t *testing.T) {
	for _, tc := range []struct {
		name         string
		body         string
		wantRecovery bool
	}{
		{"explicit prompt error", `{"error":{"code":"invalid_prompt","message":"previous response with id 'resp-1' not found"}}`, false},
		{"quoted code", `{"error":{"code":"invalid_prompt","message":"input mentioned previous_response_not_found"}}`, false},
		{"quoted legacy message", `{"error":{"code":"invalid_prompt","message":"No response found for previous_response_id resp_123"}}`, false},
		{"previous response code", `{"error":{"code":"previous_response_not_found","message":"previous response missing"}}`, true},
		{"legacy message", `{"error":{"type":"invalid_request_error","message":"No response found for previous_response_id resp_123"}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errMsg := &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: errors.New(tc.body)}
			if got := shouldRetryResponsesWebsocketTranscriptReplay(errMsg); got != tc.wantRecovery {
				t.Fatalf("transcript replay = %v, want %v", got, tc.wantRecovery)
			}
			if got := shouldReleaseResponsesWebsocketPinnedAuth(errMsg); got != tc.wantRecovery {
				t.Fatalf("release pinned auth = %v, want %v", got, tc.wantRecovery)
			}
		})
	}
}

func TestResponsesWebsocketManagedTurnRecovery(t *testing.T) {
	for _, tc := range []struct {
		code        string
		fullContext bool
		status      int
	}{
		{"previous_response_not_found", true, http.StatusConflict},
		{"upstream_websocket_lost", false, http.StatusBadGateway},
	} {
		t.Run(tc.code, func(t *testing.T) {
			cause := &coreexecutor.UpstreamWebsocketTurnError{FullContextRequired: tc.fullContext, EventID: "failed-turn"}
			if shouldReleaseResponsesWebsocketPinnedAuth(&interfaces.ErrorMessage{StatusCode: tc.status, Error: cause}) {
				t.Fatal("a turn error must preserve the pinned credential")
			}
			executor := &websocketCanonicalRollbackExecutor{failErr: cause}
			conn := newResponsesWebsocketReplayTestConn(t, executor)
			root := `{"type":"response.create","model":"test-model","input":[]}`
			sendResponsesWebsocketTestRequest(t, conn, root)
			if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","event_id":"failed-turn","previous_response_id":"resp-1","input":[]}`)); err != nil {
				t.Fatal(err)
			}
			_, payload, err := readResponsesWebsocketTestMessage(t, conn)
			if err != nil {
				t.Fatal(err)
			}
			event := ojson.ParseBytes(payload)
			if event.Get("status").Int() != int64(tc.status) || event.Get("error.code").String() != tc.code || event.Get("error.event_id").String() != cause.EventID {
				t.Fatalf("unexpected turn error: %s", payload)
			}
			sendResponsesWebsocketTestRequest(t, conn, root)
			if got := len(executor.Payloads()); got != 3 {
				t.Fatalf("upstream saw %d requests for three client turns", got)
			}
		})
	}
}

func TestResponsesWebsocketConnectionLimitTriggersTranscriptReplay(t *testing.T) {
	errMsg := &interfaces.ErrorMessage{
		StatusCode: http.StatusTooManyRequests,
		Error:      errors.New(`{"error":{"code":"websocket_connection_limit_reached","message":"too many websockets"}}`),
	}
	if !shouldRetryResponsesWebsocketTranscriptReplay(errMsg) {
		t.Fatal("websocket connection limit must trigger transcript replay")
	}

	errMsg = &interfaces.ErrorMessage{
		StatusCode: http.StatusTooManyRequests,
		Error:      errors.New(`{"error":{"code":"rate_limit_exceeded","message":"too many requests"}}`),
	}
	if shouldRetryResponsesWebsocketTranscriptReplay(errMsg) {
		t.Fatal("ordinary rate limit must not trigger transcript replay")
	}
}

func TestResponsesWebsocketErrorPayloadPreservesStructuredCodeForReplay(t *testing.T) {
	payload := []byte(`{"type":"response.failed","response":{"error":{"code":"invalid_prompt","message":"previous response with id 'resp-1' not found"}}}`)
	errMsg := responsesWebsocketErrorMessageFromPayload(payload)
	if shouldRetryResponsesWebsocketTranscriptReplay(errMsg) {
		t.Fatal("response.failed with non-previous-response code must not trigger transcript replay")
	}

	payload = []byte(`{"type":"response.failed","response":{"error":{"code":"previous_response_not_found","message":"previous response missing"}}}`)
	errMsg = responsesWebsocketErrorMessageFromPayload(payload)
	if !shouldRetryResponsesWebsocketTranscriptReplay(errMsg) {
		t.Fatal("response.failed with previous_response_not_found code must trigger transcript replay")
	}

	payload = []byte(`{"type":"error","status":400,"code":"invalid_prompt","message":"previous response with id 'resp-1' not found"}`)
	errMsg = responsesWebsocketErrorMessageFromPayload(payload)
	if shouldRetryResponsesWebsocketTranscriptReplay(errMsg) {
		t.Fatal("top-level non-previous-response code must not trigger transcript replay")
	}
}

func TestResponsesWebsocketResponseFailedInfersAuthStatuses(t *testing.T) {
	tests := []struct {
		name   string
		raw    string
		status int
	}{
		{
			name:   "rate limit",
			raw:    `{"type":"response.failed","response":{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"too many requests"}}}`,
			status: http.StatusTooManyRequests,
		},
		{
			name:   "model capacity",
			raw:    `{"type":"response.failed","response":{"error":{"code":"model_at_capacity","message":"busy"}}}`,
			status: http.StatusTooManyRequests,
		},
		{
			name:   "insufficient quota",
			raw:    `{"type":"response.failed","response":{"error":{"code":"insufficient_quota","message":"quota exceeded"}}}`,
			status: http.StatusTooManyRequests,
		},
		{
			name:   "usage not included",
			raw:    `{"type":"response.failed","response":{"error":{"code":"usage_not_included","message":"upgrade to Plus"}}}`,
			status: http.StatusTooManyRequests,
		},
		{
			name:   "authentication",
			raw:    `{"type":"response.failed","response":{"error":{"type":"authentication_error","message":"expired token"}}}`,
			status: http.StatusUnauthorized,
		},
		{
			name:   "permission",
			raw:    `{"type":"response.failed","response":{"error":{"type":"permission_error","message":"forbidden"}}}`,
			status: http.StatusForbidden,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errMsg := responsesWebsocketErrorMessageFromPayload([]byte(tt.raw))
			if errMsg.StatusCode != tt.status {
				t.Fatalf("status = %d, want %d", errMsg.StatusCode, tt.status)
			}
			if !shouldReleaseResponsesWebsocketPinnedAuth(errMsg) {
				t.Fatalf("status %d must release pinned auth", tt.status)
			}
		})
	}
}

func TestResponsesWebsocketResponseFailedInfersRequestStatus(t *testing.T) {
	for _, code := range []string{"invalid_prompt", "bio_policy", "cyber_policy", "misalignment_policy_violation", "budget_reached"} {
		t.Run(code, func(t *testing.T) {
			payload := []byte(fmt.Sprintf(`{"type":"response.failed","response":{"error":{"code":%q,"message":"request rejected"}}}`, code))
			errMsg := responsesWebsocketErrorMessageFromPayload(payload)
			if errMsg.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", errMsg.StatusCode, http.StatusBadRequest)
			}
			if shouldReleaseResponsesWebsocketPinnedAuth(errMsg) {
				t.Fatal("request error must retain pinned auth")
			}
			if shouldRetryResponsesWebsocketTranscriptReplay(errMsg) {
				t.Fatal("request error must terminate replay")
			}
			if got := errMsg.Error.Error(); got != string(payload) {
				t.Fatalf("error payload = %s, want %s", got, payload)
			}
		})
	}
}

func TestResponsesWebsocketResponseFailedDefaultsToBadGateway(t *testing.T) {
	payload := []byte(`{"type":"response.failed","response":{"error":{"code":"upstream_failure","message":"upstream failed"}}}`)
	errMsg := responsesWebsocketErrorMessageFromPayload(payload)
	if errMsg.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", errMsg.StatusCode, http.StatusBadGateway)
	}
}

func TestNormalizeSubsequentRequestCompactSkipsMerge(t *testing.T) {
	lastRequest := []byte(`{"model":"gpt-5.4","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-1","content":"original long prompt"},
		{"type":"message","role":"assistant","id":"msg-2","content":"original long response"},
		{"type":"function_call","id":"fc-1","call_id":"call-old","name":"bash","arguments":"{}"},
		{"type":"function_call_output","id":"fco-1","call_id":"call-old","output":"old result"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"msg-3","content":"another assistant reply"},
		{"type":"function_call","id":"fc-2","call_id":"call-stale","name":"read","arguments":"{}"}
	]`)

	// Remote compact response: user messages + compaction item, NO assistant message.
	// This is the primary compact scenario from Codex CLI.
	raw := []byte(`{"type":"response.create","input":[
		{"type":"message","role":"user","id":"msg-1c","content":"compacted user msg"},
		{"type":"compaction","encrypted_content":"conversation summary"}
	]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}

	input := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(input) != 2 {
		t.Fatalf("input len = %d, want 2 (compacted only); stale state was not skipped", len(input))
	}
	if input[0].Get("id").String() != "msg-1c" {
		t.Fatalf("input[0].id = %q, want %q", input[0].Get("id").String(), "msg-1c")
	}
	if input[1].Get("type").String() != "compaction" {
		t.Fatalf("input[1].type = %q, want %q", input[1].Get("type").String(), "compaction")
	}
}

func TestResponsesWebsocketPassthroughPreservesReasoningContinuation(t *testing.T) {
	for _, requestType := range []string{"response.create", "response.append"} {
		t.Run(requestType, func(t *testing.T) {
			raw := []byte(`{"type":"` + requestType + `","previous_response_id":"resp-1","input":[
				{"type":"reasoning","id":"reasoning-1","summary":[]},
				{"type":"function_call_output","id":"output-1","call_id":"old-call","output":"result"}
			]}`)

			normalized, errMsg := normalizeResponsesWebsocketPassthroughRequest(raw, "gpt-5.6-terra")
			if errMsg != nil {
				t.Fatalf("unexpected error: %v", errMsg.Error)
			}
			if got := ojson.GetBytesNoCopy(normalized, "previous_response_id").String(); got != "resp-1" {
				t.Fatalf("previous_response_id = %q, want resp-1; payload=%s", got, normalized)
			}
			input := ojson.GetBytesNoCopy(normalized, "input").Array()
			if len(input) != 2 || input[0].Get("id").String() != "reasoning-1" || input[1].Get("id").String() != "output-1" {
				t.Fatalf("incremental continuation was replaced or merged: %s", normalized)
			}
		})
	}
}

func TestResponsesWebsocketOutputCollectorRestoresCompletedOutput(t *testing.T) {
	var generic responsesWebsocketOutput
	codex := responsesWebsocketOutput{codexClient: true}
	for _, payload := range [][]byte{
		[]byte(`{"type":"response.output_item.done","output_index":1,"item":{"type":"message","id":"reply-1","role":"assistant"}}`),
		[]byte(`{"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"summary-1","summary":[]}}`),
		[]byte(`{"type":"response.output_item.done","item":{"type":"function_call","id":"call-1","call_id":"call-1","name":"exec","arguments":"{}"}}`),
	} {
		generic.addDone(payload, nil)
		codex.addDone(payload, nil)
	}
	completion := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[]}}`)
	snapshot, _ := generic.complete(completion, nil)
	assertJSONSemanticallyEqual(t, []byte(ojson.GetBytes(snapshot, "response.output.#.id").Raw), `["summary-1","reply-1","call-1"]`)
	_, replay := codex.complete(completion, nil)
	assertJSONSemanticallyEqual(t, []byte(ojson.GetBytes(replay, "#.id").Raw), `["reply-1","summary-1","call-1"]`)
}

func TestNormalizeSubsequentRequestContextCompactionSkipsMergeAndPreviousResponseID(t *testing.T) {
	lastRequest := []byte(`{"model":"gpt-5.4","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-1","content":"original long prompt"},
		{"type":"message","role":"assistant","id":"msg-2","content":"original long response"},
		{"type":"function_call","id":"fc-1","call_id":"call-old","name":"bash","arguments":"{}"},
		{"type":"function_call_output","id":"fco-1","call_id":"call-old","output":"old result"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"msg-3","content":"another assistant reply"},
		{"type":"function_call","id":"fc-2","call_id":"call-stale","name":"read","arguments":"{}"}
	]`)

	raw := []byte(`{"type":"response.create","previous_response_id":"resp-old","input":[
		{"type":"message","role":"user","id":"msg-1c","content":"compacted user msg"},
		{"type":"context_compaction","encrypted_content":"conversation summary"}
	]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	if ojson.GetBytes(normalized, "previous_response_id").Exists() {
		t.Fatalf("previous_response_id must be removed for compact transcript replacement: %s", normalized)
	}

	input := ojson.GetBytes(normalized, "input").Array()
	if len(input) != 2 {
		t.Fatalf("input len = %d, want 2 (compacted only); stale state was not skipped: %s", len(input), normalized)
	}
	if input[0].Get("id").String() != "msg-1c" {
		t.Fatalf("input[0].id = %q, want %q", input[0].Get("id").String(), "msg-1c")
	}
	if input[1].Get("type").String() != "context_compaction" {
		t.Fatalf("input[1].type = %q, want %q", input[1].Get("type").String(), "context_compaction")
	}
}

func TestNormalizeResponsesWebsocketRejectsUnsupportedCompactionReplay(t *testing.T) {
	lastRequest := []byte(`{"model":"gpt-5.4","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-1","content":"original long prompt"}
	]}`)
	raw := []byte(`{"type":"response.create","input":[
		{"type":"message","role":"user","id":"msg-1c","content":"compacted user msg"},
		{"type":"compaction","encrypted_content":"conversation summary"}
	]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, nil, false)
	if errMsg == nil || errMsg.StatusCode != http.StatusBadRequest || !strings.Contains(errMsg.Error.Error(), "does not support compacted transcript replay") {
		t.Fatalf("unsupported compact replay error = %#v", errMsg)
	}
	if len(normalized) != 0 {
		t.Fatalf("unsupported compact replay produced upstream payload: %s", normalized)
	}

	firstRequest, _ := ojson.SetBytes(raw, "model", "gpt-5.4")
	normalized, errMsg = normalizeResponsesWebsocketRequest(firstRequest, nil, nil, false)
	if errMsg == nil || errMsg.StatusCode != http.StatusBadRequest {
		t.Fatalf("first unsupported compact replay error = %#v", errMsg)
	}
	if len(normalized) != 0 {
		t.Fatalf("first unsupported compact replay produced upstream payload: %s", normalized)
	}
}

func TestNormalizeSubsequentRequestDropsConsumedCompactionTrigger(t *testing.T) {
	lastRequest := []byte(`{"model":"gpt-5.6-sol","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-old","content":"old prompt"}
	]}`)
	triggerRequest := []byte(`{"type":"response.create","previous_response_id":"resp-before-compact","input":[
		{"type":"message","role":"user","id":"msg-tool-output","content":"done"},
		{"type":"compaction_trigger"}
	]}`)

	trigger, errMsg := normalizeResponsesWebsocketRequest(triggerRequest, lastRequest, nil, false)
	if errMsg != nil {
		t.Fatalf("normalize trigger request: %v", errMsg.Error)
	}

	stateAfterTrigger := responsesWebsocketSnapshotWithoutCompactionTriggers(trigger)
	compactionOutput := []byte(`[
		{"type":"compaction","id":"cmp-1","encrypted_content":"opaque"}
	]`)
	for _, tc := range []struct {
		request string
		wantIDs []string
	}{
		{`{"type":"response.append","input":[{"type":"message","id":"msg-next"}]}`,
			[]string{"msg-old", "msg-tool-output", "cmp-1", "msg-next"}},
		{`{"type":"response.create","input":[{"type":"compaction","id":"cmp-1","encrypted_content":"opaque"},{"type":"message","id":"msg-next"}]}`,
			[]string{"cmp-1", "msg-next"}},
	} {
		replay, errMsg := normalizeResponsesWebsocketRequest([]byte(tc.request), stateAfterTrigger, compactionOutput, true)
		if errMsg != nil {
			t.Fatalf("normalize compact replay: %v", errMsg.Error)
		}
		var ids []string
		for _, item := range ojson.GetBytesNoCopy(replay, "input").Array() {
			ids = append(ids, item.Get("id").String())
		}
		if !slices.Equal(ids, tc.wantIDs) {
			t.Errorf("replay ids = %q, want %q: %s", ids, tc.wantIDs, replay)
		}
	}
}

func TestNormalizeSubsequentRequestResponsesLiteFullCreateReplacesTranscript(t *testing.T) {
	lastRequest := []byte(`{"model":"gpt-5.6-sol","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-old","content":"old branch"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"out-old","content":"old response"}
	]`)
	raw := []byte(`{
		"type":"response.create",
		"model":"gpt-5.6-sol",
		"input":[
			{"type":"additional_tools","role":"developer","tools":[]},
			{"type":"message","role":"user","id":"msg-new","content":"edited branch"}
		],
		"tool_choice":"auto",
		"parallel_tool_calls":false,
		"store":false,
		"stream":true,
		"include":[],
		"client_metadata":{
			"x-codex-installation-id":"install-1",
			"x-codex-window-id":"thread-1:1",
			"ws_request_header_x_openai_internal_codex_responses_lite":"true"
		}
	}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}
	input := ojson.GetBytes(normalized, "input").Array()
	if len(input) != 2 {
		t.Fatalf("input len = %d, want 2 responses-lite replacement items: %s", len(input), normalized)
	}
	if input[0].Get("type").String() != "additional_tools" || input[1].Get("id").String() != "msg-new" {
		t.Fatalf("unexpected responses-lite replacement input: %s", normalized)
	}
}

func TestNormalizeSubsequentRequestIncrementalInputStillMerges(t *testing.T) {
	// Normal incremental flow: user sends function_call_output (no assistant message).
	lastRequest := []byte(`{"model":"gpt-5.4","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-1","content":"hello"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"msg-2","content":"let me check"},
		{"type":"function_call","id":"fc-1","call_id":"call-1","name":"bash","arguments":"{}"}
	]`)
	raw := []byte(`{"type":"response.create","input":[
		{"type":"function_call_output","call_id":"call-1","id":"fco-1","output":"done"}
	]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}

	input := ojson.GetBytesNoCopy(normalized, "input").Array()

	// Should be merged: msg-1 + msg-2 + fc-1 + fco-1 = 4 items
	if len(input) != 4 {
		t.Fatalf("input len = %d, want 4 (merged)", len(input))
	}
	wantIDs := []string{"msg-1", "msg-2", "fc-1", "fco-1"}
	for i, want := range wantIDs {
		got := input[i].Get("id").String()
		if got != want {
			t.Fatalf("input[%d].id = %q, want %q", i, got, want)
		}
	}
}

func TestNormalizeSubsequentRequestAssistantInputTriggersTranscriptReplacement(t *testing.T) {
	lastRequest := []byte(`{"model":"gpt-5.4","stream":true,"input":[
		{"type":"message","role":"user","id":"msg-1","content":"hello"}
	]}`)
	lastResponseOutput := []byte(`[
		{"type":"message","role":"assistant","id":"msg-2","content":"prior assistant"},
		{"type":"function_call","id":"fc-1","call_id":"call-1","name":"bash","arguments":"{}"}
	]`)
	raw := []byte(`{"type":"response.append","input":[
		{"type":"message","role":"assistant","id":"msg-3","content":"patched assistant turn"}
	]}`)

	normalized, errMsg := normalizeResponsesWebsocketRequest(raw, lastRequest, lastResponseOutput, true)
	if errMsg != nil {
		t.Fatalf("unexpected error: %v", errMsg.Error)
	}

	input := ojson.GetBytesNoCopy(normalized, "input").Array()
	if len(input) != 1 {
		t.Fatalf("input len = %d, want 1 (transcript replacement, not merge)", len(input))
	}
	if input[0].Get("id").String() != "msg-3" {
		t.Fatalf("input[0].id = %q, want %q", input[0].Get("id").String(), "msg-3")
	}
}

type websocketKeepAliveBootstrapExecutor struct {
	websocketCaptureExecutor
	started chan struct{}
	release chan struct{}
}

func (e *websocketKeepAliveBootstrapExecutor) ExecuteStream(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	close(e.started)
	select {
	case <-e.release:
		return e.websocketCaptureExecutor.ExecuteStream(ctx, auth, req, opts)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestResponsesWebsocketPingsBeforeUpstreamStreamIsReady(t *testing.T) {
	gin.SetMode(gin.TestMode)
	executor := &websocketKeepAliveBootstrapExecutor{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{ID: "auth-ws-keepalive", Provider: executor.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("register auth: %v", err)
	}
	const model = "ws-keepalive-test-model"
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })

	cfg := &sdkconfig.SDKConfig{Streaming: sdkconfig.StreamingConfig{KeepAliveSeconds: 1}}
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(cfg, manager))
	router := gin.New()
	router.GET("/v1/responses", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	pings := make(chan bool, 1)
	pong := conn.PingHandler()
	conn.SetPingHandler(func(payload string) error {
		started := false
		select {
		case <-executor.started:
			started = true
		default:
		}
		select {
		case pings <- started:
		default:
		}
		return pong(payload)
	})

	completed := make(chan error, 1)
	go func() {
		_, payload, errRead := conn.ReadMessage()
		if errRead == nil && ojson.GetBytesNoCopy(payload, "type").String() != wsEventTypeCompleted {
			errRead = fmt.Errorf("expected response.completed, got %s", payload)
		}
		completed <- errRead
	}()

	select {
	case <-pings:
	case errRead := <-completed:
		t.Fatalf("websocket ended before the first turn: %v", errRead)
	case <-time.After(5 * time.Second):
		t.Fatal("expected Ping after upgrade, before sending a turn")
	}
	if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"ws-keepalive-test-model","input":[]}`)); errWrite != nil {
		t.Fatalf("write websocket request: %v", errWrite)
	}
	deadline := time.After(5 * time.Second)
waitForBootstrapPing:
	for {
		select {
		case started := <-pings:
			if started {
				break waitForBootstrapPing
			}
		case errRead := <-completed:
			t.Fatalf("websocket ended before the upstream stream was released: %v", errRead)
		case <-deadline:
			t.Fatal("expected Ping while the upstream stream is blocked")
		}
	}

	close(executor.release)
	select {
	case errRead := <-completed:
		if errRead != nil {
			t.Fatalf("read completed response: %v", errRead)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("expected response.completed after releasing the upstream stream")
	}
}

func TestResponsesWebsocketWriterWritePing(t *testing.T) {
	// Nil writer check
	var nilWriter *responsesWebsocketWriter
	if err := nilWriter.writePing(); err == nil {
		t.Fatal("expected error on nil writer.writePing(), got nil")
	}

	// Active connection and closed writer checks
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()

		writer := newResponsesWebsocketWriter(conn)
		// A background Ping must skip rather than block behind an active data write.
		writer.writeMu.Lock()
		pingDone := make(chan error, 1)
		go func() { pingDone <- writer.writePing() }()
		select {
		case errPing := <-pingDone:
			writer.writeMu.Unlock()
			if errPing != nil {
				t.Errorf("writePing() while data write active = %v, want nil", errPing)
			}
		case <-time.After(time.Second):
			writer.writeMu.Unlock()
			<-pingDone
			t.Error("Ping waited for the data write mutex")
			return
		}

		if errPing := writer.writePing(); errPing != nil {
			t.Errorf("writePing() error = %v, want nil", errPing)
		}

		writer.closing.Store(true)
		if errPing := writer.writePing(); !errors.Is(errPing, websocket.ErrCloseSent) {
			t.Errorf("writePing() after closing = %v, want ErrCloseSent", errPing)
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	clientConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = clientConn.Close() }()

	pingReceived := make(chan struct{}, 1)
	clientConn.SetPingHandler(func(string) error {
		select {
		case pingReceived <- struct{}{}:
		default:
		}
		return nil
	})

	go func() {
		for {
			if _, _, errRead := clientConn.ReadMessage(); errRead != nil {
				return
			}
		}
	}()

	select {
	case <-pingReceived:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected ping from writer.writePing(), got none")
	}
}

type blockingWebsocketWriteConn struct {
	net.Conn
	blockWrites atomic.Bool
	writeBlock  chan struct{}
	resume      chan struct{}
	closed      chan struct{}
	closeOnce   sync.Once
}

func newBlockingWebsocketWriteConn(conn net.Conn) *blockingWebsocketWriteConn {
	return &blockingWebsocketWriteConn{
		Conn:       conn,
		writeBlock: make(chan struct{}, 1),
		resume:     make(chan struct{}),
		closed:     make(chan struct{}),
	}
}

func (c *blockingWebsocketWriteConn) Write(b []byte) (int, error) {
	if c.blockWrites.Load() {
		select {
		case c.writeBlock <- struct{}{}:
		default:
		}
		select {
		case <-c.closed:
			return 0, net.ErrClosed
		case <-c.resume:
		}
	}
	return c.Conn.Write(b)
}

func (c *blockingWebsocketWriteConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
	})
	return c.Conn.Close()
}

type hijackableWebsocketResponseWriter struct {
	header http.Header
	conn   net.Conn
}

func newHijackableWebsocketResponseWriter(conn net.Conn) *hijackableWebsocketResponseWriter {
	return &hijackableWebsocketResponseWriter{
		header: make(http.Header),
		conn:   conn,
	}
}

func (w *hijackableWebsocketResponseWriter) Header() http.Header         { return w.header }
func (w *hijackableWebsocketResponseWriter) Write(b []byte) (int, error) { return w.conn.Write(b) }
func (w *hijackableWebsocketResponseWriter) WriteHeader(int)             {}
func (w *hijackableWebsocketResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(bufio.NewReader(w.conn), bufio.NewWriter(w.conn)), nil
}

func TestResponsesWebsocketWriterCloseInterruptsBlockedPing(t *testing.T) {
	cases := []struct {
		name  string
		close func(*responsesWebsocketWriter) error
	}{
		{
			name: "closeForUpstreamError",
			close: func(w *responsesWebsocketWriter) error {
				matched, errClose := w.closeForUpstreamError(&websocket.CloseError{
					Code: websocket.CloseMessageTooBig,
					Text: "message too big",
				})
				if !matched && errClose == nil {
					return errors.New("message-too-big error did not match")
				}
				return errClose
			},
		},
		{
			name: "closeWithPayload",
			close: func(w *responsesWebsocketWriter) error {
				_, errClose := w.closeWithPayload([]byte(`{"type":"error","status":400}`))
				return errClose
			},
		},
		{
			name: "closeWithPayloadAndCloseFrame",
			close: func(w *responsesWebsocketWriter) error {
				_, errClose := w.closeWithPayloadAndCloseFrame([]byte(`{"type":"error","status":502}`), websocket.CloseTryAgainLater, "overloaded")
				return errClose
			},
		},
		{
			name: "closeWithCloseFrame",
			close: func(w *responsesWebsocketWriter) error {
				_, errClose := w.closeWithCloseFrame(websocket.CloseTryAgainLater, "overloaded")
				return errClose
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clientRaw, serverRaw := net.Pipe()
			defer func() { _ = clientRaw.Close() }()
			blockingServer := newBlockingWebsocketWriteConn(serverRaw)
			defer func() { _ = blockingServer.Close() }()

			serverConnCh := make(chan *websocket.Conn, 1)
			serverErrCh := make(chan error, 1)
			go func() {
				req, errReq := http.NewRequest(http.MethodGet, "http://example.com/v1/responses", nil)
				if errReq != nil {
					serverErrCh <- errReq
					return
				}
				req.Header.Set("Connection", "Upgrade")
				req.Header.Set("Upgrade", "websocket")
				req.Header.Set("Sec-WebSocket-Version", "13")
				req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
				rw := newHijackableWebsocketResponseWriter(blockingServer)
				conn, errUpgrade := responsesWebsocketUpgrader.Upgrade(rw, req, nil)
				if errUpgrade != nil {
					serverErrCh <- errUpgrade
					return
				}
				serverConnCh <- conn
			}()

			// Drain the HTTP 101 Switching Protocols response on the client side of the pipe.
			buf := make([]byte, 512)
			if _, errRead := clientRaw.Read(buf); errRead != nil {
				t.Fatalf("read upgrade response: %v", errRead)
			}

			var serverConn *websocket.Conn
			select {
			case serverConn = <-serverConnCh:
			case errUpgrade := <-serverErrCh:
				t.Fatalf("upgrade websocket: %v", errUpgrade)
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for websocket upgrade")
			}

			writer := newResponsesWebsocketWriter(serverConn)
			blockingServer.blockWrites.Store(true)

			pingDone := make(chan error, 1)
			go func() {
				pingDone <- writer.writePing()
			}()

			select {
			case <-blockingServer.writeBlock:
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for writePing to enter blocked network write")
			}

			closeDone := make(chan error, 1)
			go func() {
				closeDone <- tc.close(writer)
			}()

			select {
			case errClose := <-closeDone:
				if errClose != nil {
					t.Fatalf("close returned error: %v", errClose)
				}
			case <-time.After(time.Second):
				t.Fatal("terminal close blocked behind stuck Ping write")
			}

			select {
			case errPing := <-pingDone:
				if !errors.Is(errPing, net.ErrClosed) {
					t.Fatalf("writePing error = %v, want net.ErrClosed", errPing)
				}
			case <-time.After(time.Second):
				t.Fatal("writePing did not exit after connection close")
			}
		})
	}
}

func TestResponsesWebsocketKeepAliveUpdatesInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		intervals := make(chan time.Duration, 1)
		queueResponsesWebsocketKeepAliveInterval(intervals, time.Second)
		queueResponsesWebsocketKeepAliveInterval(intervals, 20*time.Millisecond)

		pings := 0
		done := make(chan error, 1)
		go func() {
			done <- runResponsesWebsocketKeepAlive(ctx, intervals, func() bool { return true }, func() error {
				pings++
				return nil
			})
		}()

		synctest.Wait()
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		if pings != 1 {
			t.Fatalf("pings after replacing pending interval = %d, want 1", pings)
		}

		queueResponsesWebsocketKeepAliveInterval(intervals, 10*time.Millisecond)
		synctest.Wait()
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		if pings != 2 {
			t.Fatalf("pings after shortening interval = %d, want 2", pings)
		}

		queueResponsesWebsocketKeepAliveInterval(intervals, 0)
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		if pings != 2 {
			t.Fatalf("pings after disabling keepalive = %d, want 2", pings)
		}

		queueResponsesWebsocketKeepAliveInterval(intervals, 10*time.Millisecond)
		synctest.Wait()
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		if pings != 3 {
			t.Fatalf("pings after re-enabling keepalive = %d, want 3", pings)
		}

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("keepalive did not shut down cleanly: %v", err)
		}
	})
}

func TestForwardResponsesWebsocketPreservesPingFailureCause(t *testing.T) {
	requestCtx, cancelSocket := context.WithCancelCause(context.Background())
	cancelSocket(net.ErrClosed)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil).WithContext(requestCtx)

	var canceledWith error
	_, _, _, err := (*OpenAIResponsesAPIHandler)(nil).forwardResponsesWebsocket(
		c, nil, func(args ...interface{}) {
			canceledWith, _ = args[0].(error)
		}, nil, nil, nil, newInMemoryWebsocketTimelineLog(), "ping-write-failure",
	)
	if !errors.Is(err, net.ErrClosed) || !errors.Is(canceledWith, net.ErrClosed) {
		t.Fatalf("forward error = %v, cancellation cause = %v, want closed connection", err, canceledWith)
	}
}

func TestResponsesWebsocketKeepAliveCancelsOnPingFailure(t *testing.T) {
	serverErr := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if err != nil {
			serverErr <- err
			return
		}
		_ = conn.Close()

		ctx, cancel := context.WithCancelCause(r.Context())
		defer cancel(nil)
		intervals := make(chan time.Duration, 1)
		intervals <- 10 * time.Millisecond
		newResponsesWebsocketWriter(conn).keepAlive(ctx, cancel, intervals, func() bool { return true })
		serverErr <- context.Cause(ctx)
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	select {
	case errKeepAlive := <-serverErr:
		if !errors.Is(errKeepAlive, net.ErrClosed) {
			t.Fatalf("keepalive cancellation cause = %v, want closed connection", errKeepAlive)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out awaiting cancellation after Ping failed")
	}
}

type revocableWebsocketAccessProvider struct {
	revoked      atomic.Bool
	rotated      atomic.Bool
	deniedModel  string
	mu           sync.Mutex
	seenRequests []*http.Request
	seenBodies   [][]byte
}

func (*revocableWebsocketAccessProvider) Identifier() string { return "revocable-ws" }

func (p *revocableWebsocketAccessProvider) Authenticate(_ context.Context, r *http.Request) (*sdkaccess.Result, *sdkaccess.AuthError) {
	var body []byte
	if r != nil && r.Body != nil {
		body, _ = io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	if r != nil {
		cloned := r.Clone(r.Context())
		p.mu.Lock()
		p.seenRequests = append(p.seenRequests, cloned)
		p.seenBodies = append(p.seenBodies, bytes.Clone(body))
		p.mu.Unlock()
	}
	if r == nil || r.Header.Get("Authorization") != "Bearer key-1" {
		return nil, sdkaccess.NewNoCredentialsError()
	}
	if p.revoked.Load() {
		return nil, sdkaccess.NewDeniedError("key revoked", http.StatusForbidden)
	}
	if p.deniedModel != "" && strings.TrimSpace(ojson.GetBytesNoCopy(body, "model").String()) == p.deniedModel {
		return nil, sdkaccess.NewDeniedError("quota exhausted for model", http.StatusTooManyRequests)
	}
	principal := "key-1"
	if p.rotated.Load() {
		principal = "key-2"
	}
	return &sdkaccess.Result{Principal: principal, Provider: p.Identifier()}, nil
}

func TestResponsesWebsocketDuplexTurnAuthLeavesContextIdentity(t *testing.T) {
	access := sdkaccess.NewManager()
	access.SetProviders([]sdkaccess.Provider{&revocableWebsocketAccessProvider{}})
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	h.AccessManager = access

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodGet, "/ping", nil)
	c.Set("userApiKey", "other-request")
	c.Set("accessProvider", "other-provider")
	c.Set("accessMetadata", map[string]string{"source": "other"})
	turn := httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
	turn.Header.Set("Authorization", "Bearer key-1")

	principal, errAuth := h.authenticateResponsesWebsocketTurn(c, turn, []byte(`{"type":"response.create"}`), "gpt-5.5", false)
	if errAuth != nil {
		t.Fatalf("turn auth: %v", errAuth.Error)
	}
	if principal != "key-1" {
		t.Fatalf("principal = %q, want %q", principal, "key-1")
	}
	if got := c.GetString("userApiKey"); got != "other-request" {
		t.Fatalf("userApiKey = %q, want the context's own identity", got)
	}
	if got := c.GetString("accessProvider"); got != "other-provider" {
		t.Fatalf("accessProvider = %q, want the context's own provider", got)
	}
	if got, _ := c.Get("accessMetadata"); !maps.Equal(got.(map[string]string), map[string]string{"source": "other"}) {
		t.Fatalf("accessMetadata = %#v, want the context's own metadata", got)
	}
}

func TestResponsesWebsocketReauthorizesEachTurnAndKeepsSocketOpen(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketDirectCaptureExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-ws-reauth",
		Provider:   "codex",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{
		{ID: "test-model"},
		{ID: "quota-blocked-model"},
	})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	provider := &revocableWebsocketAccessProvider{deniedModel: "quota-blocked-model"}
	access := sdkaccess.NewManager()
	access.SetProviders([]sdkaccess.Provider{provider})

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	h.AccessManager = access
	router := gin.New()
	router.GET("/v1/responses", func(c *gin.Context) {
		if _, authErr := access.Authenticate(c.Request.Context(), c.Request); authErr != nil {
			c.AbortWithStatusJSON(authErr.HTTPStatusCode(), gin.H{"error": authErr.Message})
			return
		}
		c.Next()
	}, h.ResponsesWebsocket)

	server := httptest.NewServer(router)
	defer server.Close()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses"
	hdr := http.Header{
		"Authorization": []string{"Bearer key-1"},
		"X-Custom-Auth": []string{"preserve-me"},
	}
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))

	sendTurn := func(payload string) []byte {
		t.Helper()
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(payload)); errWrite != nil {
			t.Fatalf("write: %v", errWrite)
		}
		_, msg, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read: %v", errRead)
		}
		return msg
	}

	turn1Payload := `{"type":"response.create","model":"test-model","input":[{"type":"message","role":"user","content":"hi"}]}`
	msg1 := sendTurn(turn1Payload)
	if got := ojson.GetBytesNoCopy(msg1, "type").String(); got != "response.completed" {
		t.Fatalf("turn 1 type = %q, want response.completed (%s)", got, msg1)
	}

	// Deny the inherited model ("test-model") and send continuation turns with empty/whitespace model:
	// per-turn auth must resolve the inherited model and reject both turns.
	provider.deniedModel = "test-model"
	for _, rawContinuation := range []string{
		`{"type":"response.create","model":"","input":[{"type":"message","role":"user","content":"empty model"}]}`,
		`{"type":"response.create","model":"   ","input":[{"type":"message","role":"user","content":"blank model"}]}`,
		`{"type":"response.create","input":[{"type":"message","role":"user","content":"missing model"}]}`,
	} {
		msgDeniedInherited := sendTurn(rawContinuation)
		if got := ojson.GetBytesNoCopy(msgDeniedInherited, "type").String(); got != "error" {
			t.Fatalf("inherited model turn (%s) type = %q, want error (%s)", rawContinuation, got, msgDeniedInherited)
		}
		if got := int(ojson.GetBytesNoCopy(msgDeniedInherited, "status").Int()); got != http.StatusTooManyRequests {
			t.Fatalf("inherited model turn (%s) status = %d, want %d (%s)", rawContinuation, got, http.StatusTooManyRequests, msgDeniedInherited)
		}
		if got := len(executor.Payloads()); got != 1 {
			t.Fatalf("executor payloads after denied inherited model turn = %d, want 1", got)
		}
	}
	provider.deniedModel = "quota-blocked-model"

	provider.revoked.Store(true)
	if _, resp, errDial := websocket.DefaultDialer.Dial(wsURL, hdr); errDial == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("fresh handshake after revoke: err=%v resp=%v, want 403", errDial, resp)
	}

	// Revoked key on already open socket must fail with 403 error event and not execute.
	msg2 := sendTurn(turn1Payload)
	if got := ojson.GetBytesNoCopy(msg2, "type").String(); got != "error" {
		t.Fatalf("turn 2 after revoke type = %q, want error (%s)", got, msg2)
	}
	if got := int(ojson.GetBytesNoCopy(msg2, "status").Int()); got != http.StatusForbidden {
		t.Fatalf("turn 2 status = %d, want %d (%s)", got, http.StatusForbidden, msg2)
	}
	if got := ojson.GetBytesNoCopy(msg2, "error.message").String(); got != "key revoked" {
		t.Fatalf("turn 2 error.message = %q, want %q (%s)", got, "key revoked", msg2)
	}
	if got := len(executor.Payloads()); got != 1 {
		t.Fatalf("executor payloads after revoked turn = %d, want 1", got)
	}

	// Un-revoke key, then send a turn for a model denied with 429: must return 429 error event and keep socket open.
	provider.revoked.Store(false)
	msg3 := sendTurn(`{"type":"response.create","model":"quota-blocked-model","input":[{"type":"message","role":"user","content":"blocked"}]}`)
	if got := ojson.GetBytesNoCopy(msg3, "type").String(); got != "error" {
		t.Fatalf("turn 3 model-denied type = %q, want error (%s)", got, msg3)
	}
	if got := int(ojson.GetBytesNoCopy(msg3, "status").Int()); got != http.StatusTooManyRequests {
		t.Fatalf("turn 3 status = %d, want %d (%s)", got, http.StatusTooManyRequests, msg3)
	}
	if got := ojson.GetBytesNoCopy(msg3, "error.message").String(); got != "quota exhausted for model" {
		t.Fatalf("turn 3 error.message = %q, want %q (%s)", got, "quota exhausted for model", msg3)
	}
	if got := len(executor.Payloads()); got != 1 {
		t.Fatalf("executor payloads after model-denied turn = %d, want 1", got)
	}

	// The next allowed turn must use the principal from its own authentication.
	provider.rotated.Store(true)
	msg4 := sendTurn(`{"type":"response.create","model":"test-model","input":[{"type":"message","role":"user","content":"allowed again"}]}`)
	if got := ojson.GetBytesNoCopy(msg4, "type").String(); got != "response.completed" {
		t.Fatalf("turn 4 type = %q, want response.completed (%s)", got, msg4)
	}
	if got := len(executor.Payloads()); got != 2 {
		t.Fatalf("executor payloads after allowed turn = %d, want 2", got)
	}
	executor.mu.Lock()
	scopes := slices.Clone(executor.callerScopes)
	executor.mu.Unlock()
	if !slices.Equal(scopes, []string{session.CallerScope("key-1"), session.CallerScope("key-2")}) {
		t.Fatalf("executor caller scopes did not follow per-turn authentication: %q", scopes)
	}

	// Verify per-turn request shape seen by Authenticate (index 1 is turn 1, after handshake at index 0).
	provider.mu.Lock()
	defer provider.mu.Unlock()
	if len(provider.seenRequests) < 2 {
		t.Fatalf("seenRequests len = %d, want >= 2", len(provider.seenRequests))
	}
	turnReq := provider.seenRequests[1]
	turnBody := provider.seenBodies[1]
	if turnReq.Method != http.MethodPost {
		t.Fatalf("per-turn auth request method = %q, want POST", turnReq.Method)
	}
	if turnReq.URL.Path != "/v1/responses" {
		t.Fatalf("per-turn auth request path = %q, want /v1/responses", turnReq.URL.Path)
	}
	if string(turnBody) != turn1Payload {
		t.Fatalf("per-turn auth request body = %s, want %s", turnBody, turn1Payload)
	}
	if got := turnReq.Header.Get("X-Custom-Auth"); got != "preserve-me" {
		t.Fatalf("per-turn auth request X-Custom-Auth = %q, want preserve-me", got)
	}
	for _, dropped := range []string{"Upgrade", "Connection", "Sec-Websocket-Key", "Sec-Websocket-Version", "Sec-Websocket-Extensions", "Sec-Websocket-Protocol", "Content-Length"} {
		if val := turnReq.Header.Get(dropped); val != "" {
			t.Fatalf("per-turn auth request kept handshake header %s = %q", dropped, val)
		}
	}
}

// The stream producers buffer a terminal error, then close errs and data. forwardResponsesWebsocket
// must report that error, not "stream closed before response.completed", whichever channel its
// select reads first; otherwise a pinned-auth failure loses its replay close.
func TestForwardResponsesWebsocketPrefersBufferedErrorOverClosedData(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	want := &interfaces.ErrorMessage{StatusCode: http.StatusUnauthorized, Error: errors.New("credential failed")}
	for _, duplex := range []bool{false, true} {
		for i := 0; i < 200; i++ {
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx.Request = httptest.NewRequest(http.MethodGet, "/v1/responses/ws", nil)
			data := make(chan []byte)
			errCh := make(chan *interfaces.ErrorMessage, 1)
			errCh <- want
			close(errCh)
			close(data)
			_, errMsg, _, errForward := h.forwardResponsesWebsocket(
				ctx,
				newResponsesWebsocketWriter(nil),
				func(...interface{}) {},
				data,
				errCh,
				nil,
				nil,
				"session-1",
				responsesWebsocketForwardOptions{
					suppressError: func(*interfaces.ErrorMessage) bool { return true },
					duplexStream:  func() bool { return duplex },
				},
			)
			if errMsg != want || errForward != nil {
				t.Fatalf("duplex=%v iteration %d: errMsg = %v, err = %v; want the buffered credential error", duplex, i, errMsg, errForward)
			}
		}
	}
}

func appendWebsocketTimelineEvent(builder *strings.Builder, eventType string, payload []byte, timestamp time.Time) {
	if builder == nil {
		return
	}
	writeWebsocketTimelineBuilder(builder, formatWebsocketTimelineEvent(eventType, payload, timestamp))
}

func TestForwardResponsesWebsocketDuplexErrorClassificationAfterResponseCreated(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const createdFrame = `{"type":"response.created","response":{"id":"r-quota"}}`

	for _, tc := range []struct {
		name       string
		errorFrame string
		wantField  string
		wantValue  string
	}{
		{
			name:       "usage_limit_reached",
			errorFrame: `{"type":"error","status":429,"error":{"type":"usage_limit_reached","message":"exhausted"}}`,
			wantField:  "error.type",
			wantValue:  "usage_limit_reached",
		},
		{
			name:       "model_cooldown",
			errorFrame: `{"type":"error","status":429,"error":{"code":"model_cooldown","message":"cooling down"}}`,
			wantField:  "error.code",
			wantValue:  "model_cooldown",
		},
		{
			name:       "subscription_sharing_usage_limit_exceeded_status_400",
			errorFrame: `{"type":"error","status":400,"error":{"type":"invalid_request_error","code":"subscription_sharing_usage_limit_exceeded","message":"limit reached"}}`,
			wantField:  "error.code",
			wantValue:  "subscription_sharing_usage_limit_exceeded",
		},
		{
			name:       "subscription_sharing_usage_limit_exceeded_no_status",
			errorFrame: `{"type":"error","error":{"type":"invalid_request_error","code":"subscription_sharing_usage_limit_exceeded","message":"limit reached"},"sequence_number":3}`,
			wantField:  "error.code",
			wantValue:  "subscription_sharing_usage_limit_exceeded",
		},
		{
			name:       "subscription_sharing_usage_limit_exceeded_response_failed",
			errorFrame: `{"type":"response.failed","response":{"id":"r-1","error":{"type":"invalid_request_error","code":"subscription_sharing_usage_limit_exceeded","message":"limit reached"}},"sequence_number":3}`,
			wantField:  "response.error.code",
			wantValue:  "subscription_sharing_usage_limit_exceeded",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var suppressCalls atomic.Int32
			var cancelCalls atomic.Int32
			serverErrCh := make(chan error, 1)

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := responsesWebsocketUpgrader.Upgrade(w, r, nil)
				if err != nil {
					serverErrCh <- err
					return
				}
				defer func() { _ = conn.Close() }()

				ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
				ctx.Request = r

				data := make(chan []byte, 2)
				errCh := make(chan *interfaces.ErrorMessage)
				data <- []byte(createdFrame)
				data <- []byte(tc.errorFrame)
				close(data)
				close(errCh)

				_, errMsg, _, errForward := (*OpenAIResponsesAPIHandler)(nil).forwardResponsesWebsocket(
					ctx,
					newResponsesWebsocketWriter(conn),
					func(...interface{}) { cancelCalls.Add(1) },
					data,
					errCh,
					nil,
					newInMemoryWebsocketTimelineLog(),
					"session-duplex-terminal",
					responsesWebsocketForwardOptions{
						duplexStream: func() bool { return true },
						suppressError: func(*interfaces.ErrorMessage) bool {
							suppressCalls.Add(1)
							return true
						},
					},
				)
				if !errors.Is(errForward, websocket.ErrCloseSent) {
					serverErrCh <- fmt.Errorf("errForward = %v, want websocket.ErrCloseSent", errForward)
					return
				}
				if errMsg == nil || errMsg.StatusCode != http.StatusTooManyRequests {
					serverErrCh <- fmt.Errorf("errMsg = %+v, want status 429", errMsg)
					return
				}
				serverErrCh <- nil
			}))
			defer server.Close()

			wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
			conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				t.Fatalf("dial websocket: %v", err)
			}
			defer func() { _ = conn.Close() }()
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))

			_, frame1, errRead1 := conn.ReadMessage()
			if errRead1 != nil {
				t.Fatalf("read response.created: %v", errRead1)
			}
			if got := ojson.GetBytesNoCopy(frame1, "type").String(); got != "response.created" {
				t.Fatalf("frame1 type = %q, want response.created: %s", got, frame1)
			}

			_, frame2, errRead2 := conn.ReadMessage()
			if errRead2 != nil {
				t.Fatalf("read terminal error frame: %v", errRead2)
			}
			if got, want := ojson.GetBytesNoCopy(frame2, "type").String(), ojson.Get(tc.errorFrame, "type").String(); got != want {
				t.Fatalf("frame2 type = %q, want %q: %s", got, want, frame2)
			}
			if got := ojson.GetBytesNoCopy(frame2, tc.wantField).String(); got != tc.wantValue {
				t.Fatalf("frame2 %s = %q, want %q: %s", tc.wantField, got, tc.wantValue, frame2)
			}
			if got := ojson.GetBytesNoCopy(frame2, "status").Int(); got != http.StatusTooManyRequests {
				t.Fatalf("frame2 status = %d, want 429: %s", got, frame2)
			}

			if _, extraFrame, errRead3 := conn.ReadMessage(); errRead3 == nil {
				t.Fatalf("expected socket close after terminal quota frame, got: %s", extraFrame)
			}

			if errServer := <-serverErrCh; errServer != nil {
				t.Fatalf("server error: %v", errServer)
			}
			if got := suppressCalls.Load(); got != 0 {
				t.Fatalf("suppressError calls = %d, want 0", got)
			}
			if got := cancelCalls.Load(); got != 1 {
				t.Fatalf("cancel calls = %d, want 1", got)
			}
		})
	}
}

func TestResponsesWebsocketTurn1PrewarmForwardsToCodexWebsocketUpstream(t *testing.T) {
	gin.SetMode(gin.TestMode)

	executor := &websocketDirectCaptureExecutor{provider: "codex"}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
	auth := &coreauth.Auth{
		ID:         "auth-codex-ws-prewarm",
		Provider:   "codex",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"websockets": "true"},
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register auth: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: "gpt-5-codex"}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	})

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()

	prewarm := []byte(`{"type":"response.create","model":"gpt-5-codex","generate":false,"input":[{"type":"message","role":"user","content":"warmup"}]}`)
	if errWrite := conn.WriteMessage(websocket.TextMessage, prewarm); errWrite != nil {
		t.Fatalf("write prewarm: %v", errWrite)
	}
	_, msg, errRead := readResponsesWebsocketTestMessage(t, conn)
	if errRead != nil {
		t.Fatalf("read prewarm response: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(msg, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("response type = %q, want %q: %s", got, wsEventTypeCompleted, msg)
	}
	payloads := executor.Payloads()
	if len(payloads) != 1 {
		t.Fatalf("upstream received %d payloads, want 1 (Turn 1 prewarm must reach Codex WS upstream)", len(payloads))
	}
	if ojson.GetBytesNoCopy(payloads[0], "generate").Exists() && ojson.GetBytesNoCopy(payloads[0], "generate").Bool() {
		t.Fatalf("upstream payload unexpectedly flipped generate=true: %s", payloads[0])
	}
}

func TestResponsesWebsocketHomeTurn1CompactedTranscriptDispatchesToHome(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const modelName = "home-turn1-compact-model"
	dispatcher := &homeResponsesWebsocketDispatcher{}
	codexExecutor := &homeResponsesWebsocketExecutor{}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(&internalconfig.Config{Home: internalconfig.HomeConfig{Enabled: true}})
	manager.PublishHomeDispatch(dispatcher, executionregistry.New(), 1)
	manager.RegisterExecutor(codexExecutor)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	router := gin.New()
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/responses/ws"
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()

	resumedCompact := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"input":[{"type":"compaction","encrypted_content":"summary-1"},{"type":"message","role":"user","content":"continue"}]}`, modelName))
	if errWrite := conn.WriteMessage(websocket.TextMessage, resumedCompact); errWrite != nil {
		t.Fatalf("write resumed compact request: %v", errWrite)
	}
	_, msg, errRead := readResponsesWebsocketTestMessage(t, conn)
	if errRead != nil {
		t.Fatalf("read resumed compact response: %v", errRead)
	}
	if got := ojson.GetBytesNoCopy(msg, "type").String(); got != wsEventTypeCompleted {
		t.Fatalf("Home Turn 1 compacted transcript response type = %q, want %q: %s", got, wsEventTypeCompleted, msg)
	}
	if got := codexExecutor.calls.Load(); got != 1 {
		t.Fatalf("Home executor calls = %d, want 1", got)
	}
}

func TestForwardResponsesWebsocketSilentDisconnectDoesNotLeakTurnStateMetadata(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			serverErrCh <- errUpgrade
			return
		}
		defer func() { _ = conn.Close() }()

		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = r

		data := make(chan []byte)
		errCh := make(chan *interfaces.ErrorMessage, 1)
		errCh <- &interfaces.ErrorMessage{
			StatusCode: http.StatusBadGateway,
			Error:      errors.New("upstream websocket disconnected before output"),
		}
		close(data)
		close(errCh)

		upstreamHeaders := http.Header{}
		upstreamHeaders.Set(wsTurnStateHeader, "turn-state-should-not-leak")
		_, errMsg, _, errForward := h.forwardResponsesWebsocket(
			ctx,
			newResponsesWebsocketWriter(conn),
			func(...interface{}) {},
			data,
			errCh,
			upstreamHeaders,
			newInMemoryWebsocketTimelineLog(),
			"session-silent-disconnect",
		)
		if !errors.Is(errForward, websocket.ErrCloseSent) {
			serverErrCh <- fmt.Errorf("errForward = %v, want websocket.ErrCloseSent", errForward)
			return
		}
		if errMsg == nil {
			serverErrCh <- errors.New("expected error message on silent disconnect")
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, errDial := websocket.DefaultDialer.Dial(wsURL, http.Header{"User-Agent": []string{"codex_cli_rs/1.0"}})
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()

	_, frame, errRead := readResponsesWebsocketTestMessage(t, conn)
	if errRead == nil {
		t.Fatalf("silent disconnect must close socket without leaking metadata or error frame, got: %s", frame)
	}
	if errServer := receiveResponsesWebsocketTestError(t, serverErrCh); errServer != nil {
		t.Fatalf("server error: %v", errServer)
	}
}
