package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	internalcache "github.com/router-for-me/CLIProxyAPI/v8/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

var benchmarkFrameCodexWebsocketRequestBodyOutput []byte

type captureCodexUsagePlugin struct {
	records chan usage.Record
}

type websocketReadDeadlineConn struct {
	net.Conn

	mu            sync.Mutex
	deadline      time.Time
	deadlineCalls int
}

func (c *websocketReadDeadlineConn) SetReadDeadline(deadline time.Time) error {
	if err := c.Conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	c.mu.Lock()
	c.deadline = deadline
	c.deadlineCalls++
	c.mu.Unlock()
	return nil
}

func (c *websocketReadDeadlineConn) readDeadline() (time.Time, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deadline, c.deadlineCalls
}

func (p *captureCodexUsagePlugin) HandleUsage(_ context.Context, record usage.Record) {
	select {
	case p.records <- record:
	default:
	}
}

func TestFrameCodexWebsocketRequestBodyPreservesBusinessPayload(t *testing.T) {
	configuredID := "msg_" + strings.Repeat("a", 65)
	body := []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"` + configuredID + `"}]}`)

	wsReqBody := frameCodexWebsocketRequestBody(body)

	if got := ojson.GetBytes(wsReqBody, "type").String(); got != "response.create" {
		t.Fatalf("type = %s, want response.create", got)
	}
	if got := ojson.GetBytes(wsReqBody, "previous_response_id").String(); got != "resp-1" {
		t.Fatalf("previous_response_id = %s, want resp-1", got)
	}
	if got := ojson.GetBytes(wsReqBody, "input.0.id").String(); got != configuredID {
		t.Fatalf("input item id = %q, want configured value %q", got, configuredID)
	}
}

func BenchmarkFrameCodexWebsocketRequestBodyLargePayload(b *testing.B) {
	body := []byte(`{"model":"gpt-5.6","input":[{"type":"message","id":"msg_1","role":"user","content":"` + strings.Repeat("x", 8<<20) + `"}]}`)
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for b.Loop() {
		benchmarkFrameCodexWebsocketRequestBodyOutput = frameCodexWebsocketRequestBody(body)
	}
}

func TestCodexWebsocketRequestRenewsReadDeadlineAfterWrite(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	serverErr := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			serverErr <- errUpgrade
			return
		}
		defer func() { _ = conn.Close() }()
		_, _, errRead := conn.ReadMessage()
		serverErr <- errRead
	}))
	defer server.Close()

	var trackedConn *websocketReadDeadlineConn
	dialer := websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, errDial := (&net.Dialer{}).DialContext(ctx, network, address)
			if errDial != nil {
				return nil, errDial
			}
			trackedConn = &websocketReadDeadlineConn{Conn: conn}
			return trackedConn, nil
		},
	}
	conn, _, errDial := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()

	staleDeadline := time.Now().Add(time.Second)
	if errDeadline := trackedConn.SetReadDeadline(staleDeadline); errDeadline != nil {
		t.Fatalf("set stale read deadline: %v", errDeadline)
	}
	payload := []byte(`{"type":"response.create","input":"` + strings.Repeat("x", codexWebsocketWriteChunkSize) + `"}`)
	if errWrite := writeCodexWebsocketMessage(&codexWebsocketSession{}, conn, payload); errWrite != nil {
		t.Fatalf("write websocket request: %v", errWrite)
	}
	renewedDeadline, deadlineCalls := trackedConn.readDeadline()
	if deadlineCalls < 3 {
		t.Fatalf("read deadline calls = %d, want stale, pre-write, and post-write deadlines", deadlineCalls)
	}
	if !renewedDeadline.After(staleDeadline) {
		t.Fatalf("read deadline = %v, want after stale deadline %v", renewedDeadline, staleDeadline)
	}
	if errRead := <-serverErr; errRead != nil {
		t.Fatalf("read websocket request: %v", errRead)
	}
}

func TestCodexWebsocketPongUsesIndependentControlWrite(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	pongs := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		defer func() { _ = conn.Close() }()
		conn.SetPongHandler(func(payload string) error {
			pongs <- payload
			return nil
		})
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()

	conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() { _ = conn.Close() }()
	sess := &codexWebsocketSession{}
	sess.configureConn(conn)

	// A pending data write can hold the session lock while the reader handles a ping.
	sess.writeMu.Lock()
	defer sess.writeMu.Unlock()
	pongWritten := make(chan error, 1)
	go func() { pongWritten <- conn.PingHandler()("probe") }()
	select {
	case errWrite := <-pongWritten:
		if errWrite != nil {
			t.Fatalf("write pong: %v", errWrite)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pong handler waited on the session data-write lock")
	}
	select {
	case payload := <-pongs:
		if payload != "probe" {
			t.Fatalf("pong payload = %q, want probe", payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("peer did not receive pong")
	}
}

func TestPrepareCodexWebsocketStreamSanitizesOverlongInputItemIDs(t *testing.T) {
	longCallItemID := strings.Repeat("grok-call-item-", 6)
	longOutputItemID := strings.Repeat("grok-output-item-", 6)
	body := []byte(`{"model":"gpt-5-codex","input":[{"type":"function_call","id":"` + longCallItemID + `","call_id":"call-1","name":"lookup"},{"type":"function_call_output","id":"` + longOutputItemID + `","call_id":"call-1","output":"ok"},{"type":"message","id":"item_74ec40c883248ebb4885ec84"}]}`)

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "test", "base_url": "https://example.invalid"}}
	prepared, errPrepare := exec.prepareCodexWebsocketStream(t.Context(), auth,
		cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: body},
		cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse}, newEphemeralCodexWebsocketSession())
	if errPrepare != nil {
		t.Fatal(errPrepare)
	}
	preparedBody := prepared.clientBody

	if input := ojson.GetBytes(preparedBody, "input").Array(); len(input) != 3 {
		t.Fatalf("input length = %d, want 3: %s", len(input), preparedBody)
	}
	if gotType := ojson.GetBytes(preparedBody, "input.0.type").String(); gotType != "function_call" {
		t.Fatalf("input.0.type = %q, want function_call: %s", gotType, preparedBody)
	}

	shortCallItemID := ojson.GetBytes(preparedBody, "input.0.id").String()
	shortOutputItemID := ojson.GetBytes(preparedBody, "input.1.id").String()
	if len([]rune(shortCallItemID)) > 64 || shortCallItemID == longCallItemID {
		t.Fatalf("input.0.id was not shortened to at most 64 characters: %q", shortCallItemID)
	}
	if len([]rune(shortOutputItemID)) > 64 || shortOutputItemID == longOutputItemID {
		t.Fatalf("input.1.id was not shortened to at most 64 characters: %q", shortOutputItemID)
	}
	if shortCallItemID == shortOutputItemID {
		t.Fatalf("distinct long IDs produced the same shortened ID: %q", shortCallItemID)
	}
	if got := ojson.GetBytes(preparedBody, "input.0.call_id").String(); got != "call-1" {
		t.Fatalf("function call_id = %q, want call-1", got)
	}
	if got := ojson.GetBytes(preparedBody, "input.1.call_id").String(); got != "call-1" {
		t.Fatalf("function call output call_id = %q, want call-1", got)
	}
	if got := ojson.GetBytes(preparedBody, "input.2.id").String(); got != "msg_item_74ec40c883248ebb4885ec84" {
		t.Fatalf("message input item ID was not normalized: %q", got)
	}
}

func TestCodexWebsocketsExecuteRestoresClaudeAgentReasoningReplay(t *testing.T) {
	internalcache.ClearCodexReasoningReplayCache()
	t.Cleanup(internalcache.ClearCodexReasoningReplayCache)

	encryptedContent := validCodexReasoningEncryptedContentForTestSeed(31)
	cacheCodexReasoningReplayFromCompleted(codexReasoningReplayScope{
		modelName:  "gpt-5.4",
		sessionKey: "claude:ws-replay-session:agent:agent-a",
	}, []byte(`{"response":{"output":[`+
		`{"type":"reasoning","summary":[],"content":null,"encrypted_content":"`+encryptedContent+`"},`+
		`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"previous answer"}]}`+
		`]}}`))

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	capturedPayload := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Fatalf("upgrade websocket: %v", errUpgrade)
		}
		defer func() { _ = conn.Close() }()

		_, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read upstream websocket message: %v", errRead)
		}
		capturedPayload <- bytes.Clone(payload)
		completed := []byte(`{"type":"response.completed","response":{"id":"resp-ws-replay","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"next answer"}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Fatalf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	auth := &cliproxyauth.Auth{Provider: "codex", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model: "gpt-5.4",
		Payload: []byte(`{
			"model":"gpt-5.4",
			"messages":[
				{"role":"user","content":"first"},
				{"role":"assistant","content":"previous answer"},
				{"role":"user","content":"next"}
			]
		}`),
	}
	headers := http.Header{}
	headers.Set("X-Claude-Code-Session-Id", "ws-replay-session")
	headers.Set("X-Claude-Code-Agent-Id", "agent-a")
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FromString("claude"), Headers: headers}

	if _, errExecute := exec.Execute(context.Background(), auth, req, opts); errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}

	select {
	case payload := <-capturedPayload:
		input := ojson.GetBytes(payload, "input").Array()
		if len(input) != 4 {
			t.Fatalf("upstream input length = %d, want 4; payload=%s", len(input), payload)
		}
		if input[1].Get("type").String() != "reasoning" || input[1].Get("encrypted_content").String() != encryptedContent {
			t.Fatalf("websocket reasoning replay missing before assistant message: %s", payload)
		}
		if input[2].Get("role").String() != "assistant" {
			t.Fatalf("input.2.role = %q, want assistant; payload=%s", input[2].Get("role").String(), payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream websocket payload")
	}
}

func TestClearCodexReasoningReplayOnWebsocketInvalidSignature(t *testing.T) {
	internalcache.ClearCodexReasoningReplayCache()
	t.Cleanup(internalcache.ClearCodexReasoningReplayCache)

	scope := codexReasoningReplayScope{modelName: "gpt-5.4", sessionKey: "claude:ws-invalid:agent:main"}
	encryptedContent := validCodexReasoningEncryptedContentForTestSeed(32)
	if !internalcache.CacheCodexReasoningReplayItem(scope.modelName, scope.sessionKey, []byte(`{"type":"reasoning","summary":[],"content":null,"encrypted_content":"`+encryptedContent+`"}`)) {
		t.Fatal("failed to seed websocket replay cache")
	}
	payload := []byte(`{"type":"error","status":400,"body":{"error":{"message":"Invalid signature in thinking block","type":"invalid_request_error","code":"invalid_request_error"}}}`)
	if errClear := clearCodexReasoningReplayOnWebsocketError(context.Background(), scope, payload); errClear != nil {
		t.Fatalf("clear websocket replay error: %v", errClear)
	}
	if _, ok := internalcache.GetCodexReasoningReplayItem(scope.modelName, scope.sessionKey); ok {
		t.Fatal("websocket invalid signature did not clear replay state")
	}
}

func TestCodexWebsocketsExecuteResponsesLiteDoesNotInjectImageGenerationTool(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	capturedPayload := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade websocket: %v", err)
		}
		defer func() { _ = conn.Close() }()

		_, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Fatalf("read upstream websocket message: %v", errRead)
		}
		capturedPayload <- bytes.Clone(payload)

		completed := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Fatalf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":   "sk-test",
			"base_url":  server.URL,
			"plan_type": "pro",
		},
	}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-sol",
		Payload: []byte(`{"model":"gpt-5.6-sol","input":[{"type":"additional_tools","role":"developer","tools":[{"type":"custom","name":"exec"}]},{"role":"user","content":"hello"}],"parallel_tool_calls":true,"client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":"true"}}`),
	}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FromString("codex")}

	if _, err := exec.Execute(context.Background(), auth, req, opts); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}

	select {
	case payload := <-capturedPayload:
		if instructions := ojson.GetBytes(payload, "instructions"); instructions.Exists() {
			t.Errorf("unexpected instructions in responses-lite upstream payload: %s", payload)
		}
		if tools := ojson.GetBytes(payload, "tools"); tools.Exists() {
			t.Fatalf("unexpected tools in responses-lite upstream payload: %s", tools.Raw)
		}
		if got := ojson.GetBytes(payload, "input.0.type").String(); got != "additional_tools" {
			t.Fatalf("input.0.type = %q, want additional_tools; payload=%s", got, payload)
		}
		if got := ojson.GetBytes(payload, "client_metadata.ws_request_header_x_openai_internal_codex_responses_lite").String(); got != "true" {
			t.Fatalf("responses-lite metadata = %q, want true; payload=%s", got, payload)
		}
		parallelToolCalls := ojson.GetBytes(payload, "parallel_tool_calls")
		if !parallelToolCalls.Exists() || parallelToolCalls.Bool() {
			t.Fatalf("responses-lite parallel_tool_calls should be false: %s", payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream websocket payload")
	}
}

func TestCodexWebsocketsExecuteStreamResponsesLiteForcesParallelToolCallsFalse(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	capturedPayload := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		defer func() { _ = conn.Close() }()

		_, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		capturedPayload <- bytes.Clone(payload)

		completed := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":   "sk-test",
			"base_url":  server.URL,
			"plan_type": "pro",
		},
	}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-luna",
		Payload: []byte(`{"model":"gpt-5.6-luna","input":[{"type":"additional_tools","role":"developer","tools":[{"type":"custom","name":"exec"}]},{"role":"user","content":"hello"}],"parallel_tool_calls":true,"client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":"true"}}`),
	}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FromString("codex")}

	result, errExecute := exec.ExecuteStream(context.Background(), auth, req, opts)
	if errExecute != nil {
		t.Fatalf("ExecuteStream() error = %v", errExecute)
	}
	streamComplete := false
	for !streamComplete {
		select {
		case chunk, ok := <-result.Chunks:
			if !ok {
				streamComplete = true
				continue
			}
			if chunk.Err != nil {
				t.Fatalf("stream chunk error = %v", chunk.Err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for websocket stream completion")
		}
	}

	select {
	case payload := <-capturedPayload:
		parallelToolCalls := ojson.GetBytes(payload, "parallel_tool_calls")
		if !parallelToolCalls.Exists() || parallelToolCalls.Bool() {
			t.Fatalf("responses-lite parallel_tool_calls should be false: %s", payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream websocket payload")
	}
}

func TestCodexWebsocketsExecutePreservesPreviousResponseIDUpstream(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	capturedPayload := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Fatalf("request path = %s, want /responses", r.URL.Path)
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade websocket: %v", err)
		}
		defer func() { _ = conn.Close() }()

		msgType, payload, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read upstream websocket message: %v", err)
		}
		if msgType != websocket.TextMessage {
			t.Fatalf("message type = %d, want text", msgType)
		}
		capturedPayload <- bytes.Clone(payload)

		completed := []byte(`{"type":"response.completed","response":{"id":"resp-2","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Fatalf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-1"}]}`),
	}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FromString("codex")}

	if _, err := exec.Execute(context.Background(), auth, req, opts); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}

	select {
	case payload := <-capturedPayload:
		if got := ojson.GetBytes(payload, "type").String(); got != "response.create" {
			t.Fatalf("upstream type = %s, want response.create; payload=%s", got, payload)
		}
		if got := ojson.GetBytes(payload, "previous_response_id").String(); got != "resp-1" {
			t.Fatalf("upstream previous_response_id = %s, want resp-1; payload=%s", got, payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream websocket payload")
	}
}

func TestCodexWebsocketsExecuteStreamUpgradeRequiredReturnsWithoutLockingSession(t *testing.T) {
	upgradeAttempts := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			t.Errorf("unexpected HTTP fallback request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		upgradeAttempts <- struct{}{}
		w.WriteHeader(http.StatusUpgradeRequired)
		_, _ = w.Write([]byte(`{"error":{"message":"websocket unavailable"}}`))
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	const executionSessionID = "ws-upgrade-required-session"
	t.Cleanup(func() { exec.CloseExecutionSession(executionSessionID) })
	auth := &cliproxyauth.Auth{
		ID:       "codex-test",
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":  "sk-test",
			"base_url": server.URL,
		},
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: executionSessionID,
		},
	}
	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())

	execute := func(payload string) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			_, errExecute := exec.ExecuteStream(ctx, auth, cliproxyexecutor.Request{
				Model:   "gpt-5.4",
				Payload: []byte(payload),
			}, opts)
			done <- errExecute
		}()

		select {
		case errExecute := <-done:
			if errExecute == nil {
				t.Fatal("upgrade-required error = nil")
			}
			statusErr, ok := errExecute.(interface{ StatusCode() int })
			if !ok || statusErr.StatusCode() != http.StatusUpgradeRequired {
				t.Fatalf("upgrade-required error = %T %v, want status 426", errExecute, errExecute)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for upgrade-required error; execution session may still be locked")
		}
	}

	execute(`{"model":"gpt-5.4","generate":false,"input":[]}`)
	execute(`{"model":"gpt-5.4","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`)

	if got := len(upgradeAttempts); got != 2 {
		t.Fatalf("websocket upgrade attempts = %d, want 2", got)
	}
}

func TestCodexWebsocketsExecuteStreamHandshakeErrorReturnsWithoutLockingSession(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"unauthorized"}}`))
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	const executionSessionID = "ws-handshake-error-session"
	t.Cleanup(func() { exec.CloseExecutionSession(executionSessionID) })
	auth := &cliproxyauth.Auth{
		ID:       "codex-test",
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":  "sk-test",
			"base_url": server.URL,
		},
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("openai-response"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: executionSessionID,
		},
	}

	for i := 0; i < 2; i++ {
		attemptCtx := cliproxyexecutor.WithUpstreamAttemptTracker(context.Background())
		done := make(chan error, 1)
		go func(ctx context.Context) {
			_, errExecute := exec.ExecuteStream(ctx, auth, cliproxyexecutor.Request{
				Model:   "gpt-5.4",
				Payload: []byte(`{"model":"gpt-5.4","input":[{"type":"message","id":"msg-1"}]}`),
			}, opts)
			done <- errExecute
		}(attemptCtx)
		select {
		case errExecute := <-done:
			statusErr, ok := errExecute.(interface{ StatusCode() int })
			if !ok || statusErr.StatusCode() != http.StatusUnauthorized {
				t.Fatalf("attempt %d error = %T %v, want status 401", i+1, errExecute, errExecute)
			}
			if !cliproxyexecutor.UpstreamAttempted(attemptCtx) {
				t.Fatalf("attempt %d websocket handshake was not marked as upstream", i+1)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("attempt %d timed out; execution session remained locked", i+1)
		}
	}
}

func TestExistingWebsocketSessionConnRequiresMatchingHealthyConnection(t *testing.T) {
	conn := &websocket.Conn{}
	closer := newWebsocketConnectionCloser(conn)
	sess := &codexWebsocketSession{
		conn:       conn,
		connCloser: closer,
		authID:     "auth-a",
		wsURL:      "ws://example.test/responses",
	}
	sess.resetUpstreamDisconnectError(conn)
	if gotConn, gotCloser := existingWebsocketSessionConn(sess, "auth-a", "ws://example.test/responses", ""); gotConn != conn || gotCloser != closer {
		t.Fatal("matching healthy websocket session was not reusable")
	}
	if got, _ := existingWebsocketSessionConn(sess, "auth-b", "ws://example.test/responses", ""); got != nil {
		t.Fatal("websocket session matched a different auth")
	}
	if got, _ := existingWebsocketSessionConn(sess, "auth-a", "ws://other.test/responses", ""); got != nil {
		t.Fatal("websocket session matched a different URL")
	}
	sess.setUpstreamDisconnectError(conn, errors.New("upstream disconnected"))
	if got, _ := existingWebsocketSessionConn(sess, "auth-a", "ws://example.test/responses", ""); got != nil {
		t.Fatal("disconnected websocket session remained reusable")
	}
}

func TestCodexWebsocketExecuteStreamHandlesNilAuthWithoutPanicking(t *testing.T) {
	tests := []struct {
		name       string
		ctx        context.Context
		opts       cliproxyexecutor.Options
		wantStatus int
	}{
		{
			name: "compact stream",
			ctx:  context.Background(),
			opts: cliproxyexecutor.Options{
				Alt: "responses/compact",
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name: "required websocket",
			ctx: cliproxyexecutor.WithRequiredUpstreamWebsocket(
				context.Background(),
			),
			opts: cliproxyexecutor.Options{
				SourceFormat:   sdktranslator.FormatOpenAIResponse,
				ResponseFormat: sdktranslator.FormatOpenAIResponse,
				Stream:         true,
			},
			wantStatus: http.StatusUpgradeRequired,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
			_, errExecute := exec.ExecuteStream(tc.ctx, nil, cliproxyexecutor.Request{
				Model:   "gpt-5.4",
				Payload: []byte(`{"model":"gpt-5.4","input":[{"type":"message","role":"user","content":"hello"}]}`),
			}, tc.opts)
			if errExecute == nil {
				t.Fatal("ExecuteStream() error = nil, want graceful status error")
			}
			status, ok := errExecute.(interface{ StatusCode() int })
			if !ok {
				t.Fatalf("ExecuteStream() error = %T %v, want status error", errExecute, errExecute)
			}
			if got := status.StatusCode(); got != tc.wantStatus {
				t.Fatalf("ExecuteStream() status = %d, want %d", got, tc.wantStatus)
			}
		})
	}
}

func TestCodexAutoExecutorRequiredUpstreamWebsocketRejectsHTTPFallback(t *testing.T) {
	exec := NewCodexAutoExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	auth := &cliproxyauth.Auth{
		ID:       "codex-http-only",
		Provider: "codex",
		Attributes: map[string]string{
			"api_key": "sk-test",
		},
	}
	ctx := cliproxyexecutor.WithRequiredUpstreamWebsocket(
		cliproxyexecutor.WithDownstreamWebsocket(context.Background()),
	)
	_, errExecute := exec.ExecuteStream(ctx, auth, cliproxyexecutor.Request{
		Model:   "gpt-5.4",
		Payload: []byte(`{"model":"gpt-5.4","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FromString("openai-response")})
	if errExecute == nil {
		t.Fatal("ExecuteStream() error = nil, want replay-required error")
	}
	statusErr, ok := errExecute.(interface{ StatusCode() int })
	if !ok || statusErr.StatusCode() != http.StatusUpgradeRequired {
		t.Fatalf("ExecuteStream() error = %T %v, want status 426", errExecute, errExecute)
	}
	if got := ojson.Get(errExecute.Error(), "error.code").String(); got != "upstream_http_replay_required" {
		t.Fatalf("ExecuteStream() error code = %q, want upstream_http_replay_required", got)
	}
	requestScoped, ok := errExecute.(cliproxyexecutor.RequestScopedError)
	if !ok || !requestScoped.IsRequestScoped() {
		t.Fatalf("ExecuteStream() error = %T, want request-scoped replay signal", errExecute)
	}
}

func TestCodexWebsocketUpgradeFallbackLocalErrorDoesNotMarkUpstreamAttempt(t *testing.T) {
	tests := []struct {
		name    string
		execute func(*CodexWebsocketsExecutor, context.Context, *cliproxyauth.Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) error
	}{
		{
			name: "non-stream",
			execute: func(exec *CodexWebsocketsExecutor, ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) error {
				_, errExecute := exec.Execute(ctx, auth, req, opts)
				return errExecute
			},
		},
		{
			name: "stream",
			execute: func(exec *CodexWebsocketsExecutor, ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) error {
				_, errExecute := exec.ExecuteStream(ctx, auth, req, opts)
				return errExecute
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var upgradeAttempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
					t.Errorf("unexpected HTTP fallback request: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				upgradeAttempts.Add(1)
				w.WriteHeader(http.StatusUpgradeRequired)
				_, _ = w.Write([]byte(`{"error":{"message":"websocket unavailable"}}`))
			}))
			defer server.Close()

			exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
			auth := &cliproxyauth.Auth{
				ID:       "codex-fallback-local-error",
				Provider: "codex",
				Attributes: map[string]string{
					"api_key":  "sk-test",
					"base_url": server.URL,
				},
			}
			ctx := cliproxyexecutor.WithUpstreamAttemptTracker(context.Background())
			opts := codexOpenAIImageTestOptions(codexImagesGenerationsPath, tc.name == "stream")
			errExecute := tc.execute(exec, ctx, auth, cliproxyexecutor.Request{
				Model:   "gpt-5.4",
				Payload: []byte("not-json"),
			}, opts)
			if errExecute == nil || !strings.Contains(errExecute.Error(), "invalid OpenAI image generation request JSON") {
				t.Fatalf("Execute() error = %v, want local image request validation error", errExecute)
			}
			if got := upgradeAttempts.Load(); got != 1 {
				t.Fatalf("websocket upgrade attempts = %d, want 1", got)
			}
			if cliproxyexecutor.UpstreamAttempted(ctx) {
				t.Fatal("transparent 426 fallback marked a local HTTP preparation error as an upstream attempt")
			}
		})
	}
}

func TestCodexWebsocketMissingRequiredSessionDoesNotMarkUpstreamAttempt(t *testing.T) {
	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
	auth := &cliproxyauth.Auth{
		ID:       "codex-required-session",
		Provider: "codex",
		Attributes: map[string]string{
			"api_key": "sk-test",
		},
	}
	ctx := cliproxyexecutor.WithUpstreamAttemptTracker(
		cliproxyexecutor.WithRequiredUpstreamWebsocket(context.Background()),
	)
	_, errExecute := exec.Execute(ctx, auth, cliproxyexecutor.Request{
		Model:   "gpt-5.4",
		Payload: []byte(`{"model":"gpt-5.4","previous_response_id":"resp-1","input":[{"type":"message","role":"user","content":"hello"}]}`),
	}, cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FormatOpenAIResponse,
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: "missing-codex-session",
		},
	})
	if !cliproxyexecutor.IsUpstreamWebsocketReplayRequired(errExecute) {
		t.Fatalf("Execute() error = %T %v, want replay-required", errExecute, errExecute)
	}
	if cliproxyexecutor.UpstreamAttempted(ctx) {
		t.Fatal("missing retained websocket connection was marked as an upstream attempt")
	}
}

func TestCodexWebsocketsExecuteStreamPassesThroughUpstreamWebsocketPayloadForDownstreamWebsocket(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	capturedPayload := make(chan []byte, 1)
	delta := []byte(`{"type":"response.output_text.delta","delta":"hello"}`)
	completed := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
	wantCompleted := helps.EnsureResponsesUsageDetails(completed)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		_, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		capturedPayload <- bytes.Clone(payload)
		if errWrite := conn.WriteMessage(websocket.TextMessage, delta); errWrite != nil {
			t.Errorf("write delta websocket message: %v", errWrite)
			return
		}
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write completed websocket message: %v", errWrite)
			return
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll},
		Routing:   config.RoutingConfig{SessionAffinity: true},
	})
	auth := &cliproxyauth.Auth{ID: "auth-ws-protocol-event", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"prolite/gpt-5-codex","prompt_cache_key":"response","input":[{"type":"additional_tools","role":"developer","tools":[{"type":"custom","name":"exec"}]},{"type":"message","role":"user","content":"hello"}],"parallel_tool_calls":true}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
	}
	ctx := cliproxyexecutor.WithUpstreamAttemptTracker(
		cliproxyexecutor.WithDownstreamWebsocket(context.Background()),
	)

	result, err := exec.ExecuteStream(ctx, auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}
	if !cliproxyexecutor.UpstreamAttempted(ctx) {
		t.Fatal("websocket write did not mark an upstream attempt")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before first chunk")
		}
		if chunk.Err != nil {
			t.Fatalf("first chunk error = %v", chunk.Err)
		}
		if !bytes.Equal(bytes.TrimSpace(chunk.Payload), delta) {
			t.Fatalf("first chunk = %q, want raw upstream websocket payload %q", chunk.Payload, delta)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first stream chunk")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before completion chunk")
		}
		if chunk.Err != nil {
			t.Fatalf("completion chunk error = %v", chunk.Err)
		}
		if !bytes.Equal(bytes.TrimSpace(chunk.Payload), wantCompleted) {
			t.Fatalf("completion chunk = %q, want normalized upstream websocket payload %q", chunk.Payload, wantCompleted)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for completion chunk")
	}

	select {
	case _, ok := <-result.Chunks:
		if ok {
			t.Fatal("stream produced a chunk after completion")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stream did not close after completion")
	}

	select {
	case payload := <-capturedPayload:
		if got := ojson.GetBytes(payload, "model").String(); got != "gpt-5-codex" {
			t.Fatalf("upstream model = %s, want gpt-5-codex; payload=%s", got, payload)
		}
		if got := ojson.GetBytes(payload, "prompt_cache_key").String(); got != "response" {
			t.Fatalf("upstream prompt_cache_key changed: %s", payload)
		}
		parallelToolCalls := ojson.GetBytes(payload, "parallel_tool_calls")
		if !parallelToolCalls.Exists() || !parallelToolCalls.Bool() {
			t.Fatalf("non-lite parallel_tool_calls should be preserved: %s", payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream websocket payload")
	}
}

func TestCodexWebsocketsExecuteStreamPreservesUpstreamErrors(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	const originalPromptCacheKey = "cache-type-error-1"
	upstreamPromptCacheKeyCh := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		_, upstreamPayload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		upstreamPromptCacheKey := strings.TrimSpace(ojson.GetBytes(upstreamPayload, "prompt_cache_key").String())
		if upstreamPromptCacheKey != originalPromptCacheKey {
			t.Errorf("upstream prompt_cache_key changed: %s", upstreamPayload)
			return
		}
		upstreamPromptCacheKeyCh <- upstreamPromptCacheKey
		errorPayload := []byte(fmt.Sprintf(`{"type":"error","error":{"code":"rate_limit_exceeded","message":%q}}`, "upstream rejected "+upstreamPromptCacheKey))
		if errWrite := conn.WriteMessage(websocket.TextMessage, errorPayload); errWrite != nil {
			t.Errorf("write error websocket message: %v", errWrite)
			return
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll},
		Routing:   config.RoutingConfig{SessionAffinity: true},
	})
	auth := &cliproxyauth.Auth{ID: "auth-type-error-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","prompt_cache_key":"cache-type-error-1","input":[{"type":"message","role":"user","content":"hello"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
	}
	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())

	result, err := exec.ExecuteStream(ctx, auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}
	var upstreamPromptCacheKey string
	select {
	case upstreamPromptCacheKey = <-upstreamPromptCacheKeyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream prompt cache key")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before error chunk")
		}
		if chunk.Err != nil {
			t.Fatalf("error chunk Err = %v, want nil", chunk.Err)
		}
		if !strings.Contains(string(chunk.Payload), originalPromptCacheKey) {
			t.Fatalf("client payload lost upstream metadata: %s", chunk.Payload)
		}
		if chunk.ResultErr == nil {
			t.Fatal("error chunk ResultErr = nil")
		}
		if !strings.Contains(chunk.ResultErr.Error(), upstreamPromptCacheKey) {
			t.Fatalf("accounting error lost upstream metadata: %v", chunk.ResultErr)
		}
		statusErr, ok := chunk.ResultErr.(interface{ StatusCode() int })
		if !ok {
			t.Fatalf("result error type %T does not expose StatusCode", chunk.ResultErr)
		}
		if got := statusErr.StatusCode(); got != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want %d", got, http.StatusTooManyRequests)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for error stream chunk")
	}
}

func TestSendTerminalWebsocketReadInvalidatesBeforeWaitingForCapacity(t *testing.T) {
	terminalErr := &websocket.CloseError{Code: websocket.CloseMessageTooBig}

	t.Run("available channel keeps fast path ordering", func(t *testing.T) {
		ch := make(chan codexWebsocketRead, 1)
		done := make(chan struct{})
		invalidateCalls := 0
		invalidated := sendTerminalWebsocketRead(ch, done, codexWebsocketRead{err: terminalErr}, func() {
			invalidateCalls++
		})
		if invalidated {
			t.Fatal("available channel should not invalidate before delivery")
		}
		if invalidateCalls != 0 {
			t.Fatalf("invalidate calls = %d, want 0", invalidateCalls)
		}
		event := <-ch
		if !errors.Is(event.err, terminalErr) {
			t.Fatalf("terminal error = %v, want %v", event.err, terminalErr)
		}
	})

	t.Run("full channel invalidates before waiting", func(t *testing.T) {
		ch := make(chan codexWebsocketRead, 1)
		ch <- codexWebsocketRead{payload: []byte("queued")}
		done := make(chan struct{})
		invalidateCalled := make(chan struct{})
		result := make(chan bool, 1)

		go func() {
			result <- sendTerminalWebsocketRead(ch, done, codexWebsocketRead{err: terminalErr}, func() {
				close(invalidateCalled)
			})
		}()

		select {
		case <-invalidateCalled:
		case <-time.After(time.Second):
			t.Fatal("invalidation did not happen before waiting for channel capacity")
		}
		select {
		case <-result:
			t.Fatal("terminal sender returned before capacity was released")
		default:
		}

		<-ch
		select {
		case event := <-ch:
			if !errors.Is(event.err, terminalErr) {
				t.Fatalf("terminal error = %v, want %v", event.err, terminalErr)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for terminal read")
		}
		select {
		case invalidated := <-result:
			if !invalidated {
				t.Fatal("full channel should report early invalidation")
			}
		case <-time.After(time.Second):
			t.Fatal("terminal sender did not finish")
		}
	})

	t.Run("full channel stops when invalidation cancels active read", func(t *testing.T) {
		ch := make(chan codexWebsocketRead, 1)
		ch <- codexWebsocketRead{payload: []byte("queued")}
		done := make(chan struct{})
		invalidated := sendTerminalWebsocketRead(ch, done, codexWebsocketRead{err: terminalErr}, func() {
			close(done)
		})
		if !invalidated {
			t.Fatal("full channel should report early invalidation")
		}
		if len(ch) != 1 {
			t.Fatalf("channel length = %d, want queued payload only", len(ch))
		}
	})
}

func TestMapCodexWebsocketWriteErrorStopsRetryForMessageTooBig(t *testing.T) {
	networkWriteErr := errors.New("write: broken pipe")
	tests := []struct {
		name       string
		closeCode  int
		writeErr   error
		wantStatus int
		wantRetry  bool
	}{
		{
			name:       "close sent after message too big is request scoped",
			closeCode:  websocket.CloseMessageTooBig,
			writeErr:   websocket.ErrCloseSent,
			wantStatus: http.StatusRequestEntityTooLarge,
			wantRetry:  false,
		},
		{
			name:       "network write error after message too big is request scoped",
			closeCode:  websocket.CloseMessageTooBig,
			writeErr:   networkWriteErr,
			wantStatus: http.StatusRequestEntityTooLarge,
			wantRetry:  false,
		},
		{
			name:      "other close keeps stale connection retry",
			closeCode: websocket.CloseNormalClosure,
			writeErr:  websocket.ErrCloseSent,
			wantRetry: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sess := &codexWebsocketSession{}
			conn := &websocket.Conn{}
			sess.resetUpstreamDisconnectError(conn)
			sess.setUpstreamDisconnectError(conn, &websocket.CloseError{Code: tt.closeCode})

			mappedErr := mapCodexWebsocketWriteError(sess, conn, tt.writeErr)
			if got := shouldRetryCodexWebsocketSend(mappedErr); got != tt.wantRetry {
				t.Fatalf("shouldRetryCodexWebsocketSend() = %v, want %v; err=%v", got, tt.wantRetry, mappedErr)
			}
			if tt.wantStatus == 0 {
				if !errors.Is(mappedErr, tt.writeErr) {
					t.Fatalf("mapped error = %v, want %v", mappedErr, tt.writeErr)
				}
				return
			}
			statusErr, ok := mappedErr.(interface{ StatusCode() int })
			if !ok || statusErr.StatusCode() != tt.wantStatus {
				t.Fatalf("mapped status = %v, want %d; err=%v", statusErr, tt.wantStatus, mappedErr)
			}
			requestErr, ok := mappedErr.(interface{ IsRequestScoped() bool })
			if !ok || !requestErr.IsRequestScoped() {
				t.Fatalf("mapped error should be request scoped, got %T", mappedErr)
			}
		})
	}
}

func TestMapCodexWebsocketWriteErrorDoesNotReusePriorConnectionClose(t *testing.T) {
	sess := &codexWebsocketSession{}
	priorConn := &websocket.Conn{}
	replacementConn := &websocket.Conn{}

	sess.resetUpstreamDisconnectError(priorConn)
	sess.setUpstreamDisconnectError(priorConn, &websocket.CloseError{Code: websocket.CloseMessageTooBig})
	priorErr := mapCodexWebsocketWriteError(sess, priorConn, websocket.ErrCloseSent)
	if shouldRetryCodexWebsocketSend(priorErr) {
		t.Fatalf("prior connection 1009 should not retry, got %v", priorErr)
	}

	sess.resetUpstreamDisconnectError(replacementConn)
	// A late close callback from the prior connection must not overwrite the
	// replacement connection's close state.
	sess.setUpstreamDisconnectError(priorConn, &websocket.CloseError{Code: websocket.CloseMessageTooBig})
	sess.setUpstreamDisconnectError(replacementConn, &websocket.CloseError{Code: websocket.CloseNormalClosure})
	replacementErr := mapCodexWebsocketWriteError(sess, replacementConn, websocket.ErrCloseSent)
	if !errors.Is(replacementErr, websocket.ErrCloseSent) {
		t.Fatalf("replacement connection error = %v, want %v", replacementErr, websocket.ErrCloseSent)
	}
	if !shouldRetryCodexWebsocketSend(replacementErr) {
		t.Fatalf("replacement connection should keep stale-connection retry, got %v", replacementErr)
	}
}

func TestCodexWebsocketsExecuteStreamMapsMessageTooBigClose(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		deadline := time.Now().Add(time.Second)
		closeMessage := websocket.FormatCloseMessage(websocket.CloseMessageTooBig, "message too big")
		if errWrite := conn.WriteControl(websocket.CloseMessage, closeMessage, deadline); errWrite != nil {
			t.Errorf("write close websocket message: %v", errWrite)
			return
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
	}

	result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before error chunk")
		}
		if chunk.Err == nil {
			t.Fatal("error chunk Err = nil, want message-too-big error")
		}
		statusErr, ok := chunk.Err.(interface{ StatusCode() int })
		if !ok {
			t.Fatalf("error type %T does not expose StatusCode", chunk.Err)
		}
		if got := statusErr.StatusCode(); got != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want %d", got, http.StatusRequestEntityTooLarge)
		}
		if got := ojson.Get(chunk.Err.Error(), "error.code").String(); got != "message_too_big" {
			t.Fatalf("error code = %q, want message_too_big; err=%v", got, chunk.Err)
		}
		requestErr, ok := chunk.Err.(interface{ IsRequestScoped() bool })
		if !ok || !requestErr.IsRequestScoped() {
			t.Fatalf("message-too-big error should be request scoped, got %T", chunk.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for error stream chunk")
	}
}

func TestCodexWebsocketsExecuteStreamMapsSessionMessageTooBigClose(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		closeMessage := websocket.FormatCloseMessage(websocket.CloseMessageTooBig, "message too big")
		if errWrite := conn.WriteControl(websocket.CloseMessage, closeMessage, time.Now().Add(time.Second)); errWrite != nil {
			t.Errorf("write close websocket message: %v", errWrite)
			return
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-message-too-big"
	defer exec.CloseExecutionSession(sessionID)
	auth := &cliproxyauth.Auth{ID: "auth-message-too-big", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	result, err := exec.ExecuteStream(cliproxyexecutor.WithDownstreamWebsocket(context.Background()), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before error chunk")
		}
		if chunk.Err == nil {
			t.Fatal("error chunk Err = nil, want message-too-big error")
		}
		var replayRequired interface {
			CodexWebsocketReplayRequired() bool
		}
		if errors.As(chunk.Err, &replayRequired) && replayRequired != nil && replayRequired.CodexWebsocketReplayRequired() {
			t.Fatalf("error chunk Err = %v, must not require transcript replay", chunk.Err)
		}
		statusErr, ok := chunk.Err.(interface{ StatusCode() int })
		if !ok {
			t.Fatalf("error type %T does not expose StatusCode", chunk.Err)
		}
		if got := statusErr.StatusCode(); got != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want %d", got, http.StatusRequestEntityTooLarge)
		}
		if got := ojson.Get(chunk.Err.Error(), "error.code").String(); got != "message_too_big" {
			t.Fatalf("error code = %q, want message_too_big; err=%v", got, chunk.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for error stream chunk")
	}
}

func TestCodexWebsocketsExecuteStreamDoesNotNotifyDownstreamBeforeForwardingError(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	upstreamPromptCacheKeyCh := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		_, upstreamPayload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		upstreamPromptCacheKey := strings.TrimSpace(ojson.GetBytes(upstreamPayload, "prompt_cache_key").String())
		if upstreamPromptCacheKey == "" {
			t.Errorf("upstream prompt_cache_key is empty: %s", upstreamPayload)
			return
		}
		upstreamPromptCacheKeyCh <- upstreamPromptCacheKey
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"codex.rate_limits","rate_limits":[]}`)); errWrite != nil {
			t.Errorf("write rate limits websocket message: %v", errWrite)
			return
		}
		errorPayload := []byte(`{"type":"error","status":429,"error":{"code":"websocket_connection_limit_reached","message":"upstream connection expired for ` + upstreamPromptCacheKey + `:0"}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, errorPayload); errWrite != nil {
			t.Errorf("write error websocket message: %v", errWrite)
			return
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll},
		Routing:   config.RoutingConfig{SessionAffinity: true},
		Codex:     config.CodexConfig{StreamBootstrapBuffering: true},
	})
	sessionID := "test-error-forward-session"
	defer exec.CloseExecutionSession(sessionID)
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	auth := &cliproxyauth.Auth{
		ID:         "auth-error-forward",
		Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL},
	}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","prompt_cache_key":"cache-error-forward","input":[{"type":"message","role":"user","content":"hello"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}
	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())

	result, err := exec.ExecuteStream(ctx, auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}
	var upstreamPromptCacheKey string
	select {
	case upstreamPromptCacheKey = <-upstreamPromptCacheKeyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream prompt cache key")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before rate limits chunk")
		}
		if chunk.Err != nil || chunk.ResultErr != nil || ojson.GetBytes(chunk.Payload, "type").String() != "codex.rate_limits" {
			t.Fatalf("rate limits chunk = payload %q err=%v result_err=%v", chunk.Payload, chunk.Err, chunk.ResultErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for rate limits stream chunk")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before error chunk")
		}
		if chunk.Err != nil {
			t.Fatalf("error chunk Err = %v, want nil", chunk.Err)
		}
		if !strings.Contains(string(chunk.Payload), "cache-error-forward:0") {
			t.Fatalf("client error payload lost upstream metadata: %s", chunk.Payload)
		}
		if chunk.ResultErr == nil {
			t.Fatal("error chunk ResultErr = nil")
		}
		if !strings.Contains(chunk.ResultErr.Error(), upstreamPromptCacheKey) {
			t.Fatalf("accounting error lost upstream metadata: %v", chunk.ResultErr)
		}
		var replayErr codexWebsocketTranscriptReplayRequiredError
		if !errors.As(chunk.ResultErr, &replayErr) || replayErr.reason != "websocket_connection_limit_reached" {
			t.Fatalf("result error = %v, want connection-limit replay signal", chunk.ResultErr)
		}
		if got := statusCodeFromTestError(t, replayErr.cause); got != http.StatusTooManyRequests {
			t.Fatalf("upstream error status = %d, want %d", got, http.StatusTooManyRequests)
		}
		if got := ojson.GetBytes(chunk.Payload, "status").Int(); got != http.StatusTooManyRequests {
			t.Fatalf("downstream error status = %d, want %d", got, http.StatusTooManyRequests)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for error stream chunk")
	}

	// Wait for stream teardown (including deferred drop) before asserting disconnectCh is silent.
	for range result.Chunks {
	}
	select {
	case errDisconnect, ok := <-disconnectCh:
		t.Fatalf("downstream disconnect notified before error forwarding completed: ok=%v err=%v", ok, errDisconnect)
	default:
	}
}

func TestCodexWebsocketsExecuteStreamPassesThroughResponseFailedForDownstreamWebsocket(t *testing.T) {
	previousLevel := log.GetLevel()
	log.SetLevel(log.InfoLevel)
	hook := logtest.NewLocal(log.StandardLogger())
	t.Cleanup(func() {
		hook.Reset()
		log.SetLevel(previousLevel)
	})

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	const originalPromptCacheKey = "cache-response-failed"
	expectedFailedPayload := []byte(`{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"type":"server_error","message":"upstream failed for cache-response-failed:0"}}}`)
	upstreamPromptCacheKeyCh := make(chan string, 1)
	done := make(chan struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		_, upstreamPayload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		upstreamPromptCacheKey := strings.TrimSpace(ojson.GetBytes(upstreamPayload, "prompt_cache_key").String())
		if upstreamPromptCacheKey != originalPromptCacheKey {
			t.Errorf("upstream prompt_cache_key changed: %s", upstreamPayload)
			return
		}
		upstreamPromptCacheKeyCh <- upstreamPromptCacheKey
		failedPayload := []byte(fmt.Sprintf(`{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"type":"server_error","message":%q}}}`, "upstream failed for "+upstreamPromptCacheKey+":0"))
		if errWrite := conn.WriteMessage(websocket.TextMessage, failedPayload); errWrite != nil {
			t.Errorf("write response.failed websocket message: %v", errWrite)
			return
		}
		<-done
	}))
	defer server.Close()
	defer close(done)

	exec := NewCodexWebsocketsExecutor(&config.Config{
		SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll},
		Routing:   config.RoutingConfig{SessionAffinity: true},
		Codex:     config.CodexConfig{StreamBootstrapBuffering: true},
	})
	sessionID := "sess-response-failed-downstream"
	defer exec.CloseExecutionSession(sessionID)
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	if disconnectCh == nil {
		t.Fatal("expected disconnect channel")
	}

	auth := &cliproxyauth.Auth{ID: "auth-response-failed", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","prompt_cache_key":"cache-response-failed","input":[{"type":"message","role":"user","content":"hello"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}
	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())

	result, err := exec.ExecuteStream(ctx, auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}
	var upstreamPromptCacheKey string
	select {
	case upstreamPromptCacheKey = <-upstreamPromptCacheKeyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream prompt cache key")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before response.failed chunk")
		}
		if chunk.Err != nil {
			t.Fatalf("response.failed chunk error = %v", chunk.Err)
		}
		if !bytes.Equal(bytes.TrimSpace(chunk.Payload), expectedFailedPayload) {
			t.Fatalf("response.failed chunk = %q, want %q", chunk.Payload, expectedFailedPayload)
		}
		if chunk.ResultErr == nil {
			t.Fatal("response.failed chunk ResultErr = nil")
		}
		if statusErr, ok := chunk.ResultErr.(cliproxyexecutor.StatusError); !ok || statusErr.StatusCode() != http.StatusBadGateway {
			t.Fatalf("response.failed result error = %v, want status %d", chunk.ResultErr, http.StatusBadGateway)
		}
		if !strings.Contains(chunk.ResultErr.Error(), upstreamPromptCacheKey) {
			t.Fatalf("response.failed result error = %v, want upstream prompt cache key", chunk.ResultErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for response.failed chunk")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if ok {
			t.Fatalf("unexpected chunk after response.failed: payload=%q err=%v result_err=%v", chunk.Payload, chunk.Err, chunk.ResultErr)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("stream did not close after response.failed")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation = %d, want 1", got)
	}
	select {
	case errRead, ok := <-disconnectCh:
		t.Fatalf("unexpected disconnect signal ok=%t err=%v", ok, errRead)
	default:
	}
	entries := hook.AllEntries()
	for _, entry := range entries {
		if strings.Contains(entry.Message, "reason=response_failed") {
			return
		}
	}
	t.Fatal("expected response.failed lifecycle log entry")
}

func TestCodexWebsocketsExecuteStreamTerminatesOnEmptyResponseIncompleteForDownstreamWebsocket(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	incompletePayload := []byte(`{"type":"response.incomplete","response":{"id":"resp-1","status":"incomplete","incomplete_details":{"reason":"content_filter"},"tool_usage":{"image_gen":{"input_tokens":3,"output_tokens":4,"total_tokens":7}},"usage":{"input_tokens":10,"output_tokens":0,"total_tokens":10}}}`)
	upstreamClosed := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		if errWrite := conn.WriteMessage(websocket.TextMessage, incompletePayload); errWrite != nil {
			t.Errorf("write response.incomplete websocket message: %v", errWrite)
			return
		}
		_, _, errRead := conn.ReadMessage()
		upstreamClosed <- errRead
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-response-incomplete-downstream"
	defer exec.CloseExecutionSession(sessionID)
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	auth := &cliproxyauth.Auth{ID: "auth-response-incomplete", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	usagePlugin := &captureCodexUsagePlugin{records: make(chan usage.Record, 4)}
	usage.RegisterNamedPlugin("codex-websocket-response-incomplete", usagePlugin)
	t.Cleanup(func() {
		usage.RegisterNamedPlugin("codex-websocket-response-incomplete", &captureCodexUsagePlugin{records: nil})
	})
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ctx = cliproxyexecutor.WithDownstreamWebsocket(ctx)

	result, err := exec.ExecuteStream(ctx, auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before empty response.incomplete error chunk")
		}
		if chunk.Err == nil {
			t.Fatalf("empty response.incomplete chunk Err = nil, payload=%q", chunk.Payload)
		}
		if got := statusCodeFromTestError(t, chunk.Err); got != http.StatusBadGateway {
			t.Fatalf("empty response.incomplete status = %d, want %d", got, http.StatusBadGateway)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for empty response.incomplete chunk")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if ok {
			t.Fatalf("unexpected chunk after empty response.incomplete: payload=%q err=%v result_err=%v", chunk.Payload, chunk.Err, chunk.ResultErr)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("stream did not close after empty response.incomplete")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation = %d, want 1", got)
	}
	select {
	case errRead := <-upstreamClosed:
		if errRead == nil {
			t.Fatal("upstream connection remained open after empty response.incomplete")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("upstream connection was not dropped after empty response.incomplete")
	}
	select {
	case errDisconnect, ok := <-disconnectCh:
		t.Fatalf("unexpected downstream disconnect signal ok=%t err=%v", ok, errDisconnect)
	default:
	}
	for {
		select {
		case record := <-usagePlugin.records:
			if record.Provider != "codex" || record.AuthID != auth.ID {
				continue
			}
			if !record.Failed {
				t.Fatal("empty response.incomplete usage record was successful")
			}
			if record.Detail.InputTokens != 10 || record.Detail.OutputTokens != 0 || record.Detail.TotalTokens != 10 {
				t.Fatalf("empty response.incomplete usage = %+v", record.Detail)
			}
			return
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for empty response.incomplete usage failure")
		}
	}
}

func TestCodexWebsocketsExecuteStreamRecreatesConnectionWhenAuthChanges(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var connectionCount atomic.Int32
	authHeaders := make(chan string, 2)
	payloads := make(chan []byte, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connectionIndex := connectionCount.Add(1)
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		defer func() { _ = conn.Close() }()
		authHeaders <- r.Header.Get("Authorization")

		for {
			_, payload, errRead := conn.ReadMessage()
			if errRead != nil {
				return
			}
			payloads <- bytes.Clone(payload)
			completed := []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp-%d","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`, connectionIndex))
			if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
				t.Errorf("write completed websocket message: %v", errWrite)
				return
			}
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-auth-switch"
	defer exec.CloseExecutionSession(sessionID)
	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}
	authA := &cliproxyauth.Auth{ID: "auth-a", Attributes: map[string]string{"api_key": "token-a", "base_url": server.URL}}
	authB := &cliproxyauth.Auth{ID: "auth-b", Attributes: map[string]string{"api_key": "token-b", "base_url": server.URL}}

	firstPayload := []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"first"}]}`)
	firstResult, errFirst := exec.ExecuteStream(ctx, authA, cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: firstPayload}, opts)
	if errFirst != nil {
		t.Fatalf("first ExecuteStream() error = %v", errFirst)
	}
	for chunk := range firstResult.Chunks {
		if chunk.Err != nil {
			t.Fatalf("first stream error = %v", chunk.Err)
		}
	}

	incrementalPayload := []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","role":"user","content":"second"}]}`)
	if result, errSwitch := exec.ExecuteStream(ctx, authB, cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: incrementalPayload}, opts); errSwitch == nil {
		if result != nil {
			for range result.Chunks {
			}
		}
		t.Fatal("auth switch with previous_response_id must require transcript replay")
	} else {
		var replayRequired interface {
			CodexWebsocketReplayRequired() bool
		}
		if !errors.As(errSwitch, &replayRequired) || replayRequired == nil || !replayRequired.CodexWebsocketReplayRequired() {
			t.Fatalf("auth switch error = %v, want replay-required marker", errSwitch)
		}
	}

	replayPayload := []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"first"},{"type":"message","role":"assistant","content":"done"},{"type":"message","role":"user","content":"second"}]}`)
	replayResult, errReplay := exec.ExecuteStream(ctx, authB, cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: replayPayload}, opts)
	if errReplay != nil {
		t.Fatalf("replay ExecuteStream() error = %v", errReplay)
	}
	for chunk := range replayResult.Chunks {
		if chunk.Err != nil {
			t.Fatalf("replay stream error = %v", chunk.Err)
		}
	}

	if got := connectionCount.Load(); got != 2 {
		t.Fatalf("upstream connection count = %d, want 2", got)
	}
	for i, want := range []string{"Bearer token-a", "Bearer token-b"} {
		select {
		case got := <-authHeaders:
			if got != want {
				t.Fatalf("connection %d Authorization = %q, want %q", i+1, got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for connection %d headers", i+1)
		}
	}
	for i := range 2 {
		select {
		case payload := <-payloads:
			if i == 1 && ojson.GetBytes(payload, "previous_response_id").Exists() {
				t.Fatalf("replay payload retained previous_response_id: %s", payload)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for upstream payload %d", i+1)
		}
	}
	select {
	case payload := <-payloads:
		t.Fatalf("stale incremental payload reached upstream: %s", payload)
	default:
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation = %d, want 1", got)
	}
}

func TestCodexWebsocketsExecuteStreamSurfacesResponseFailedForNonWebsocket(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	done := make(chan struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Errorf("read upstream websocket message: %v", errRead)
			return
		}
		failedPayload := []byte(`{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"type":"invalid_request_error","message":"bad request"}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, failedPayload); errWrite != nil {
			t.Errorf("write response.failed websocket message: %v", errWrite)
			return
		}
		<-done
	}))
	defer server.Close()
	defer close(done)

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
	}

	result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed before response.failed error")
		}
		if chunk.Err == nil {
			t.Fatalf("response.failed chunk Err = nil, payload=%q", chunk.Payload)
		}
		if got := statusCodeFromTestError(t, chunk.Err); got != http.StatusBadRequest {
			t.Fatalf("status = %d, want %d; err=%v", got, http.StatusBadRequest, chunk.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for response.failed error")
	}
}

func TestCodexWebsocketsExecuteStreamHandlesResponseIncompleteForNonWebsocket(t *testing.T) {
	t.Run("empty incomplete returns 502 error", func(t *testing.T) {
		upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		releaseUpstream := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				t.Errorf("upgrade websocket: %v", err)
				return
			}
			defer func() { _ = conn.Close() }()

			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				t.Errorf("read upstream websocket message: %v", errRead)
				return
			}
			incompletePayload := []byte(`{"type":"response.incomplete","response":{"id":"resp-1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"usage":{"input_tokens":10,"output_tokens":0,"total_tokens":10}}}`)
			if errWrite := conn.WriteMessage(websocket.TextMessage, incompletePayload); errWrite != nil {
				t.Errorf("write response.incomplete websocket message: %v", errWrite)
				return
			}
			<-releaseUpstream
		}))
		defer server.Close()
		defer close(releaseUpstream)

		exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
		auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
		req := cliproxyexecutor.Request{
			Model:   "gpt-5-codex",
			Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`),
		}
		opts := cliproxyexecutor.Options{
			SourceFormat:   sdktranslator.FromString("openai-response"),
			ResponseFormat: sdktranslator.FromString("openai-response"),
		}

		result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
		if err != nil {
			t.Fatalf("ExecuteStream() error = %v", err)
		}

		select {
		case chunk, ok := <-result.Chunks:
			if !ok {
				t.Fatal("stream closed before empty response.incomplete error")
			}
			if len(bytes.TrimSpace(chunk.Payload)) != 0 || chunk.ResultErr != nil || chunk.Err == nil {
				t.Fatalf("empty response.incomplete chunk = payload %q err=%v result_err=%v", chunk.Payload, chunk.Err, chunk.ResultErr)
			}
			if got := statusCodeFromTestError(t, chunk.Err); got != http.StatusBadGateway {
				t.Fatalf("empty response.incomplete status = %d, want %d", got, http.StatusBadGateway)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("timed out waiting for empty response.incomplete error")
		}
	})

	t.Run("non-empty incomplete streams with Incomplete=true", func(t *testing.T) {
		upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		releaseUpstream := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				t.Errorf("upgrade websocket: %v", err)
				return
			}
			defer func() { _ = conn.Close() }()

			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				t.Errorf("read upstream websocket message: %v", errRead)
				return
			}
			frames := [][]byte{
				[]byte(`{"type":"response.output_text.delta","delta":"partial"}`),
				[]byte(`{"type":"response.incomplete","response":{"id":"resp-1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"partial"}]}]}}`),
			}
			for _, frame := range frames {
				if errWrite := conn.WriteMessage(websocket.TextMessage, frame); errWrite != nil {
					t.Errorf("write websocket frame: %v", errWrite)
					return
				}
			}
			<-releaseUpstream
		}))
		defer server.Close()
		defer close(releaseUpstream)

		exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
		auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
		req := cliproxyexecutor.Request{
			Model:   "gpt-5-codex",
			Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`),
		}
		opts := cliproxyexecutor.Options{
			SourceFormat:   sdktranslator.FromString("openai-response"),
			ResponseFormat: sdktranslator.FromString("openai-response"),
		}

		result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
		if err != nil {
			t.Fatalf("ExecuteStream() error = %v", err)
		}

		sawIncomplete := false
		for chunk := range result.Chunks {
			if chunk.Err != nil {
				t.Fatalf("unexpected error on non-empty response.incomplete: %v", chunk.Err)
			}
			if chunk.Incomplete {
				sawIncomplete = true
			}
		}
		if !sawIncomplete {
			t.Fatal("expected Incomplete=true chunk for non-empty response.incomplete")
		}
	})
}

func TestCodexWebsocketsExecutePreviousResponseNotFoundDropsQuietly(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Fatalf("request path = %s, want /responses", r.URL.Path)
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade websocket: %v", err)
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read upstream websocket message: %v", errRead)
		}
		errPayload := []byte(`{"type":"error","error":{"code":"previous_response_not_found","message":"previous response with id 'resp-1' not found"}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, errPayload); errWrite != nil {
			t.Fatalf("write websocket error: %v", errWrite)
		}
		if _, _, errRead := conn.ReadMessage(); errRead == nil {
			t.Error("expected client to close upstream websocket")
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-previous-response-missing"
	defer exec.CloseExecutionSession(sessionID)
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	if disconnectCh == nil {
		t.Fatal("expected disconnect channel")
	}

	auth := &cliproxyauth.Auth{Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-1"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	if _, err := exec.Execute(context.Background(), auth, req, opts); err == nil || !strings.Contains(err.Error(), "previous_response_not_found") {
		t.Fatalf("Execute() error = %v, want previous_response_not_found", err)
	} else if statusErr, ok := err.(interface{ StatusCode() int }); !ok || statusErr.StatusCode() != http.StatusBadRequest {
		t.Fatalf("Execute() error = %v, want status %d", err, http.StatusBadRequest)
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation = %d, want 1", got)
	}
	select {
	case errRead, ok := <-disconnectCh:
		t.Fatalf("unexpected disconnect signal ok=%t err=%v", ok, errRead)
	default:
	}
}

func TestCodexWebsocketsExecuteStreamRecoverableUpstreamErrorDropsQuietly(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Fatalf("request path = %s, want /responses", r.URL.Path)
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade websocket: %v", err)
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read upstream websocket message: %v", errRead)
		}
		errPayload := []byte(`{"type":"error","error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"rate limited"}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, errPayload); errWrite != nil {
			t.Fatalf("write websocket error: %v", errWrite)
		}
		if _, _, errRead := conn.ReadMessage(); errRead == nil {
			t.Error("expected client to close upstream websocket")
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-recoverable-upstream-error"
	defer exec.CloseExecutionSession(sessionID)
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	if disconnectCh == nil {
		t.Fatal("expected disconnect channel")
	}

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","id":"msg-1"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}
	if result == nil || result.Chunks == nil {
		t.Fatal("expected stream result")
	}

	var chunk cliproxyexecutor.StreamChunk
	select {
	case chunk = <-result.Chunks:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream error chunk")
	}
	if chunk.Err == nil {
		t.Fatalf("stream chunk error = nil, want 429")
	}
	status, ok := chunk.Err.(interface{ StatusCode() int })
	if !ok || status.StatusCode() != http.StatusTooManyRequests {
		t.Fatalf("stream chunk error = %T %v, want 429 status", chunk.Err, chunk.Err)
	}
	select {
	case _, streamOpen := <-result.Chunks:
		if streamOpen {
			t.Fatal("stream returned another chunk after terminal error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream cleanup")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation = %d, want 1", got)
	}
	select {
	case errRead, ok := <-disconnectCh:
		t.Fatalf("unexpected disconnect signal ok=%t err=%v", ok, errRead)
	default:
	}
}

func TestCodexWebsocketsUpstreamDisconnectChanSignalsOnInvalidate(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
	sessionID := "sess-1"
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	if disconnectCh == nil {
		t.Fatal("expected disconnect channel")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 0 {
		t.Fatalf("initial upstream generation = %d, want 0", got)
	}

	sess := exec.getOrCreateSession(sessionID)
	if sess == nil {
		t.Fatal("expected session")
	}
	sess.connMu.Lock()
	sess.conn = conn
	sess.authID = "auth-1"
	sess.wsURL = "ws://example.test/responses"
	sess.readerConn = conn
	sess.connMu.Unlock()

	upstreamErr := errors.New("upstream gone")
	exec.dropUpstreamConn(sess, conn, "test_invalidate", upstreamErr, codexDropNotifyDownstream)

	select {
	case errRead, ok := <-disconnectCh:
		if !ok {
			t.Fatal("expected disconnect channel to deliver error")
		}
		if errRead == nil || errRead.Error() != upstreamErr.Error() {
			t.Fatalf("disconnect error = %v, want %v", errRead, upstreamErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for disconnect signal")
	}

	signalDisconnect := func(err error) {
		sess.connMu.Lock()
		sess.conn = conn
		sess.readerConn = conn
		sess.connMu.Unlock()
		exec.dropUpstreamConn(sess, conn, "test_invalidate", err, codexDropNotifyDownstream)
	}
	nextErr := errors.New("upstream gone again")
	signalDisconnect(nextErr)
	select {
	case errRead := <-disconnectCh:
		if errRead == nil || errRead.Error() != nextErr.Error() {
			t.Fatalf("second disconnect error = %v, want %v", errRead, nextErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for second disconnect signal")
	}

	signalDisconnect(errors.New("superseded disconnect"))
	latestErr := errors.New("latest disconnect")
	signalDisconnect(latestErr)
	select {
	case errRead := <-disconnectCh:
		if errRead == nil || errRead.Error() != latestErr.Error() {
			t.Fatalf("queued disconnect error = %v, want latest %v", errRead, latestErr)
		}
		event, ok := errRead.(interface{ UpstreamDisconnectGeneration() uint64 })
		if !ok || event.UpstreamDisconnectGeneration() != 4 {
			t.Fatalf("queued disconnect generation = %v, want 4", event)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for latest queued disconnect signal")
	}
}

func TestCodexWebsocketsDropUpstreamConnQuietlyDoesNotSignalDisconnect(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	sessionID := "sess-quiet"
	defer exec.CloseExecutionSession(sessionID)
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	if disconnectCh == nil {
		t.Fatal("expected disconnect channel")
	}

	sess := exec.getOrCreateSession(sessionID)
	if sess == nil {
		t.Fatal("expected session")
	}
	sess.connMu.Lock()
	sess.conn = conn
	sess.authID = "auth-1"
	sess.wsURL = "ws://example.test/responses"
	sess.readerConn = conn
	sess.connMu.Unlock()

	exec.dropUpstreamConn(sess, conn, "upstream_disconnected", errors.New("idle timeout"), codexDropQuiet)

	select {
	case errRead, ok := <-disconnectCh:
		t.Fatalf("unexpected disconnect signal ok=%t err=%v", ok, errRead)
	default:
	}

	sess.connMu.Lock()
	current := sess.conn
	readerConn := sess.readerConn
	sess.connMu.Unlock()
	if current != nil || readerConn != nil {
		t.Fatalf("expected upstream connection to be cleared")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation after quiet drop = %d, want 1", got)
	}
}

func TestCodexWebsocketsDropUpstreamSessionQuietly(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	sessionID := "sess-drop-session"
	defer exec.CloseExecutionSession(sessionID)
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	if disconnectCh == nil {
		t.Fatal("expected disconnect channel")
	}
	sess := exec.getOrCreateSession(sessionID)
	if sess == nil {
		t.Fatal("expected session")
	}
	sess.connMu.Lock()
	sess.conn = conn
	sess.authID = "auth-1"
	sess.wsURL = "ws://example.test/responses"
	sess.readerConn = conn
	sess.connMu.Unlock()

	exec.DropUpstreamSession(sessionID, "compact_replay")

	select {
	case errRead, ok := <-disconnectCh:
		t.Fatalf("unexpected disconnect signal ok=%t err=%v", ok, errRead)
	default:
	}
	sess.connMu.Lock()
	current := sess.conn
	readerConn := sess.readerConn
	sess.connMu.Unlock()
	if current != nil || readerConn != nil {
		t.Fatalf("expected upstream connection to be cleared")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation after session drop = %d, want 1", got)
	}
}

func TestCodexAutoExecutorDropUpstreamSessionForwardsToWebsocketExecutor(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	exec := NewCodexAutoExecutor(&config.Config{})
	sessionID := "sess-auto-drop-session"
	defer exec.CloseExecutionSession(sessionID)
	disconnectCh := exec.UpstreamDisconnectChan(sessionID)
	if disconnectCh == nil {
		t.Fatal("expected disconnect channel")
	}
	sess := exec.wsExec.getOrCreateSession(sessionID)
	if sess == nil {
		t.Fatal("expected websocket session")
	}
	sess.connMu.Lock()
	sess.conn = conn
	sess.authID = "auth-1"
	sess.wsURL = "ws://example.test/responses"
	sess.readerConn = conn
	sess.connMu.Unlock()

	exec.DropUpstreamSession(sessionID, "compact_replay")

	select {
	case errRead, ok := <-disconnectCh:
		t.Fatalf("unexpected disconnect signal ok=%t err=%v", ok, errRead)
	default:
	}
	sess.connMu.Lock()
	current := sess.conn
	readerConn := sess.readerConn
	sess.connMu.Unlock()
	if current != nil || readerConn != nil {
		t.Fatalf("expected upstream connection to be cleared")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation after auto session drop = %d, want 1", got)
	}
}

func TestCloseCodexWebsocketSessionSignalsActiveReader(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	sess := &codexWebsocketSession{sessionID: "sess-close-active"}
	readCh := make(chan codexWebsocketRead, 1)
	sess.connMu.Lock()
	sess.conn = conn
	sess.authID = "auth-1"
	sess.wsURL = "ws://example.test/responses"
	sess.readerConn = conn
	sess.connMu.Unlock()
	sess.setActive(conn, readCh)

	closeCodexWebsocketSession(sess, "test_close")

	select {
	case ev, ok := <-readCh:
		if !ok {
			t.Fatalf("expected active reader error before close")
		}
		if ev.err == nil || !strings.Contains(ev.err.Error(), "execution session closed") {
			t.Fatalf("active reader error = %v, want execution session closed", ev.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for active reader close signal")
	}

	sess.connMu.Lock()
	current := sess.conn
	readerConn := sess.readerConn
	sess.connMu.Unlock()
	if current != nil || readerConn != nil {
		t.Fatalf("expected session websocket connection to be cleared")
	}
}

func TestReadCodexWebsocketMessageDrainsBufferedPayloadAfterActiveDone(t *testing.T) {
	conn := &websocket.Conn{}
	sess := &codexWebsocketSession{sessionID: "sess-buffered-active-done"}
	readCh := make(chan codexWebsocketRead, 2)
	sess.connMu.Lock()
	sess.conn = conn
	sess.readerConn = conn
	sess.connMu.Unlock()
	sess.setActive(conn, readCh)

	readCh <- codexWebsocketRead{conn: conn, msgType: websocket.TextMessage, payload: []byte(`{"type":"response.completed"}`)}
	sess.closeActiveReadForConn(conn, errors.New("upstream closed"))

	msgType, payload, err := readCodexWebsocketMessage(context.Background(), sess, conn, readCh)
	if err != nil {
		t.Fatalf("readCodexWebsocketMessage() error = %v", err)
	}
	if msgType != websocket.TextMessage {
		t.Fatalf("message type = %d, want text", msgType)
	}
	if string(payload) != `{"type":"response.completed"}` {
		t.Fatalf("payload = %s, want buffered completed", payload)
	}

	_, _, err = readCodexWebsocketMessage(context.Background(), sess, conn, readCh)
	if err == nil || !strings.Contains(err.Error(), "upstream closed") {
		t.Fatalf("second read error = %v, want upstream closed", err)
	}
}

func TestReadCodexWebsocketMessagePreservesClosedErrorWhenBufferFull(t *testing.T) {
	conn := &websocket.Conn{}
	sess := &codexWebsocketSession{sessionID: "sess-buffered-full-active-done"}
	readCh := make(chan codexWebsocketRead, 1)
	sess.connMu.Lock()
	sess.conn = conn
	sess.readerConn = conn
	sess.connMu.Unlock()
	sess.setActive(conn, readCh)

	readCh <- codexWebsocketRead{conn: conn, msgType: websocket.TextMessage, payload: []byte(`{"type":"response.created"}`)}
	sess.closeActiveReadForConn(conn, errors.New("upstream closed"))

	msgType, payload, err := readCodexWebsocketMessage(context.Background(), sess, conn, readCh)
	if err != nil {
		t.Fatalf("readCodexWebsocketMessage() error = %v", err)
	}
	if msgType != websocket.TextMessage {
		t.Fatalf("message type = %d, want text", msgType)
	}
	if string(payload) != `{"type":"response.created"}` {
		t.Fatalf("payload = %s, want buffered created", payload)
	}

	_, _, err = readCodexWebsocketMessage(context.Background(), sess, conn, readCh)
	if err == nil || !strings.Contains(err.Error(), "upstream closed") {
		t.Fatalf("second read error = %v, want preserved upstream closed", err)
	}
}

func TestReadCodexWebsocketMessagePrefersTerminalErrorOverUpstreamReset(t *testing.T) {
	conn := &websocket.Conn{}
	sess := &codexWebsocketSession{sessionID: "sess-terminal-over-reset"}
	readCh := make(chan codexWebsocketRead, 1)
	sess.connMu.Lock()
	sess.conn = conn
	sess.readerConn = conn
	sess.connMu.Unlock()
	sess.setActive(conn, readCh)

	sess.closeActiveReadForConn(conn, codexWebsocketUpstreamResetError{cause: errors.New("read tcp: i/o timeout")})
	sessionClosedErr := errors.New("codex websockets executor: execution session closed")
	sess.markSessionError(sessionClosedErr)

	_, _, err := readCodexWebsocketMessage(context.Background(), sess, conn, readCh)
	if err == nil || !strings.Contains(err.Error(), "execution session closed") {
		t.Fatalf("read error = %v, want execution session closed", err)
	}
	var replayRequired interface {
		CodexWebsocketReplayRequired() bool
	}
	if errors.As(err, &replayRequired) && replayRequired != nil && replayRequired.CodexWebsocketReplayRequired() {
		t.Fatalf("read error = %v, must not be replay-required marker", err)
	}
}

func TestCloseExecutionSessionOverridesDroppedUpstreamReset(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer func() { _ = conn.Close() }()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-close-after-drop"
	sess := exec.getOrCreateSession(sessionID)
	readCh := make(chan codexWebsocketRead, 1)
	sess.connMu.Lock()
	sess.conn = conn
	sess.readerConn = conn
	sess.authID = "auth-1"
	sess.wsURL = wsURL
	sess.connMu.Unlock()
	sess.setActive(conn, readCh)

	resetErr := codexWebsocketUpstreamResetError{cause: errors.New("read tcp: i/o timeout")}
	exec.dropUpstreamConn(sess, conn, "upstream_disconnected", resetErr, codexDropQuiet)
	sess.closeActiveReadForConn(conn, resetErr)
	exec.CloseExecutionSession(sessionID)

	_, _, err = readCodexWebsocketMessage(context.Background(), sess, conn, readCh)
	if err == nil || !strings.Contains(err.Error(), "execution session closed") {
		t.Fatalf("read error = %v, want execution session closed", err)
	}
	var upstreamReset codexWebsocketUpstreamResetError
	if errors.As(err, &upstreamReset) {
		t.Fatalf("read error = %v, must not expose upstream reset after session close", err)
	}
	var replayRequired interface {
		CodexWebsocketReplayRequired() bool
	}
	if errors.As(err, &replayRequired) && replayRequired != nil && replayRequired.CodexWebsocketReplayRequired() {
		t.Fatalf("read error = %v, must not be replay-required marker", err)
	}
}

func TestCodexWebsocketsExecuteSendErrorWithPreviousResponseIDRequiresReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	accepted := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		accepted <- struct{}{}
		msgType, _, errRead := conn.ReadMessage()
		if errRead != nil {
			return
		}
		if msgType != websocket.TextMessage {
			t.Errorf("message type = %d, want text", msgType)
			return
		}
		completed := []byte(`{"type":"response.completed","response":{"id":"resp-retry","output":[]}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	staleConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial stale websocket: %v", err)
	}
	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stale websocket accept")
	}
	if errClose := staleConn.Close(); errClose != nil {
		t.Fatalf("close stale websocket: %v", errClose)
	}

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-execute-send-replay-required"
	defer exec.CloseExecutionSession(sessionID)
	sess := exec.getOrCreateSession(sessionID)
	sess.connMu.Lock()
	sess.conn = staleConn
	sess.connCloser = newWebsocketConnectionCloser(staleConn)
	sess.readerConn = staleConn
	sess.authID = "auth-1"
	sess.wsURL = wsURL + "/responses"
	sess.connMu.Unlock()

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	_, err = exec.Execute(context.Background(), auth, req, opts)
	if err == nil {
		t.Fatalf("Execute() error = nil, want replay-required error")
	}
	var replayRequired interface {
		CodexWebsocketReplayRequired() bool
	}
	if !errors.As(err, &replayRequired) || replayRequired == nil || !replayRequired.CodexWebsocketReplayRequired() {
		t.Fatalf("Execute() error = %v, want replay-required marker", err)
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation after send error = %d, want 1", got)
	}
	select {
	case <-accepted:
		t.Fatalf("unexpected retry dial with stale previous_response_id")
	default:
	}
}

func TestCodexWebsocketsExecuteStreamSendErrorWithPreviousResponseIDRequiresReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	accepted := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		accepted <- struct{}{}
		msgType, _, errRead := conn.ReadMessage()
		if errRead != nil {
			return
		}
		if msgType != websocket.TextMessage {
			t.Errorf("message type = %d, want text", msgType)
			return
		}
		completed := []byte(`{"type":"response.completed","response":{"id":"resp-retry","output":[]}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	staleConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial stale websocket: %v", err)
	}
	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stale websocket accept")
	}
	if errClose := staleConn.Close(); errClose != nil {
		t.Fatalf("close stale websocket: %v", errClose)
	}

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-send-replay-required"
	defer exec.CloseExecutionSession(sessionID)
	sess := exec.getOrCreateSession(sessionID)
	sess.connMu.Lock()
	sess.conn = staleConn
	sess.connCloser = newWebsocketConnectionCloser(staleConn)
	sess.readerConn = staleConn
	sess.authID = "auth-1"
	sess.wsURL = wsURL + "/responses"
	sess.connMu.Unlock()

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	_, err = exec.ExecuteStream(context.Background(), auth, req, opts)
	if err == nil {
		t.Fatalf("ExecuteStream() error = nil, want replay-required error")
	}
	var replayRequired interface {
		CodexWebsocketReplayRequired() bool
	}
	if !errors.As(err, &replayRequired) || replayRequired == nil || !replayRequired.CodexWebsocketReplayRequired() {
		t.Fatalf("ExecuteStream() error = %v, want replay-required marker", err)
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation after send error = %d, want 1", got)
	}
	select {
	case <-accepted:
		t.Fatalf("unexpected retry dial with stale previous_response_id")
	default:
	}
}

func TestCodexWebsocketsExecuteStreamSendRetryReturnsHandshakeHeaders(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	accepted := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers := make(http.Header)
		headers.Set("X-Codex-Turn-State", "state-retry")
		conn, err := upgrader.Upgrade(w, r, headers)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		accepted <- struct{}{}
		msgType, _, errRead := conn.ReadMessage()
		if errRead != nil {
			return
		}
		if msgType != websocket.TextMessage {
			t.Errorf("message type = %d, want text", msgType)
			return
		}
		completed := []byte(`{"type":"response.completed","response":{"id":"resp-retry","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	staleConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial stale websocket: %v", err)
	}
	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stale websocket accept")
	}
	if errClose := staleConn.Close(); errClose != nil {
		t.Fatalf("close stale websocket: %v", errClose)
	}

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-send-retry-headers"
	defer exec.CloseExecutionSession(sessionID)
	sess := exec.getOrCreateSession(sessionID)
	sess.connMu.Lock()
	sess.conn = staleConn
	sess.connCloser = newWebsocketConnectionCloser(staleConn)
	sess.readerConn = staleConn
	sess.authID = "auth-1"
	sess.wsURL = wsURL + "/responses"
	sess.connMu.Unlock()

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","id":"msg-1"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}
	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())

	result, err := exec.ExecuteStream(ctx, auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}
	if got := result.Headers.Get("X-Codex-Turn-State"); got != "state-retry" {
		t.Fatalf("retry handshake turn-state = %q, want state-retry", got)
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("stream chunk error = %v", chunk.Err)
		}
	}
}

func TestCodexWebsocketsExecuteStreamCarriesRecreatedHandshakeHeadersIntoReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	accepted := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers := make(http.Header)
		headers.Set("X-Codex-Turn-State", "state-recreated")
		conn, err := upgrader.Upgrade(w, r, headers)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		accepted <- struct{}{}
		for range 2 {
			msgType, _, errRead := conn.ReadMessage()
			if errRead != nil {
				return
			}
			if msgType != websocket.TextMessage {
				t.Errorf("message type = %d, want text", msgType)
				return
			}
			completed := []byte(`{"type":"response.completed","response":{"id":"resp-replay","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
			if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
				t.Errorf("write completed websocket message: %v", errWrite)
				return
			}
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-recreated-replay-headers"
	defer exec.CloseExecutionSession(sessionID)
	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}
	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())

	requestWithPreviousResponse := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"type":"response.create","model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}
	_, err := exec.ExecuteStream(ctx, auth, requestWithPreviousResponse, opts)
	if err == nil {
		t.Fatal("ExecuteStream() error = nil, want replay-required error")
	}
	var replayRequired interface {
		CodexWebsocketReplayRequired() bool
	}
	if !errors.As(err, &replayRequired) || replayRequired == nil || !replayRequired.CodexWebsocketReplayRequired() {
		t.Fatalf("ExecuteStream() error = %v, want replay-required marker", err)
	}

	replayRequest := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","id":"msg-1"},{"type":"message","id":"msg-2"}]}`),
	}
	result, err := exec.ExecuteStream(ctx, auth, replayRequest, opts)
	if err != nil {
		t.Fatalf("replay ExecuteStream() error = %v", err)
	}
	if got := result.Headers.Get("X-Codex-Turn-State"); got != "state-recreated" {
		t.Fatalf("recreated handshake turn-state = %q, want state-recreated", got)
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("stream chunk error = %v", chunk.Err)
		}
	}
	nextRequest := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","id":"msg-3"}]}`),
	}
	nextResult, err := exec.ExecuteStream(ctx, auth, nextRequest, opts)
	if err != nil {
		t.Fatalf("next ExecuteStream() error = %v", err)
	}
	if got := nextResult.Headers.Get("X-Codex-Turn-State"); got != "" {
		t.Fatalf("recreated handshake turn-state was replayed twice: %q", got)
	}
	for chunk := range nextResult.Chunks {
		if chunk.Err != nil {
			t.Fatalf("next stream chunk error = %v", chunk.Err)
		}
	}

	select {
	case <-accepted:
	default:
		t.Fatal("upstream websocket was not created")
	}
	select {
	case <-accepted:
		t.Fatal("transcript replay opened an unnecessary second websocket")
	default:
	}
}

func TestCodexWebsocketsExecuteStreamMissingUpstreamWithPreviousResponseIDRequiresReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	upstreamPayload := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetReadDeadline(time.Now().Add(250 * time.Millisecond))
		msgType, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			return
		}
		if msgType != websocket.TextMessage {
			t.Errorf("message type = %d, want text", msgType)
			return
		}
		upstreamPayload <- bytes.Clone(payload)
		completed := []byte(`{"type":"response.completed","response":{"id":"resp-new","output":[]}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-missing-upstream-replay-required"
	defer exec.CloseExecutionSession(sessionID)
	sess := exec.getOrCreateSession(sessionID)
	sess.connMu.Lock()
	sess.upstreamGeneration = 1
	sess.conn = nil
	sess.readerConn = nil
	sess.connMu.Unlock()

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	_, err := exec.ExecuteStream(cliproxyexecutor.WithDownstreamWebsocket(context.Background()), auth, req, opts)
	if err == nil {
		t.Fatalf("ExecuteStream() error = nil, want replay-required error")
	}
	var replayRequired interface {
		CodexWebsocketReplayRequired() bool
	}
	if !errors.As(err, &replayRequired) || replayRequired == nil || !replayRequired.CodexWebsocketReplayRequired() {
		t.Fatalf("ExecuteStream() error = %v, want replay-required marker", err)
	}
	select {
	case payload := <-upstreamPayload:
		t.Fatalf("stale previous_response_id request was sent to fresh upstream: %s", payload)
	case <-time.After(300 * time.Millisecond):
	}
}

func TestCodexWebsocketsExecuteStreamReadErrorWithPreviousResponseIDRequiresReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	accepted := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		accepted <- struct{}{}
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			_ = conn.Close()
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-read-replay-required"
	defer exec.CloseExecutionSession(sessionID)

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, want stream result", err)
	}
	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket accept")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed without replay-required error")
		}
		if chunk.Err == nil {
			t.Fatalf("stream chunk error = nil, want replay-required error")
		}
		var replayRequired interface {
			CodexWebsocketReplayRequired() bool
		}
		if !errors.As(chunk.Err, &replayRequired) || replayRequired == nil || !replayRequired.CodexWebsocketReplayRequired() {
			t.Fatalf("stream chunk error = %v, want replay-required marker", chunk.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream replay-required error")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation after read error = %d, want 1", got)
	}
}

func TestCodexWebsocketsExecuteStreamReadErrorWithoutPreviousResponseIDDoesNotRequireReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	accepted := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		accepted <- struct{}{}
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			_ = conn.Close()
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-read-reset-no-replay"
	defer exec.CloseExecutionSession(sessionID)

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","id":"msg-1"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, want stream result", err)
	}
	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket accept")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed without read error")
		}
		if chunk.Err == nil {
			t.Fatalf("stream chunk error = nil, want read error")
		}
		var replayRequired interface {
			CodexWebsocketReplayRequired() bool
		}
		if errors.As(chunk.Err, &replayRequired) && replayRequired != nil && replayRequired.CodexWebsocketReplayRequired() {
			t.Fatalf("stream chunk error = %v, must not be replay-required marker", chunk.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream read error")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation after read error = %d, want 1", got)
	}
}

func TestCodexWebsocketsExecuteReadErrorWithPreviousResponseIDRequiresReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	accepted := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		accepted <- struct{}{}
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			_ = conn.Close()
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-execute-read-replay-required"
	defer exec.CloseExecutionSession(sessionID)

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	errCh := make(chan error, 1)
	go func() {
		_, err := exec.Execute(context.Background(), auth, req, opts)
		errCh <- err
	}()

	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket accept")
	}

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("Execute() error = nil, want replay-required error")
		}
		var replayRequired interface {
			CodexWebsocketReplayRequired() bool
		}
		if !errors.As(err, &replayRequired) || replayRequired == nil || !replayRequired.CodexWebsocketReplayRequired() {
			t.Fatalf("Execute() error = %v, want replay-required marker", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Execute replay-required error")
	}
	if got := exec.UpstreamGeneration(sessionID); got != 1 {
		t.Fatalf("upstream generation after read error = %d, want 1", got)
	}
}

func TestCodexWebsocketsExecuteStreamUnexpectedBinaryDoesNotRequireReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	receivedRequest := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			return
		}
		receivedRequest <- struct{}{}
		if errWrite := conn.WriteMessage(websocket.BinaryMessage, []byte("unexpected")); errWrite != nil {
			t.Errorf("write binary websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-stream-binary-no-replay"
	defer exec.CloseExecutionSession(sessionID)

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, want stream result", err)
	}
	select {
	case <-receivedRequest:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket request")
	}

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed without unexpected binary error")
		}
		if chunk.Err == nil || !strings.Contains(chunk.Err.Error(), "unexpected binary message") {
			t.Fatalf("stream chunk error = %v, want unexpected binary", chunk.Err)
		}
		var replayRequired interface {
			CodexWebsocketReplayRequired() bool
		}
		if errors.As(chunk.Err, &replayRequired) && replayRequired != nil && replayRequired.CodexWebsocketReplayRequired() {
			t.Fatalf("stream chunk error = %v, must not be replay-required marker", chunk.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for unexpected binary error")
	}
}

func TestCodexWebsocketsExecuteStreamSessionCloseWithPreviousResponseIDDoesNotRequireReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	receivedRequest := make(chan struct{}, 1)
	releaseServer := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			return
		}
		receivedRequest <- struct{}{}
		<-releaseServer
	}))
	defer server.Close()
	defer close(releaseServer)

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-stream-session-close-no-replay"
	defer exec.CloseExecutionSession(sessionID)

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, want stream result", err)
	}
	select {
	case <-receivedRequest:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket request")
	}

	exec.CloseExecutionSession(sessionID)

	select {
	case chunk, ok := <-result.Chunks:
		if !ok {
			t.Fatal("stream closed without session close error")
		}
		if chunk.Err == nil || !strings.Contains(chunk.Err.Error(), "execution session closed") {
			t.Fatalf("stream chunk error = %v, want execution session closed", chunk.Err)
		}
		var replayRequired interface {
			CodexWebsocketReplayRequired() bool
		}
		if errors.As(chunk.Err, &replayRequired) && replayRequired != nil && replayRequired.CodexWebsocketReplayRequired() {
			t.Fatalf("stream chunk error = %v, must not be replay-required marker", chunk.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream session close error")
	}
}

func TestCodexWebsocketsExecuteReadCancelWithPreviousResponseIDDoesNotRequireReplay(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	receivedRequest := make(chan struct{}, 1)
	releaseServer := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			return
		}
		receivedRequest <- struct{}{}
		<-releaseServer
	}))
	defer server.Close()
	defer close(releaseServer)

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-execute-read-cancel"
	defer exec.CloseExecutionSession(sessionID)

	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","previous_response_id":"resp-1","input":[{"type":"message","id":"msg-2"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := exec.Execute(ctx, auth, req, opts)
		errCh <- err
	}()

	select {
	case <-receivedRequest:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket request")
	}
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Execute() error = %v, want context.Canceled", err)
		}
		var replayRequired interface {
			CodexWebsocketReplayRequired() bool
		}
		if errors.As(err, &replayRequired) && replayRequired != nil && replayRequired.CodexWebsocketReplayRequired() {
			t.Fatalf("Execute() error = %v, must not be replay-required marker", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Execute cancellation")
	}
}

func TestCodexWebsocketsExecuteStreamHandshakeStatusUnlocksSessionRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "bad gateway", http.StatusBadGateway)
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	sessionID := "sess-handshake-status-unlock"
	defer exec.CloseExecutionSession(sessionID)
	auth := &cliproxyauth.Auth{ID: "auth-1", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","id":"msg-1"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
		},
	}

	if _, err := exec.ExecuteStream(context.Background(), auth, req, opts); err == nil {
		t.Fatalf("first ExecuteStream() error = nil, want handshake status error")
	}

	done := make(chan error, 1)
	go func() {
		_, err := exec.ExecuteStream(context.Background(), auth, req, opts)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("second ExecuteStream() error = nil, want handshake status error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second ExecuteStream() blocked; session request mutex was not released")
	}
}

func TestCodexWebsocketsReadLoopIgnoresStaleConnErrors(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	staleConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial stale websocket: %v", err)
	}
	currentConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial current websocket: %v", err)
	}
	defer func() { _ = currentConn.Close() }()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	sessionID := "sess-stale-reader"
	defer exec.CloseExecutionSession(sessionID)
	sess := exec.getOrCreateSession(sessionID)
	if sess == nil {
		t.Fatal("expected session")
	}
	readCh := make(chan codexWebsocketRead, 1)
	defer func() {
		sess.clearActive(currentConn, readCh)
	}()
	sess.connMu.Lock()
	sess.conn = currentConn
	sess.readerConn = currentConn
	sess.connMu.Unlock()
	sess.setActive(currentConn, readCh)

	done := make(chan struct{})
	go func() {
		exec.readUpstreamLoop(sess, staleConn)
		close(done)
	}()
	if errClose := staleConn.Close(); errClose != nil {
		t.Fatalf("close stale websocket: %v", errClose)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stale read loop")
	}

	select {
	case ev, ok := <-readCh:
		t.Fatalf("unexpected stale read event ok=%t ev=%+v", ok, ev)
	default:
	}
	sess.activeMu.Lock()
	activeCh := sess.activeCh
	sess.activeMu.Unlock()
	if activeCh != readCh {
		t.Fatalf("expected active read channel to remain current")
	}
}

func TestCodexWebsocketsReadLoopKeepsCurrentConnWithoutActiveReader(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	sent := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created"}`)); errWrite != nil {
			t.Errorf("write unsolicited websocket message: %v", errWrite)
			return
		}
		sent <- struct{}{}
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	sessionID := "sess-current-no-active-reader"
	defer exec.CloseExecutionSession(sessionID)
	sess := exec.getOrCreateSession(sessionID)
	if sess == nil {
		t.Fatal("expected session")
	}
	sess.connMu.Lock()
	sess.conn = conn
	sess.readerConn = conn
	sess.connMu.Unlock()

	done := make(chan struct{})
	go func() {
		exec.readUpstreamLoop(sess, conn)
		close(done)
	}()

	select {
	case <-sent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for unsolicited upstream message")
	}
	select {
	case <-done:
		t.Fatal("read loop exited after current unsolicited message without active reader")
	case <-time.After(50 * time.Millisecond):
	}

	if errClose := conn.Close(); errClose != nil {
		t.Fatalf("close websocket: %v", errClose)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for read loop after connection close")
	}
}

func TestApplyCodexWebsocketHeadersDefaultsToCurrentResponsesBeta(t *testing.T) {
	headers := applyCodexWebsocketHeaders(context.Background(), http.Header{}, nil, "", nil, false)

	if got := headers.Get("OpenAI-Beta"); got != codexResponsesWebsocketBetaHeaderValue {
		t.Fatalf("OpenAI-Beta = %s, want %s", got, codexResponsesWebsocketBetaHeaderValue)
	}
	if got := headers.Get("User-Agent"); got != codexUserAgent {
		t.Fatalf("User-Agent = %s, want %s", got, codexUserAgent)
	}
	if !strings.HasPrefix(codexUserAgent, codexOriginator+"/") {
		t.Fatalf("default Codex User-Agent = %s, want prefix %s/", codexUserAgent, codexOriginator)
	}
	if !strings.HasPrefix(codexUserAgent, "codex-tui/") {
		t.Fatalf("default Codex User-Agent = %s, want codex-tui prefix", codexUserAgent)
	}
	if !strings.Contains(codexUserAgent, "(codex-tui;") {
		t.Fatalf("default Codex User-Agent = %s, want codex-tui suffix", codexUserAgent)
	}
	if got := headers.Get("Originator"); got != codexOriginator {
		t.Fatalf("Originator = %s, want %s", got, codexOriginator)
	}
	if got := headers.Get("Version"); got != "" {
		t.Fatalf("Version = %q, want empty", got)
	}
	if got := headers.Get("x-codex-beta-features"); got != "" {
		t.Fatalf("x-codex-beta-features = %q, want empty", got)
	}
	if got := headers.Get("X-Codex-Turn-Metadata"); got != "" {
		t.Fatalf("X-Codex-Turn-Metadata = %q, want empty", got)
	}
	if got := headers.Get("X-Client-Request-Id"); got != "" {
		t.Fatalf("X-Client-Request-Id = %q, want empty", got)
	}
}

func TestApplyCodexWebsocketHeadersDefaultsToCodexCloaking(t *testing.T) {
	tests := []struct {
		name  string
		auth  *cliproxyauth.Auth
		token string
	}{
		{
			name: "OAuth",
			auth: &cliproxyauth.Auth{
				Provider: "codex",
				Attributes: map[string]string{
					"header:User-Agent": "custom-ua",
					"header:Originator": "custom-origin",
				},
			},
		},
		{
			name: "API key",
			auth: &cliproxyauth.Auth{
				Provider: "codex",
				Attributes: map[string]string{
					"api_key":           "sk-test",
					"header:User-Agent": "custom-ua",
					"header:Originator": "custom-origin",
				},
			},
			token: "sk-test",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Config{
				CodexHeaderDefaults: config.CodexHeaderDefaults{UserAgent: "config-ua"},
			}
			ctx := contextWithGinHeaders(map[string]string{
				"User-Agent": "client-ua",
				"Originator": "client-origin",
			})
			headers := http.Header{}
			headers.Set("User-Agent", "existing-ua")
			headers.Set("Originator", "existing-origin")

			headers = applyCodexWebsocketHeaders(ctx, headers, tt.auth, tt.token, cfg, false)

			if got := headers.Get("User-Agent"); got != codexUserAgent {
				t.Fatalf("User-Agent = %q, want %q", got, codexUserAgent)
			}
			if got := headers.Get("Originator"); got != codexOriginator {
				t.Fatalf("Originator = %q, want %q", got, codexOriginator)
			}
		})
	}
}

func TestApplyCodexWebsocketHeadersPassesThroughClientIdentityHeadersWhenCloakingDisabled(t *testing.T) {
	cfg := &config.Config{Codex: config.CodexConfig{DisableCodexCloaking: true}}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	ctx := contextWithGinHeaders(map[string]string{
		"Originator":            "Codex Desktop",
		"User-Agent":            "codex_cli_rs/0.1.0",
		"Version":               "0.115.0-alpha.27",
		"X-Codex-Turn-Metadata": `{"turn_id":"turn-1"}`,
		"X-Client-Request-Id":   "019d2233-e240-7162-992d-38df0a2a0e0d",
		"session-id":            "legacy-session",
		"Thread-Id":             "thread-1",
		"X-Codex-Routing-Hint":  "route-1",
		"X-Codex-Window-Id":     "window-1",
	})

	headers := applyCodexWebsocketHeaders(ctx, nil, auth, "", cfg, true)

	if got := headers.Get("Originator"); got != "Codex Desktop" {
		t.Fatalf("Originator = %s, want %s", got, "Codex Desktop")
	}
	if got := headers.Get("User-Agent"); got != "codex_cli_rs/0.1.0" {
		t.Fatalf("User-Agent = %s, want %s", got, "codex_cli_rs/0.1.0")
	}
	if got := headers.Get("Version"); got != "0.115.0-alpha.27" {
		t.Fatalf("Version = %s, want %s", got, "0.115.0-alpha.27")
	}
	if got := headers.Get("X-Codex-Turn-Metadata"); got != `{"turn_id":"turn-1"}` {
		t.Fatalf("X-Codex-Turn-Metadata = %s, want %s", got, `{"turn_id":"turn-1"}`)
	}
	if got := headers.Get("X-Client-Request-Id"); got != "019d2233-e240-7162-992d-38df0a2a0e0d" {
		t.Fatalf("X-Client-Request-Id = %s, want %s", got, "019d2233-e240-7162-992d-38df0a2a0e0d")
	}
	if got := headerValueCaseInsensitive(headers, "session_id"); got != "" {
		t.Fatalf("unexpected session_id = %q", got)
	}
	if got := headerValueCaseInsensitive(headers, "conversation_id"); got != "" {
		t.Fatalf("unexpected conversation_id = %q", got)
	}
	for key, want := range map[string]string{"Session-Id": "legacy-session", "Thread-Id": "thread-1", "X-Codex-Routing-Hint": "route-1", "X-Codex-Window-Id": "window-1"} {
		if got := headers.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
}

func TestApplyCodexWebsocketHeadersNativeSessionCombinations(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{DisableCodexCloaking: true},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}

	tests := []struct {
		name          string
		clientHeaders map[string]string
		wantSessionID string
		wantThreadID  string
	}{
		{
			name: "both session and thread present",
			clientHeaders: map[string]string{
				"Session-Id": "sess-both",
				"Thread-Id":  "thread-both",
			},
			wantSessionID: "sess-both",
			wantThreadID:  "thread-both",
		},
		{
			name: "only session present",
			clientHeaders: map[string]string{
				"Session-Id": "sess-only",
			},
			wantSessionID: "sess-only",
			wantThreadID:  "",
		},
		{
			name: "only thread present",
			clientHeaders: map[string]string{
				"Thread-Id": "thread-only",
			},
			wantSessionID: "",
			wantThreadID:  "thread-only",
		},
		{
			name:          "neither present",
			clientHeaders: map[string]string{},
			wantSessionID: "",
			wantThreadID:  "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := contextWithGinHeaders(tt.clientHeaders)
			got := applyCodexWebsocketHeaders(ctx, nil, auth, "", cfg, true)
			if val := got.Get("Session-Id"); val != tt.wantSessionID {
				t.Errorf("Session-Id = %q, want %q", val, tt.wantSessionID)
			}
			if val := got.Get("Thread-Id"); val != tt.wantThreadID {
				t.Errorf("Thread-Id = %q, want %q", val, tt.wantThreadID)
			}
		})
	}
}

func TestApplyCodexWebsocketHeadersCanonicalizesLegacyUnderscoreSessionHeader(t *testing.T) {
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	ctx := contextWithGinHeaders(map[string]string{
		"Originator": "Codex Desktop",
		"User-Agent": "codex_cli_rs/0.1.0",
		"Session_id": "legacy-underscore-session",
	})

	headers := applyCodexWebsocketHeaders(ctx, http.Header{}, auth, "", nil, false)

	if got := headers["Session-Id"]; len(got) != 1 || got[0] != "legacy-underscore-session" {
		t.Fatalf("Session-Id = %#v, want [legacy-underscore-session]", got)
	}
	if _, ok := headers["session_id"]; ok {
		t.Fatalf("legacy session_id header reached upstream: %#v", headers)
	}
}

func TestApplyCodexWebsocketHeadersUsesConfigDefaultsForOAuth(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{DisableCodexCloaking: true},
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "my-codex-client/1.0",
			BetaFeatures: "feature-a,feature-b",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}

	headers := applyCodexWebsocketHeaders(context.Background(), http.Header{}, auth, "", cfg, false)

	if got := headers.Get("User-Agent"); got != "my-codex-client/1.0" {
		t.Fatalf("User-Agent = %s, want %s", got, "my-codex-client/1.0")
	}
	if got := headers.Get("x-codex-beta-features"); got != "feature-a,feature-b" {
		t.Fatalf("x-codex-beta-features = %s, want %s", got, "feature-a,feature-b")
	}
	if got := headers.Get("OpenAI-Beta"); got != codexResponsesWebsocketBetaHeaderValue {
		t.Fatalf("OpenAI-Beta = %s, want %s", got, codexResponsesWebsocketBetaHeaderValue)
	}
}

func TestApplyCodexWebsocketHeadersPrefersExistingHeadersOverClientAndConfig(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{DisableCodexCloaking: true},
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "config-ua",
			BetaFeatures: "config-beta",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	ctx := contextWithGinHeaders(map[string]string{
		"User-Agent":            "client-ua",
		"X-Codex-Beta-Features": "client-beta",
	})
	headers := http.Header{}
	headers.Set("User-Agent", "existing-ua")
	headers.Set("X-Codex-Beta-Features", "existing-beta")

	got := applyCodexWebsocketHeaders(ctx, headers, auth, "", cfg, false)

	if gotVal := got.Get("User-Agent"); gotVal != "existing-ua" {
		t.Fatalf("User-Agent = %s, want %s", gotVal, "existing-ua")
	}
	if gotVal := got.Get("x-codex-beta-features"); gotVal != "existing-beta" {
		t.Fatalf("x-codex-beta-features = %s, want %s", gotVal, "existing-beta")
	}
}

func TestApplyCodexWebsocketHeadersConfigUserAgentOverridesClientHeader(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{DisableCodexCloaking: true},
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "config-ua",
			BetaFeatures: "config-beta",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	ctx := contextWithGinHeaders(map[string]string{
		"User-Agent":            "client-ua",
		"X-Codex-Beta-Features": "client-beta",
	})

	headers := applyCodexWebsocketHeaders(ctx, http.Header{}, auth, "", cfg, false)

	if got := headers.Get("User-Agent"); got != "config-ua" {
		t.Fatalf("User-Agent = %s, want %s", got, "config-ua")
	}
	if got := headers.Get("x-codex-beta-features"); got != "client-beta" {
		t.Fatalf("x-codex-beta-features = %s, want %s", got, "client-beta")
	}
}

func TestApplyCodexWebsocketHeadersIgnoresConfigForAPIKeyAuth(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{DisableCodexCloaking: true},
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "config-ua",
			BetaFeatures: "config-beta",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider:   "codex",
		Attributes: map[string]string{"api_key": "sk-test"},
	}

	headers := applyCodexWebsocketHeaders(context.Background(), http.Header{}, auth, "sk-test", cfg, false)

	if got := headers.Get("User-Agent"); got != "" {
		t.Fatalf("User-Agent = %s, want empty", got)
	}
	if got := headers.Get("x-codex-beta-features"); got != "" {
		t.Fatalf("x-codex-beta-features = %q, want empty", got)
	}
	if got := headers.Get("Originator"); got != "" {
		t.Fatalf("Originator = %s, want empty", got)
	}
}

func TestApplyCodexWebsocketHeadersPreservesExplicitAPIKeyUserAgent(t *testing.T) {
	auth := &cliproxyauth.Auth{Provider: "codex", Attributes: map[string]string{"api_key": "sk-test"}}
	ctx := contextWithGinHeaders(map[string]string{"User-Agent": "api-key-client/1.0", "Originator": "explicit-origin"})

	headers := applyCodexWebsocketHeaders(ctx, http.Header{}, auth, "sk-test", nil, false)

	if got := headers.Get("User-Agent"); got != "api-key-client/1.0" {
		t.Fatalf("User-Agent = %s, want api-key-client/1.0", got)
	}
	if got := headers.Get("Originator"); got != "explicit-origin" {
		t.Fatalf("Originator = %s, want explicit-origin", got)
	}
}

func TestApplyCodexWebsocketHeadersUsesCanonicalAccountHeader(t *testing.T) {
	auth := &cliproxyauth.Auth{Provider: "codex", Metadata: map[string]any{"account_id": "acct-1"}}

	headers := applyCodexWebsocketHeaders(context.Background(), http.Header{}, auth, "", nil, false)

	if got := headerValueCaseInsensitive(headers, "ChatGPT-Account-ID"); got != "acct-1" {
		t.Fatalf("ChatGPT-Account-ID = %s, want acct-1", got)
	}
	values, ok := headers["ChatGPT-Account-ID"]
	if !ok {
		t.Fatalf("expected exact ChatGPT-Account-ID key, got %#v", headers)
	}
	if len(values) != 1 || values[0] != "acct-1" {
		t.Fatalf("ChatGPT-Account-ID values = %#v, want [acct-1]", values)
	}
}

func TestApplyCodexPromptCacheHeadersSetsCanonicalSessionID(t *testing.T) {
	req := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"prompt_cache_key":"cache-1"}`)}

	doc := ojson.NewDocString(`{"model":"gpt-5-codex"}`)
	headers, err := applyCodexPromptCacheHeadersWithContextDoc(context.Background(), "openai-response", req, doc)
	if err != nil {
		t.Fatal(err)
	}

	if got := headers["Session-Id"]; len(got) != 1 || got[0] != "cache-1" {
		t.Fatalf("Session-Id = %#v, want [cache-1]", got)
	}
	if got := headers.Get("Conversation_id"); got != "" {
		t.Fatalf("legacy Conversation_id header = %q, want empty", got)
	}
}

func TestApplyCodexPromptCacheHeadersUsesDerivedSessionUUID(t *testing.T) {
	t.Parallel()

	req := cliproxyexecutor.Request{
		Model:    "gpt-5-codex",
		Payload:  []byte(`{"input":"hello"}`),
		Metadata: map[string]any{cliproxyexecutor.DerivedSessionIDMetadataKey: "ctx:v1:derived-root"},
	}
	doc := ojson.NewDocString(`{"model":"gpt-5-codex"}`)
	headers, err := applyCodexPromptCacheHeadersWithContextDoc(context.Background(), sdktranslator.FormatInteractions, req, doc)
	if err != nil {
		t.Fatal(err)
	}
	body := doc.Bytes()
	cacheKey := ojson.GetBytes(body, "prompt_cache_key").String()
	if _, errParse := uuid.Parse(cacheKey); errParse != nil {
		t.Fatalf("prompt_cache_key %q is not a UUID: %v", cacheKey, errParse)
	}
	if got := headers["Session-Id"]; len(got) != 1 || got[0] != cacheKey {
		t.Fatalf("Session-Id = %#v, want [%q]", got, cacheKey)
	}
}

func TestApplyCodexPromptCacheHeadersKeepsExecutionSessionAcrossIncrementalRoots(t *testing.T) {
	t.Parallel()

	firstReq := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"input":"first"}`),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: "connection-1",
			cliproxyexecutor.DerivedSessionIDMetadataKey: "ctx:v1:first-root",
		},
	}
	secondReq := cliproxyexecutor.Request{
		Model:   "gpt-5-codex",
		Payload: []byte(`{"input":"second"}`),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: "connection-1",
			cliproxyexecutor.DerivedSessionIDMetadataKey: "ctx:v1:second-root",
		},
	}
	firstDoc := ojson.NewDocString(`{"model":"gpt-5-codex"}`)
	_, errFirst := applyCodexPromptCacheHeadersWithContextDoc(context.Background(), sdktranslator.FormatOpenAIResponse, firstReq, firstDoc)
	if errFirst != nil {
		t.Fatal(errFirst)
	}
	firstBody := firstDoc.Bytes()
	secondDoc := ojson.NewDocString(`{"model":"gpt-5-codex"}`)
	_, errSecond := applyCodexPromptCacheHeadersWithContextDoc(context.Background(), sdktranslator.FormatOpenAIResponse, secondReq, secondDoc)
	if errSecond != nil {
		t.Fatal(errSecond)
	}
	secondBody := secondDoc.Bytes()
	firstKey := ojson.GetBytes(firstBody, "prompt_cache_key").String()
	secondKey := ojson.GetBytes(secondBody, "prompt_cache_key").String()
	if firstKey == "" || firstKey != secondKey {
		t.Fatalf("incremental websocket roots changed prompt cache key: first=%q second=%q", firstKey, secondKey)
	}
}

func TestApplyCodexPromptCacheHeadersClaudeUsesClaudeCodeSessionID(t *testing.T) {
	firstReq := cliproxyexecutor.Request{
		Model: "gpt-5-codex-claude-ws-cache-session",
		Payload: []byte(`{
			"metadata":{"user_id":"{\"device_id\":\"device-a\",\"account_uuid\":\"\",\"session_id\":\"ws-cache-session-1\"}"},
			"messages":[{"role":"user","content":[{"type":"text","text":"first"}]}]
		}`),
	}
	secondReq := cliproxyexecutor.Request{
		Model: "gpt-5-codex-claude-ws-cache-session",
		Payload: []byte(`{
			"metadata":{"user_id":"{\"device_id\":\"device-b\",\"account_uuid\":\"\",\"session_id\":\"ws-cache-session-1\"}"},
			"messages":[{"role":"user","content":[{"type":"text","text":"next"}]}]
		}`),
	}

	firstDoc := ojson.NewDocString(`{"model":"gpt-5-codex"}`)
	firstHeaders, errFirst := applyCodexPromptCacheHeadersWithContextDoc(context.Background(), "claude", firstReq, firstDoc)
	if errFirst != nil {
		t.Fatal(errFirst)
	}
	firstBody := firstDoc.Bytes()
	secondDoc := ojson.NewDocString(`{"model":"gpt-5-codex"}`)
	secondHeaders, errSecond := applyCodexPromptCacheHeadersWithContextDoc(context.Background(), "claude", secondReq, secondDoc)
	if errSecond != nil {
		t.Fatal(errSecond)
	}
	secondBody := secondDoc.Bytes()

	firstKey := ojson.GetBytes(firstBody, "prompt_cache_key").String()
	secondKey := ojson.GetBytes(secondBody, "prompt_cache_key").String()
	if firstKey == "" {
		t.Fatalf("first prompt_cache_key is empty; body=%s", string(firstBody))
	}
	if secondKey != firstKey {
		t.Fatalf("same Claude Code session_id produced different websocket prompt_cache_key: first=%q second=%q", firstKey, secondKey)
	}
	if got := firstHeaders["Session-Id"]; len(got) != 1 || got[0] != firstKey {
		t.Fatalf("first Session-Id = %#v, want [%q]", got, firstKey)
	}
	if got := secondHeaders["Session-Id"]; len(got) != 1 || got[0] != firstKey {
		t.Fatalf("second Session-Id = %#v, want [%q]", got, firstKey)
	}
}

func TestApplyCodexPromptCacheHeadersClaudeRejectsBareUserID(t *testing.T) {
	req := cliproxyexecutor.Request{
		Model:   "gpt-5-codex-claude-ws-cache-bare-user",
		Payload: []byte(`{"metadata":{"user_id":"same-user-across-chats"},"messages":[{"role":"user","content":[{"type":"text","text":"first"}]}]}`),
	}

	doc := ojson.NewDocString(`{"model":"gpt-5-codex"}`)
	headers, err := applyCodexPromptCacheHeadersWithContextDoc(context.Background(), "claude", req, doc)
	if err != nil {
		t.Fatal(err)
	}
	body := doc.Bytes()

	if got := ojson.GetBytes(body, "prompt_cache_key").String(); got != "" {
		t.Fatalf("bare metadata.user_id must not create websocket prompt_cache_key, got %q; body=%s", got, string(body))
	}
	if got := headers["session_id"]; len(got) != 0 {
		t.Fatalf("bare metadata.user_id must not create websocket session_id, got %#v", got)
	}
	if got := headers.Get("Session-Id"); got != "" {
		t.Fatalf("bare metadata.user_id must not create websocket Session-Id, got %q", got)
	}
	if got := headers.Get("Conversation_id"); got != "" {
		t.Fatalf("bare metadata.user_id must not create websocket Conversation_id, got %q", got)
	}
}

func TestApplyCodexWebsocketHeadersPreservesWindowAndThreadHeaders(t *testing.T) {
	ctx := contextWithGinHeaders(map[string]string{
		"X-Codex-Window-Id": "cache-ws-1:3",
		"Thread-Id":         "thread-ws-1",
	})
	headers := applyCodexWebsocketHeaders(ctx, nil, &cliproxyauth.Auth{Provider: "codex"}, "oauth-token", nil, false)

	if got := headers.Get("X-Codex-Window-Id"); got != "cache-ws-1:3" {
		t.Fatalf("X-Codex-Window-Id = %q, want cache-ws-1:3", got)
	}
	if got := headers.Get("Thread-Id"); got != "thread-ws-1" {
		t.Fatalf("Thread-Id = %q, want thread-ws-1", got)
	}
}

func TestApplyCodexClientMetadataCompatibilityHeadersOverridesStaleHeaders(t *testing.T) {
	headers := http.Header{}
	headers.Set("X-Codex-Turn-Metadata", `{"prompt_cache_key":"cache-old","window_id":"cache-old:0"}`)
	headers.Set("X-Codex-Window-Id", "cache-old:0")
	body := []byte(`{"client_metadata":{"x-codex-turn-state":"request-state","ws_request_header_x_openai_internal_codex_responses_lite":"true","x-codex-turn-metadata":"{\"prompt_cache_key\":\"cache-new\",\"window_id\":\"cache-new:2\"}","x-codex-window-id":"cache-new:2","x-codex-parent-thread-id":"parent-1","x-openai-subagent":"compact"}}`)

	applyCodexClientMetadataCompatibilityHeaders(headers, body, nil, nil)

	if got := headers.Get("X-Codex-Turn-Metadata"); !strings.Contains(got, "cache-new:2") || strings.Contains(got, "cache-old") {
		t.Fatalf("X-Codex-Turn-Metadata was not refreshed from client_metadata: %s", got)
	}
	if got := headers.Get("X-Codex-Window-Id"); got != "cache-new:2" {
		t.Fatalf("X-Codex-Window-Id = %q, want cache-new:2", got)
	}
	if got := headers.Get("X-Codex-Parent-Thread-Id"); got != "parent-1" {
		t.Fatalf("X-Codex-Parent-Thread-Id = %q, want parent-1", got)
	}
	if got := headers.Get("X-Openai-Subagent"); got != "compact" {
		t.Fatalf("X-Openai-Subagent = %q, want compact", got)
	}
	if got := headers.Get(codexTurnStateHeader); got != "" {
		t.Fatalf("%s = %q, want empty on websocket handshake", codexTurnStateHeader, got)
	}
	if got := headers.Get(codexResponsesLiteHeader); got != "" {
		t.Fatalf("%s = %q, want empty on websocket handshake", codexResponsesLiteHeader, got)
	}
}

func TestBuildCodexResponsesWebsocketURLRequiresHTTPURL(t *testing.T) {
	if got, err := buildCodexResponsesWebsocketURL("https://example.com/backend/responses"); err != nil || got != "wss://example.com/backend/responses" {
		t.Fatalf("https URL = %q, %v; want wss URL", got, err)
	}
	if _, err := buildCodexResponsesWebsocketURL("ftp://example.com/responses"); err == nil {
		t.Fatalf("expected unsupported scheme error")
	}
	if _, err := buildCodexResponsesWebsocketURL("https:///responses"); err == nil {
		t.Fatalf("expected empty host error")
	}
}

func TestParseCodexWebsocketErrorMarksConnectionLimitRetryable(t *testing.T) {
	err, ok := parseCodexWebsocketError([]byte(`{"type":"error","status":429,"error":{"code":"websocket_connection_limit_reached","message":"too many websockets"},"headers":{"retry-after":"1"}}`))
	if !ok {
		t.Fatalf("expected websocket error")
	}
	status, ok := err.(interface{ StatusCode() int })
	if !ok || status.StatusCode() != http.StatusTooManyRequests {
		t.Fatalf("status = %#v, want 429", err)
	}
	retryable, ok := err.(interface{ RetryAfter() *time.Duration })
	if !ok || retryable.RetryAfter() == nil {
		t.Fatalf("expected retryable websocket connection limit error")
	}
	if got := *retryable.RetryAfter(); got != 0 {
		t.Fatalf("retryAfter = %v, want connection-limit fallback 0", got)
	}
	withHeaders, ok := err.(interface{ Headers() http.Header })
	if !ok || withHeaders.Headers().Get("retry-after") != "1" {
		t.Fatalf("headers = %#v, want retry-after", err)
	}
}

func TestParseCodexWebsocketErrorUsesUsageLimitRetryMetadata(t *testing.T) {
	err, ok := parseCodexWebsocketError([]byte(`{"type":"error","status":429,"body":{"error":{"type":"usage_limit_reached","message":"usage limit reached","resets_in_seconds":7}}}`))
	if !ok {
		t.Fatalf("expected websocket error")
	}

	retryable, ok := err.(interface{ RetryAfter() *time.Duration })
	if !ok || retryable.RetryAfter() == nil {
		t.Fatalf("expected retryable usage limit websocket error")
	}
	if got := *retryable.RetryAfter(); got != 7*time.Second {
		t.Fatalf("retryAfter = %v, want 7s", got)
	}
}

func TestParseCodexWebsocketErrorPreservesWrappedBodyAndHeaders(t *testing.T) {
	err, ok := parseCodexWebsocketError([]byte(`{"type":"error","status":429,"body":{"error":{"code":"websocket_connection_limit_reached","type":"server_error","message":"too many websocket connections"}},"headers":{"x-request-id":"req-1"}}`))
	if !ok {
		t.Fatalf("expected websocket error")
	}

	parsed := ojson.Parse(err.Error())
	if got := parsed.Get("status").Int(); got != http.StatusTooManyRequests {
		t.Fatalf("wrapped status = %d, want 429; payload=%s", got, err.Error())
	}
	if got := parsed.Get("body.error.code").String(); got != "websocket_connection_limit_reached" {
		t.Fatalf("wrapped body error code = %s, want websocket_connection_limit_reached; payload=%s", got, err.Error())
	}
	if got := parsed.Get("error.code").String(); got != "websocket_connection_limit_reached" {
		t.Fatalf("surface error code = %s, want websocket_connection_limit_reached; payload=%s", got, err.Error())
	}
	retryable, ok := err.(interface{ RetryAfter() *time.Duration })
	if !ok || retryable.RetryAfter() == nil {
		t.Fatalf("expected body.error.code websocket connection limit to be retryable")
	}
	withHeaders, ok := err.(interface{ Headers() http.Header })
	if !ok || withHeaders.Headers().Get("x-request-id") != "req-1" {
		t.Fatalf("headers = %#v, want x-request-id", err)
	}
}

func TestCodexWebsocketErrorRecoveryUsesCodeAndStatus(t *testing.T) {
	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())
	tests := []struct {
		name       string
		payload    string
		status     int
		dropReason string
		replay     bool
	}{
		{"previous response", `{"error":{"code":"previous_response_not_found"}}`, 400, "previous_response_not_found", true},
		{"explicit prompt error", `{"error":{"code":"invalid_prompt","message":"previous response with id 'resp-1' not found"}}`, 400, "", false},
		{"authentication status", `{"error":{"message":"No response found for previous_response_id resp_123"}}`, 401, "upstream_unauthorized", false},
		{"connection limit", `{"error":{"code":"websocket_connection_limit_reached"}}`, 429, "upstream_rate_limited", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload := []byte(tt.payload)
			cause := statusErr{code: tt.status, msg: tt.payload}
			if got := codexWebsocketUpstreamErrorDropReason(payload, cause); got != tt.dropReason {
				t.Fatalf("drop reason = %q, want %q", got, tt.dropReason)
			}
			if _, replay := codexDownstreamWebsocketReplayError(ctx, payload, cause); replay != tt.replay {
				t.Fatalf("replay = %v, want %v", replay, tt.replay)
			}
		})
	}
}

func TestCodexWebsocketRequestNeedsTranscriptReplayOnReset(t *testing.T) {
	if !codexWebsocketRequestNeedsTranscriptReplayOnReset([]byte(`{"previous_response_id":"resp-1","input":[]}`)) {
		t.Fatalf("expected previous_response_id request to require transcript replay")
	}
	if codexWebsocketRequestNeedsTranscriptReplayOnReset([]byte(`{"input":[]}`)) {
		t.Fatalf("request without previous_response_id must not require transcript replay")
	}
	if codexWebsocketRequestNeedsTranscriptReplayOnReset([]byte(`{"previous_response_id":" ","input":[]}`)) {
		t.Fatalf("blank previous_response_id must not require transcript replay")
	}
}

func TestCodexWebsocketReadResetError(t *testing.T) {
	reset := codexWebsocketUpstreamResetError{cause: errors.New("read failed")}
	tooBig := codexWebsocketUpstreamResetError{cause: &websocket.CloseError{Code: websocket.CloseMessageTooBig}}
	for _, tc := range []struct {
		name       string
		err        error
		replayable bool
		wantReplay bool
	}{
		{"replayable reset", reset, true, true},
		{"standalone reset", reset, false, false},
		{"unrelated error", errors.New("other read error"), true, false},
		{"message too big", tooBig, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := codexWebsocketReadResetError(tc.err, tc.replayable, helps.CodexInstructionTurn{})
			if tc.wantReplay {
				var replay codexWebsocketTranscriptReplayRequiredError
				if !errors.As(err, &replay) {
					t.Fatalf("expected transcript replay, got %v", err)
				}
			} else if err != nil {
				t.Fatalf("unexpected read recovery: %v", err)
			}
		})
	}
}

func TestCodexWebsocketTranscriptReplayRequiredError(t *testing.T) {
	cause := errors.New("write failed")
	errReplay := codexWebsocketTranscriptReplayRequiredError{reason: "send_error", cause: cause}

	if !errors.Is(errReplay, cause) {
		t.Fatalf("expected replay error to unwrap cause")
	}
	if got := errReplay.StatusCode(); got != http.StatusBadRequest {
		t.Fatalf("StatusCode() = %d, want %d", got, http.StatusBadRequest)
	}
	if !errReplay.CodexWebsocketReplayRequired() {
		t.Fatalf("expected replay-required marker")
	}
	if got := errReplay.Error(); !strings.Contains(got, "invalid_request_error") || !strings.Contains(got, "send_error") {
		t.Fatalf("unexpected replay error message: %s", got)
	}
}

func TestApplyCodexHeadersUsesConfigUserAgentForOAuth(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	cfg := &config.Config{
		Codex: config.CodexConfig{DisableCodexCloaking: true},
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "config-ua",
			BetaFeatures: "config-beta",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	req = req.WithContext(contextWithGinHeaders(map[string]string{
		"User-Agent": "client-ua",
	}))

	applyCodexHeaders(req, auth, "oauth-token", true, cfg)

	if got := req.Header.Get("User-Agent"); got != "config-ua" {
		t.Fatalf("User-Agent = %s, want %s", got, "config-ua")
	}
	if got := req.Header.Get("x-codex-beta-features"); got != "" {
		t.Fatalf("x-codex-beta-features = %q, want empty", got)
	}
}

func TestApplyCodexHeadersDefaultsToCodexCloaking(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	req.Header.Set("User-Agent", "existing-ua")
	req.Header.Set("Originator", "existing-origin")
	cfg := &config.Config{
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent: "config-ua",
		},
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":           "api-key",
			"header:User-Agent": "custom-ua",
			"header:Originator": "custom-origin",
		},
	}
	ginHeaders := http.Header{
		"User-Agent": []string{"client-ua"},
		"Originator": []string{"client-origin"},
	}

	applyCodexHeadersFromSources(req, auth, "api-key", false, cfg, ginHeaders)

	if got := req.Header.Get("User-Agent"); got != codexUserAgent {
		t.Fatalf("User-Agent = %q, want %q", got, codexUserAgent)
	}
	if got := req.Header.Get("Originator"); got != codexOriginator {
		t.Fatalf("Originator = %q, want %q", got, codexOriginator)
	}
}

func TestApplyCodexHeaders_EmptyAPIKey_OmitsAuthorizationAndOAuthHeaders(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"auth_kind": "apikey",
			"base_url":  "https://custom-codex.example.com",
		},
		Metadata: map[string]any{
			"account_id": "acc-12345",
		},
	}
	cfg := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: true,
		},
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent: "oauth-default-ua",
		},
	}
	applyCodexHeaders(req, auth, "", false, cfg)

	if got := req.Header.Get("Authorization"); got != "" {
		t.Fatalf("Authorization = %q, want empty for empty API key", got)
	}
	if got := req.Header.Get("Chatgpt-Account-Id"); got != "" {
		t.Fatalf("Chatgpt-Account-Id = %q, want empty for API key auth_kind", got)
	}
	if got := req.Header.Get("Originator"); got != "" {
		t.Fatalf("Originator = %q, want empty for API key auth_kind when client originator omitted", got)
	}
	if got := req.Header.Get("User-Agent"); got == "oauth-default-ua" {
		t.Fatalf("User-Agent unexpectedly used OAuth default UA %q for API key auth_kind", got)
	}
}

func TestApplyCodexWebsocketHeaders_EmptyAPIKey_OmitsAuthorizationAndOAuthHeaders(t *testing.T) {
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"auth_kind": "apikey",
			"base_url":  "https://custom-codex.example.com",
		},
		Metadata: map[string]any{
			"account_id": "acc-ws-123",
		},
	}
	cfg := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: true,
		},
		CodexHeaderDefaults: config.CodexHeaderDefaults{
			UserAgent:    "oauth-default-ua",
			BetaFeatures: "oauth-beta",
		},
	}
	headers := applyCodexWebsocketHeaders(context.Background(), nil, auth, "", cfg, false)
	if got := headers.Get("Authorization"); got != "" {
		t.Fatalf("Authorization = %q, want empty for empty API key", got)
	}
	if got := headers.Get("ChatGPT-Account-ID"); got != "" {
		t.Fatalf("ChatGPT-Account-ID = %q, want empty for API key auth_kind", got)
	}
	if got := headers.Get("Originator"); got != "" {
		t.Fatalf("Originator = %q, want empty for API key auth_kind", got)
	}
	if got := headers.Get("x-codex-beta-features"); got != "" {
		t.Fatalf("x-codex-beta-features = %q, want empty for API key auth_kind", got)
	}
	if got := headers.Get("User-Agent"); got == "oauth-default-ua" {
		t.Fatalf("User-Agent unexpectedly used OAuth default UA %q for API key auth_kind", got)
	}
}

func TestApplyModelHeaderOverridesMultipleHeaders(t *testing.T) {
	const modelUA = "test-client/1.0 (Mac OS)"
	reg := registry.GetGlobalRegistry()
	clientID := "test-model-header-override"
	reg.RegisterClient(clientID, "codex", []*registry.ModelInfo{{
		ID: "test-override-headers-model",
		Config: &registry.ModelConfig{
			OverrideHeader: map[string]string{
				"user-agent":    modelUA,
				"originator":    "custom-origin",
				"x-test-header": "forced-value",
			},
		},
	}})
	t.Cleanup(func() { reg.UnregisterClient(clientID) })

	headers := http.Header{}
	headers.Set("User-Agent", "old-ua")
	headers.Set("Originator", "old-origin")
	headers.Set("X-Test-Header", "old-value")

	applyModelHeaderOverrides(headers, "test-override-headers-model")
	applyModelHeaderOverrides(headers, "test-model-without-header-overrides")

	if got := headers.Get("User-Agent"); got != modelUA {
		t.Fatalf("User-Agent = %q, want %q", got, modelUA)
	}
	if got := codexSessionHeaderValue(headers); got != "" {
		t.Fatalf("session = %q, want empty when the model overrides other headers", got)
	}
	if got := headers.Get("Originator"); got != "custom-origin" {
		t.Fatalf("Originator = %q, want custom-origin", got)
	}
	if got := headers.Get("X-Test-Header"); got != "forced-value" {
		t.Fatalf("X-Test-Header = %q, want forced-value", got)
	}
}

func TestFinalizeCodexHeadersPreservesModelOverridePriority(t *testing.T) {
	reg := registry.GetGlobalRegistry()
	clientID := "test-model-metadata-header-override"
	modelID := "test-metadata-header-override-model"
	reg.RegisterClient(clientID, "codex", []*registry.ModelInfo{{
		ID: modelID,
		Config: &registry.ModelConfig{OverrideHeader: map[string]string{
			codexTurnStateHeader:     "forced-state",
			codexResponsesLiteHeader: "false",
			"X-Codex-Turn-Metadata":  `{"turn_id":"forced-turn"}`,
			"X-Codex-Window-Id":      "forced-window",
			"session_id":             "forced-session",
		}},
	}})
	t.Cleanup(func() { reg.UnregisterClient(clientID) })

	body := []byte(`{"client_metadata":{"session_id":"client-session","x-codex-turn-state":"client-state","ws_request_header_x_openai_internal_codex_responses_lite":"true","x-codex-turn-metadata":"{\"turn_id\":\"client-turn\"}","x-codex-window-id":"client-window"}}`)

	httpHeaders := http.Header{}
	finalizeCodexHTTPHeaders(context.Background(), httpHeaders, nil, false, body, modelID, nil)
	if got := httpHeaders.Get(codexTurnStateHeader); got != "forced-state" {
		t.Fatalf("HTTP %s = %q, want forced-state", codexTurnStateHeader, got)
	}
	if got := httpHeaders.Get(codexResponsesLiteHeader); got != "false" {
		t.Fatalf("HTTP %s = %q, want false", codexResponsesLiteHeader, got)
	}
	if got := codexSessionHeaderValue(httpHeaders); got != "forced-session" {
		t.Errorf("HTTP session = %q, want forced-session", got)
	}

	websocketHeaders := http.Header{}
	finalizeCodexWebsocketHeaders(context.Background(), websocketHeaders, nil, false, body, modelID, nil)
	if got := websocketHeaders.Get("X-Codex-Turn-Metadata"); got != `{"turn_id":"forced-turn"}` {
		t.Fatalf("WebSocket X-Codex-Turn-Metadata = %q, want forced metadata", got)
	}
	if got := websocketHeaders.Get("X-Codex-Window-Id"); got != "forced-window" {
		t.Fatalf("WebSocket X-Codex-Window-Id = %q, want forced-window", got)
	}
	if got := websocketHeaders.Get("Session-Id"); got != "forced-session" {
		t.Errorf("WebSocket Session-Id = %q, want forced-session", got)
	}
}

func TestApplyCodexClientMetadataCompatibilityHeadersOmitsToolNamespaceInventory(t *testing.T) {
	body := []byte(`{"client_metadata":{"x-codex-turn-metadata":"{\"turn_id\":\"turn-1\",\"sandbox_mode\":\"workspace-write\",\"tool_namespaces_info\":{\"collaboration\":{\"name\":\"collaboration\",\"functions\":{}}}}"}}`)
	headers := http.Header{}

	applyCodexClientMetadataCompatibilityHeaders(headers, body, nil, nil)

	turnMetadata := headers.Get("X-Codex-Turn-Metadata")
	if ojson.Get(turnMetadata, "tool_namespaces_info").Exists() {
		t.Fatalf("tool namespace inventory leaked into compatibility header: %s", turnMetadata)
	}
	if gotTurnID := ojson.Get(turnMetadata, "turn_id").String(); gotTurnID != "turn-1" {
		t.Fatalf("turn_id = %q, want turn-1", gotTurnID)
	}
	if gotSandboxMode := ojson.Get(turnMetadata, "sandbox_mode").String(); gotSandboxMode != "workspace-write" {
		t.Fatalf("sandbox_mode = %q, want workspace-write", gotSandboxMode)
	}
	if !ojson.GetBytes(body, "client_metadata.x-codex-turn-metadata").Exists() {
		t.Fatal("request body metadata was removed")
	}
}

func TestApplyCodexHeadersPassesThroughClientIdentityHeaders(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"email": "user@example.com"},
	}
	req = req.WithContext(contextWithGinHeaders(map[string]string{
		"Originator":            "Codex Desktop",
		"Version":               "0.115.0-alpha.27",
		"X-Codex-Turn-Metadata": `{"turn_id":"turn-1"}`,
		"X-Codex-Turn-State":    "opaque-turn-state",
		"X-Client-Request-Id":   "019d2233-e240-7162-992d-38df0a2a0e0d",
	}))

	cfg := &config.Config{Codex: config.CodexConfig{DisableCodexCloaking: true}}
	applyCodexHeaders(req, auth, "oauth-token", true, cfg)

	if got := req.Header.Get("Originator"); got != "Codex Desktop" {
		t.Fatalf("Originator = %s, want %s", got, "Codex Desktop")
	}
	if got := req.Header.Get("Version"); got != "0.115.0-alpha.27" {
		t.Fatalf("Version = %s, want %s", got, "0.115.0-alpha.27")
	}
	if got := req.Header.Get("X-Codex-Turn-Metadata"); got != `{"turn_id":"turn-1"}` {
		t.Fatalf("X-Codex-Turn-Metadata = %s, want %s", got, `{"turn_id":"turn-1"}`)
	}
	if got := req.Header.Get("X-Codex-Turn-State"); got != "opaque-turn-state" {
		t.Fatalf("X-Codex-Turn-State = %q, want %q", got, "opaque-turn-state")
	}
	if got := req.Header.Get("X-Client-Request-Id"); got != "019d2233-e240-7162-992d-38df0a2a0e0d" {
		t.Fatalf("X-Client-Request-Id = %s, want %s", got, "019d2233-e240-7162-992d-38df0a2a0e0d")
	}
}

func TestApplyCodexHeadersDoesNotInjectClientOnlyHeadersByDefault(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://example.com/responses", nil)
	if err != nil {
		t.Fatalf("NewRequest() error = %v", err)
	}

	applyCodexHeaders(req, nil, "oauth-token", true, nil)

	if got := req.Header.Get("Version"); got != "" {
		t.Fatalf("Version = %q, want empty", got)
	}
	if got := req.Header.Get("X-Codex-Turn-Metadata"); got != "" {
		t.Fatalf("X-Codex-Turn-Metadata = %q, want empty", got)
	}
	if got := req.Header.Get("X-Codex-Turn-State"); got != "" {
		t.Fatalf("X-Codex-Turn-State = %q, want empty", got)
	}
	if got := req.Header.Get("X-Client-Request-Id"); got != "" {
		t.Fatalf("X-Client-Request-Id = %q, want empty", got)
	}
}

func contextWithGinHeaders(headers map[string]string) context.Context {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	ginCtx.Request.Header = make(http.Header, len(headers))
	for key, value := range headers {
		ginCtx.Request.Header.Set(key, value)
	}
	return context.WithValue(context.Background(), "gin", ginCtx)
}

func TestNewProxyAwareWebsocketDialerDirectDisablesProxy(t *testing.T) {
	t.Parallel()

	dialer := newProxyAwareWebsocketDialer(
		context.Background(),
		&config.Config{SDKConfig: sdkconfig.SDKConfig{ProxyURL: "http://global-proxy.example.com:8080"}},
		&cliproxyauth.Auth{ProxyURL: "direct"},
	)

	if dialer.Proxy != nil {
		t.Fatal("expected websocket proxy function to be nil for direct mode")
	}
}

func TestCodexWebsocketUpgradeRequiredDoesNotFallbackToHTTPWithLifecycle(t *testing.T) {
	var httpFallbackCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			httpFallbackCalls.Add(1)
			http.Error(w, "unexpected HTTP fallback", http.StatusInternalServerError)
			return
		}
		http.Error(w, "websocket upgrade required", http.StatusUpgradeRequired)
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	auth := &cliproxyauth.Auth{ID: "auth-a", Provider: "codex", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`)}
	opts := cliproxyexecutor.Options{
		SourceFormat:       sdktranslator.FromString("openai-response"),
		ResponseFormat:     sdktranslator.FromString("openai-response"),
		ExecutionLifecycle: newTerminalFailureLifecycle(),
	}

	if _, errExecute := exec.ExecuteStream(context.Background(), auth, req, opts); errExecute == nil {
		t.Fatal("ExecuteStream() error = nil, want failed Home lifecycle attempt")
	}
	if got := httpFallbackCalls.Load(); got != 0 {
		t.Fatalf("HTTP fallback calls = %d, want 0 with an execution lifecycle", got)
	}
}

func TestCodexWebsocketHandshakeFailureReleasesSessionRequestLock(t *testing.T) {
	for _, statusCode := range []int{http.StatusUpgradeRequired, http.StatusBadGateway} {
		t.Run(http.StatusText(statusCode), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "upstream rejected websocket", statusCode)
			}))
			defer server.Close()

			exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
			exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
			auth := &cliproxyauth.Auth{ID: "auth-a", Provider: "codex", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
			req := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`)}
			opts := cliproxyexecutor.Options{
				SourceFormat:   sdktranslator.FromString("openai-response"),
				ResponseFormat: sdktranslator.FromString("openai-response"),
				Metadata: map[string]any{
					cliproxyexecutor.ExecutionSessionMetadataKey: "failed-handshake",
				},
			}

			_, _ = exec.ExecuteStream(context.Background(), auth, req, opts)
			sess := exec.getOrCreateSession("failed-handshake")
			acquired := make(chan struct{})
			go func() {
				sess.reqMu.Lock()
				close(acquired)
				sess.reqMu.Unlock()
			}()
			select {
			case <-acquired:
			case <-time.After(time.Second):
				t.Fatal("websocket handshake failure left the session request lock held")
			}
		})
	}
}

func TestParseCodexWebsocketResponseFailedInfersStatus(t *testing.T) {
	tests := []struct {
		name     string
		payload  string
		wantCode int
	}{
		{
			name:     "usage limit reached maps to 429",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"type":"usage_limit_reached","message":"usage limit reached"}}}`,
			wantCode: http.StatusTooManyRequests,
		},
		{
			name:     "model capacity maps to 429",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"message":"The selected model is at capacity. Please try a different model."}}}`,
			wantCode: http.StatusTooManyRequests,
		},
		{
			name:     "rate limit error maps to 429",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"too many requests"}}}`,
			wantCode: http.StatusTooManyRequests,
		},
		{
			name:     "insufficient quota maps to 429",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"code":"insufficient_quota","message":"quota exceeded"}}}`,
			wantCode: http.StatusTooManyRequests,
		},
		{
			name:     "authentication error maps to 401",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"type":"authentication_error","message":"expired token"}}}`,
			wantCode: http.StatusUnauthorized,
		},
		{
			name:     "context length exceeded maps to 400",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"code":"context_length_exceeded","message":"context too large"}}}`,
			wantCode: http.StatusBadRequest,
		},
		{
			name:     "invalid prompt maps to 400",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"code":"invalid_prompt","message":"invalid prompt"}}}`,
			wantCode: http.StatusBadRequest,
		},
		{
			name:     "bio policy maps to 400",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"code":"bio_policy","message":"biological policy rejection"}}}`,
			wantCode: http.StatusBadRequest,
		},
		{
			name:     "cyber policy maps to 400",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"code":"cyber_policy","message":"cyber policy rejection"}}}`,
			wantCode: http.StatusBadRequest,
		},
		{
			name:     "misalignment policy maps to 400",
			payload:  `{"type":"response.failed","response":{"id":"resp-1","status":"failed","error":{"code":"misalignment_policy_violation","message":"misalignment policy rejection"}}}`,
			wantCode: http.StatusBadRequest,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			failure, ok := parseCodexWebsocketTerminalFailure(context.Background(), []byte(tt.payload), false)
			if !ok {
				t.Fatalf("parseCodexWebsocketTerminalFailure returned ok=false for %s: %s", tt.name, tt.payload)
			}
			if got := codexWebsocketErrorStatusCode(failure.err); got != tt.wantCode {
				t.Fatalf("StatusCode() = %d, want %d for %s: %s", got, tt.wantCode, tt.name, tt.payload)
			}
		})
	}
}

type terminalFailureLifecycle struct {
	active atomic.Bool
	ends   atomic.Int32
}

func newTerminalFailureLifecycle() *terminalFailureLifecycle {
	lifecycle := &terminalFailureLifecycle{}
	lifecycle.active.Store(true)
	return lifecycle
}

func (*terminalFailureLifecycle) Bind(func() error) error { return nil }
func (l *terminalFailureLifecycle) End(string) {
	l.ends.Add(1)
	l.active.Store(false)
}
func (*terminalFailureLifecycle) Retain() {}

func TestCodexWebsocketReplayableTerminalPreservesRetainedLifecycle(t *testing.T) {
	tests := []struct {
		name    string
		payload string
	}{
		{
			name:    "top-level previous response missing",
			payload: `{"type":"error","status":400,"error":{"code":"previous_response_not_found","message":"previous response missing"}}`,
		},
		{
			name:    "response failed previous response missing",
			payload: `{"type":"response.failed","response":{"status":"failed","error":{"code":"previous_response_not_found","message":"previous response missing"}}}`,
		},
		{
			name:    "websocket connection limit reached",
			payload: `{"type":"error","status":429,"error":{"code":"websocket_connection_limit_reached","message":"too many websocket connections"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, errUpgrade := upgrader.Upgrade(w, r, nil)
				if errUpgrade != nil {
					t.Errorf("upgrade websocket: %v", errUpgrade)
					return
				}
				defer func() { _ = conn.Close() }()
				if _, _, errRead := conn.ReadMessage(); errRead != nil {
					return
				}
				if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(tt.payload)); errWrite != nil {
					t.Errorf("write terminal payload: %v", errWrite)
					return
				}
				<-release
			}))
			defer server.Close()
			defer close(release)

			exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
			exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
			lifecycle := newTerminalFailureLifecycle()
			sessionID := "replayable-terminal-" + strings.ReplaceAll(tt.name, " ", "-")
			auth := &cliproxyauth.Auth{ID: "auth-a", Provider: "codex", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
			req := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`)}
			opts := cliproxyexecutor.Options{
				SourceFormat:       sdktranslator.FormatOpenAIResponse,
				ResponseFormat:     sdktranslator.FormatOpenAIResponse,
				ExecutionLifecycle: lifecycle,
				Metadata: map[string]any{
					cliproxyexecutor.ExecutionSessionMetadataKey: sessionID,
				},
			}

			ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())
			result, errExecute := exec.ExecuteStream(ctx, auth, req, opts)
			if errExecute != nil {
				t.Fatalf("ExecuteStream() error = %v", errExecute)
			}
			chunk, ok := <-result.Chunks
			if !ok || len(chunk.Payload) == 0 || chunk.Err != nil || chunk.ResultErr == nil {
				t.Fatalf("terminal chunk = payload:%s err:%v result_err:%v", chunk.Payload, chunk.Err, chunk.ResultErr)
			}
			var replayRequired interface{ CodexWebsocketReplayRequired() bool }
			if !errors.As(chunk.ResultErr, &replayRequired) || !replayRequired.CodexWebsocketReplayRequired() {
				t.Fatalf("terminal error = %T %v, want replay-required marker", chunk.ResultErr, chunk.ResultErr)
			}
			var requestScoped interface{ IsRequestScoped() bool }
			if !errors.As(chunk.ResultErr, &requestScoped) || !requestScoped.IsRequestScoped() {
				t.Fatalf("terminal error = %T %v, want request-scoped marker", chunk.ResultErr, chunk.ResultErr)
			}
			if _, open := <-result.Chunks; open {
				t.Fatal("stream remained open after replayable terminal")
			}
			if !lifecycle.active.Load() || lifecycle.ends.Load() != 0 {
				t.Fatalf("retained lifecycle active=%t ends=%d, want active with zero ends", lifecycle.active.Load(), lifecycle.ends.Load())
			}
			if got := exec.UpstreamGeneration(sessionID); got != 1 {
				t.Fatalf("upstream generation = %d, want 1", got)
			}

			exec.CloseExecutionSession(sessionID)
			if lifecycle.active.Load() || lifecycle.ends.Load() != 1 {
				t.Fatalf("closed lifecycle active=%t ends=%d, want inactive with one end", lifecycle.active.Load(), lifecycle.ends.Load())
			}
		})
	}
}

func TestCodexWebsocketTerminalFailureInvalidatesRetainedLifecycle(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var connections atomic.Int32
	firstRelease := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		defer func() { _ = conn.Close() }()
		connection := connections.Add(1)
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			return
		}
		terminal := []byte(`{"type":"response.failed","response":{"error":{"type":"authentication_error","code":"invalid_api_key","message":"Invalid token."}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, terminal); errWrite != nil {
			t.Errorf("write terminal response: %v", errWrite)
		}
		if connection == 1 {
			<-firstRelease
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
	auth := &cliproxyauth.Auth{ID: "auth-a", Provider: "codex", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`)}
	opts := cliproxyexecutor.Options{
		SourceFormat:       sdktranslator.FromString("openai-response"),
		ResponseFormat:     sdktranslator.FromString("openai-response"),
		ExecutionLifecycle: newTerminalFailureLifecycle(),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: "terminal-failure",
		},
	}

	result, errExecute := exec.ExecuteStream(context.Background(), auth, req, opts)
	if errExecute != nil {
		t.Fatalf("first ExecuteStream() error = %v", errExecute)
	}
	for chunk := range result.Chunks {
		if chunk.Err == nil {
			continue
		}
	}
	lifecycle := opts.ExecutionLifecycle.(*terminalFailureLifecycle)
	if lifecycle.active.Load() {
		t.Fatal("terminal failure left the retained lifecycle active")
	}
	if got := lifecycle.ends.Load(); got != 1 {
		t.Fatalf("retained lifecycle End calls = %d, want 1", got)
	}
	sess := exec.getOrCreateSession("terminal-failure")
	sess.connMu.Lock()
	connected := sess.conn != nil
	sess.connMu.Unlock()
	if connected {
		t.Fatal("terminal failure left the upstream session connection cached")
	}
	close(firstRelease)

	opts.ExecutionLifecycle = newTerminalFailureLifecycle()
	result, errExecute = exec.ExecuteStream(context.Background(), auth, req, opts)
	if errExecute != nil {
		t.Fatalf("second ExecuteStream() error = %v", errExecute)
	}
	for range result.Chunks {
	}
	if got := connections.Load(); got != 2 {
		t.Fatalf("websocket connections = %d, want 2 after terminal invalidation", got)
	}
}

type rejectingExecutionLifecycle struct{}

func (rejectingExecutionLifecycle) Bind(func() error) error {
	return errors.New("lifecycle bind rejected")
}
func (rejectingExecutionLifecycle) End(string) {}

func TestCodexWebsocketNonstreamLifecycleBindFailureDetachesConnection(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var connections atomic.Int32
	closed := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		connection := connections.Add(1)
		defer func() {
			_ = conn.Close()
			if connection == 1 {
				closed <- struct{}{}
			}
		}()
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			return
		}
		completed := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write completed response: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
	auth := &cliproxyauth.Auth{ID: "auth-a", Provider: "codex", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`)}
	opts := cliproxyexecutor.Options{
		SourceFormat:       sdktranslator.FromString("openai-response"),
		ResponseFormat:     sdktranslator.FromString("openai-response"),
		ExecutionLifecycle: rejectingExecutionLifecycle{},
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: "nonstream-bind-failed",
		},
	}
	attemptCtx := cliproxyexecutor.WithUpstreamAttemptTracker(context.Background())
	if _, errExecute := exec.Execute(attemptCtx, auth, req, opts); errExecute == nil {
		t.Fatal("Execute() error = nil, want lifecycle bind failure")
	}
	if cliproxyexecutor.UpstreamAttempted(attemptCtx) {
		t.Fatal("successful handshake marked a lifecycle bind failure as an upstream request attempt")
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("nonstream lifecycle bind failure did not close the upstream websocket")
	}
	sess := exec.getOrCreateSession("nonstream-bind-failed")
	sess.connMu.Lock()
	connected := sess.conn != nil
	sess.connMu.Unlock()
	if connected {
		t.Fatal("nonstream lifecycle bind failure left the closed connection attached to the session")
	}

	opts.ExecutionLifecycle = nil
	if _, errExecute := exec.Execute(context.Background(), auth, req, opts); errExecute != nil {
		t.Fatalf("second Execute() error = %v", errExecute)
	}
	if got := connections.Load(); got != 2 {
		t.Fatalf("websocket connections = %d, want 2 after bind failure", got)
	}
}

func TestCodexWebsocketLifecycleBindFailureReleasesSessionRequestLock(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	closed := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		defer func() {
			_ = conn.Close()
			closed <- struct{}{}
		}()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}})
	exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
	auth := &cliproxyauth.Auth{ID: "auth-a", Provider: "codex", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`)}
	opts := cliproxyexecutor.Options{
		SourceFormat:       sdktranslator.FromString("openai-response"),
		ResponseFormat:     sdktranslator.FromString("openai-response"),
		ExecutionLifecycle: rejectingExecutionLifecycle{},
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: "bind-failed",
		},
	}
	attemptCtx := cliproxyexecutor.WithUpstreamAttemptTracker(context.Background())
	if _, errExecute := exec.ExecuteStream(attemptCtx, auth, req, opts); errExecute == nil {
		t.Fatal("ExecuteStream() error = nil, want lifecycle bind failure")
	}
	if cliproxyexecutor.UpstreamAttempted(attemptCtx) {
		t.Fatal("successful handshake marked a lifecycle bind failure as an upstream request attempt")
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("lifecycle bind failure did not close the upstream websocket")
	}

	sess := exec.getOrCreateSession("bind-failed")
	acquired := make(chan struct{})
	go func() {
		sess.reqMu.Lock()
		close(acquired)
		sess.reqMu.Unlock()
	}()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("lifecycle bind failure left the session request lock held")
	}
}

func TestCodexWebsocketsExecuteObservesWebSocketResponseEvents(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade websocket: %v", err)
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read upstream websocket message: %v", errRead)
		}

		rateLimitMsg := []byte(`{"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":42}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, rateLimitMsg); errWrite != nil {
			t.Fatalf("write rate limit websocket message: %v", errWrite)
		}

		completed := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Fatalf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{
		ID:       "auth-codex-1",
		Label:    "codex-account",
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":   "sk-test",
			"base_url":  server.URL,
			"auth_kind": "oauth",
		},
		Metadata: map[string]any{
			"email": "user@example.com",
		},
	}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-sol",
		Payload: []byte(`{"model":"gpt-5.6-sol","input":[{"role":"user","content":"hello"}]}`),
	}

	var observedEvents []cliproxyexecutor.WebSocketResponseEvent
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			"request_id": "test-req-codex",
		},
		WebSocketResponseObserver: func(_ context.Context, ev cliproxyexecutor.WebSocketResponseEvent) {
			observedEvents = append(observedEvents, ev)
		},
	}

	if _, err := exec.Execute(context.Background(), auth, req, opts); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}

	if len(observedEvents) < 2 {
		t.Fatalf("observed %d events, want at least 2", len(observedEvents))
	}

	rateLimitEvent := observedEvents[0]
	if rateLimitEvent.RequestID != "test-req-codex" {
		t.Fatalf("RequestID = %q, want test-req-codex", rateLimitEvent.RequestID)
	}
	if rateLimitEvent.AuthID != "auth-codex-1" || rateLimitEvent.AuthLabel != "codex-account" {
		t.Fatalf("Auth = (%q, %q), want (auth-codex-1, codex-account)", rateLimitEvent.AuthID, rateLimitEvent.AuthLabel)
	}
	if rateLimitEvent.EventType != "codex.rate_limits" {
		t.Fatalf("EventType = %q, want codex.rate_limits", rateLimitEvent.EventType)
	}
	if !bytes.Contains(rateLimitEvent.Payload, []byte(`"used_percent":42`)) {
		t.Fatalf("Payload = %s, want used_percent 42", rateLimitEvent.Payload)
	}
}

func TestCodexWebsocketsExecuteStreamObservesWebSocketResponseEvents(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade websocket: %v", err)
		}
		defer func() { _ = conn.Close() }()

		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			t.Fatalf("read upstream websocket message: %v", errRead)
		}

		rateLimitMsg := []byte(`{"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":75}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, rateLimitMsg); errWrite != nil {
			t.Fatalf("write rate limit websocket message: %v", errWrite)
		}

		completed := []byte(`{"type":"response.completed","response":{"id":"resp-1","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}`)
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Fatalf("write completed websocket message: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{
		ID:       "auth-stream-1",
		Label:    "codex-stream-account",
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":   "sk-test",
			"base_url":  server.URL,
			"auth_kind": "oauth",
		},
	}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-sol",
		Payload: []byte(`{"model":"gpt-5.6-sol","input":[{"role":"user","content":"hello"}]}`),
	}

	var observedEvents []cliproxyexecutor.WebSocketResponseEvent
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("codex"),
		Metadata: map[string]any{
			"request_id": "test-req-stream",
		},
		WebSocketResponseObserver: func(_ context.Context, ev cliproxyexecutor.WebSocketResponseEvent) {
			observedEvents = append(observedEvents, ev)
		},
	}

	streamResult, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v", err)
	}

	// Drain stream
	for chunk := range streamResult.Chunks {
		if chunk.Err != nil {
			t.Fatalf("stream chunk error: %v", chunk.Err)
		}
	}

	if len(observedEvents) < 2 {
		t.Fatalf("observed %d events, want at least 2", len(observedEvents))
	}

	rateLimitEvent := observedEvents[0]
	if rateLimitEvent.RequestID != "test-req-stream" {
		t.Fatalf("RequestID = %q, want test-req-stream", rateLimitEvent.RequestID)
	}
	if rateLimitEvent.AuthID != "auth-stream-1" || rateLimitEvent.AuthLabel != "codex-stream-account" {
		t.Fatalf("Auth = (%q, %q), want (auth-stream-1, codex-stream-account)", rateLimitEvent.AuthID, rateLimitEvent.AuthLabel)
	}
	if rateLimitEvent.EventType != "codex.rate_limits" {
		t.Fatalf("EventType = %q, want codex.rate_limits", rateLimitEvent.EventType)
	}
	if !bytes.Contains(rateLimitEvent.Payload, []byte(`"used_percent":75`)) {
		t.Fatalf("Payload = %s, want used_percent 75", rateLimitEvent.Payload)
	}
}

func TestCodexWebsocketsExecuteHandshakeUsageLimitReachedSetsRetryAfter(t *testing.T) {
	body := []byte(`{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","resets_in_seconds":120}}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		if _, errWrite := w.Write(body); errWrite != nil {
			t.Errorf("write handshake rejection: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{
		ID:       "codex-auth-quota-exhausted",
		Provider: "codex",
		Attributes: map[string]string{
			"base_url":   server.URL,
			"websockets": "true",
			"api_key":    "sk-test",
		},
	}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-luna",
		Payload: []byte(`{"model":"gpt-5.6-luna","input":[{"type":"message","id":"msg-1"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
	}

	ctx := cliproxyexecutor.WithUpstreamAttemptTracker(context.Background())
	_, errExecute := exec.Execute(ctx, auth, req, opts)
	if errExecute == nil {
		t.Fatal("Execute() error = nil, want handshake rejection")
	}
	if !cliproxyexecutor.UpstreamAttempted(ctx) {
		t.Fatal("429 websocket handshake was not marked as an upstream attempt")
	}
	statusErr, ok := errExecute.(interface{ StatusCode() int })
	if !ok || statusErr.StatusCode() != http.StatusTooManyRequests {
		t.Fatalf("status = %#v, want 429", errExecute)
	}
	retryable, ok := errExecute.(interface{ RetryAfter() *time.Duration })
	if !ok || retryable.RetryAfter() == nil {
		t.Fatalf("expected RetryAfter for usage_limit_reached handshake error: %#v", errExecute)
	}
	if got := *retryable.RetryAfter(); got != 120*time.Second {
		t.Fatalf("RetryAfter = %v, want 120s", got)
	}
}

func TestCodexWebsocketsExecuteStreamHandshakeUsageLimitReachedSetsRetryAfter(t *testing.T) {
	body := []byte(`{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","resets_in_seconds":120}}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		if _, errWrite := w.Write(body); errWrite != nil {
			t.Errorf("write handshake rejection: %v", errWrite)
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{
		ID:       "codex-auth-quota-exhausted-stream",
		Provider: "codex",
		Attributes: map[string]string{
			"base_url":   server.URL,
			"websockets": "true",
			"api_key":    "sk-test",
		},
	}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-luna",
		Payload: []byte(`{"model":"gpt-5.6-luna","input":[{"type":"message","id":"msg-1"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
	}

	ctx := cliproxyexecutor.WithUpstreamAttemptTracker(context.Background())
	_, errExecuteStream := exec.ExecuteStream(ctx, auth, req, opts)
	if errExecuteStream == nil {
		t.Fatal("ExecuteStream() error = nil, want handshake rejection")
	}
	if !cliproxyexecutor.UpstreamAttempted(ctx) {
		t.Fatal("429 streaming websocket handshake was not marked as an upstream attempt")
	}
	statusErr, ok := errExecuteStream.(interface{ StatusCode() int })
	if !ok || statusErr.StatusCode() != http.StatusTooManyRequests {
		t.Fatalf("status = %#v, want 429", errExecuteStream)
	}
	retryable, ok := errExecuteStream.(interface{ RetryAfter() *time.Duration })
	if !ok || retryable.RetryAfter() == nil {
		t.Fatalf("expected RetryAfter for usage_limit_reached handshake error: %#v", errExecuteStream)
	}
	if got := *retryable.RetryAfter(); got != 120*time.Second {
		t.Fatalf("RetryAfter = %v, want 120s", got)
	}
}

func TestCodexWebsocketZeroTokenIncompleteReleasesSessionRequestLock(t *testing.T) {
	for _, buffering := range []bool{false, true} {
		t.Run(fmt.Sprintf("buffering=%t", buffering), func(t *testing.T) {
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, errUpgrade := upgrader.Upgrade(w, r, nil)
				if errUpgrade != nil {
					t.Errorf("upgrade websocket: %v", errUpgrade)
					return
				}
				defer func() { _ = conn.Close() }()
				if _, _, errRead := conn.ReadMessage(); errRead != nil {
					return
				}
				terminal := []byte(`{"type":"response.incomplete","response":{"id":"resp_1","status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[],"usage":{"input_tokens":10,"output_tokens":0,"total_tokens":10}}}`)
				_ = conn.WriteMessage(websocket.TextMessage, terminal)
				_, _, _ = conn.ReadMessage()
			}))
			defer server.Close()

			exec := NewCodexWebsocketsExecutor(&config.Config{
				Codex: config.CodexConfig{
					StreamBootstrapBuffering: buffering,
				},
				SDKConfig: config.SDKConfig{
					DisableImageGeneration: config.DisableImageGenerationAll,
				},
			})
			exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
			defer exec.CloseExecutionSession("zero-token-session")
			disconnectCh := exec.UpstreamDisconnectChan("zero-token-session")
			ctx, cancel := context.WithTimeout(cliproxyexecutor.WithDownstreamWebsocket(context.Background()), 5*time.Second)
			defer cancel()
			lifecycle := &zeroTokenIncompleteLifecycle{cancel: cancel}
			auth := &cliproxyauth.Auth{ID: "auth-a", Provider: "codex", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
			req := cliproxyexecutor.Request{Model: "gpt-5-codex", Payload: []byte(`{"model":"gpt-5-codex","input":[{"type":"message","role":"user","content":"hello"}]}`)}
			opts := cliproxyexecutor.Options{
				ExecutionLifecycle: lifecycle,
				SourceFormat:       sdktranslator.FromString("openai-response"),
				ResponseFormat:     sdktranslator.FromString("openai-response"),
				Metadata: map[string]any{
					cliproxyexecutor.ExecutionSessionMetadataKey: "zero-token-session",
				},
			}

			result, errExecute := exec.ExecuteStream(ctx, auth, req, opts)
			if errExecute != nil {
				t.Fatalf("ExecuteStream: %v", errExecute)
			}
			errorsReceived := 0
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					var emptyErr codexEmptyIncompleteStreamError
					if !errors.As(chunk.Err, &emptyErr) {
						t.Fatalf("expected empty incomplete error, got %v", chunk.Err)
					}
					errorsReceived++
				}
			}
			if errorsReceived != 1 {
				t.Fatalf("terminal errors = %d, want 1", errorsReceived)
			}
			select {
			case errDisconnect := <-disconnectCh:
				t.Fatalf("unexpected downstream disconnect: %v", errDisconnect)
			default:
			}
			if generation := exec.UpstreamGeneration("zero-token-session"); generation != 1 {
				t.Fatalf("upstream generation = %d, want 1", generation)
			}

			sess := exec.getOrCreateSession("zero-token-session")
			acquired := make(chan struct{})
			go func() {
				sess.reqMu.Lock()
				defer sess.reqMu.Unlock()
				close(acquired)
			}()
			select {
			case <-acquired:
			case <-time.After(time.Second):
				t.Fatal("failed to acquire session request lock after zero-token incomplete failure")
			}
		})
	}
}

func TestCodexWebsockets_PingHandlerDoesNotBlockOnWriteMu(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	serverConnCh := make(chan *websocket.Conn, 1)
	pongReceived := make(chan string, 1)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		conn.SetPongHandler(func(appData string) error {
			pongReceived <- appData
			return nil
		})
		serverConnCh <- conn
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	clientConn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket failed: %v", errDial)
	}
	defer func() { _ = clientConn.Close() }()

	serverConn := <-serverConnCh
	defer func() { _ = serverConn.Close() }()

	sess := &codexWebsocketSession{sessionID: "test-keepalive"}
	sess.configureConn(clientConn)

	// Start client read loop so it processes control frames.
	go func() {
		for {
			if _, _, errRead := clientConn.ReadMessage(); errRead != nil {
				return
			}
		}
	}()

	// Simulate an active application message write holding writeMu.
	sess.writeMu.Lock()
	defer sess.writeMu.Unlock()

	// Upstream sends a keepalive ping while writeMu is held.
	errPing := serverConn.WriteControl(websocket.PingMessage, []byte("keepalive-ping"), time.Now().Add(time.Second))
	if errPing != nil {
		t.Fatalf("failed to send ping: %v", errPing)
	}

	// Pong must be received promptly without being starved by writeMu.
	select {
	case got := <-pongReceived:
		if got != "keepalive-ping" {
			t.Fatalf("unexpected pong payload: got %q, want keepalive-ping", got)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("pong response was blocked/starved while writeMu was held")
	}
}

func TestCodexWebsockets_KeepalivePingDuringUpload_WithSession(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	serverPongCh := make(chan string, 1)
	inWriteHook := make(chan struct{})
	var inWriteHookOnce sync.Once
	pongDeliveredDuringWrite := make(chan struct{})
	var pongDeliveredOnce sync.Once
	serverDone := make(chan struct{})
	defer close(serverDone)

	testWebsocketWritePayloadHook = func(conn *websocket.Conn) {
		inWriteHookOnce.Do(func() { close(inWriteHook) })
		// Wait until server confirms pong was received before allowing write to finish.
		select {
		case <-pongDeliveredDuringWrite:
		case <-time.After(5 * time.Second):
			t.Error("timed out waiting for pong delivery while payload write was held in hook")
		}
	}
	defer func() { testWebsocketWritePayloadHook = nil }()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		conn.SetPongHandler(func(appData string) error {
			serverPongCh <- appData
			return nil
		})

		// Start server reader loop so server processes control frames.
		readErrCh := make(chan error, 1)
		payloadReceived := make(chan struct{})
		go func() {
			signaled := false
			for {
				if _, _, errRead := conn.ReadMessage(); errRead != nil {
					readErrCh <- errRead
					return
				}
				if !signaled {
					signaled = true
					close(payloadReceived)
				}
			}
		}()

		// Wait until client has entered writeMessage and is actively holding writeMu.
		select {
		case <-inWriteHook:
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for client write hook")
			return
		}

		// Upstream sends Ping WHILE client payload write is in progress holding writeMu.
		_ = conn.WriteControl(websocket.PingMessage, []byte("session-ping"), time.Now().Add(5*time.Second))

		// Server asserts Pong arrives while client write is still blocked in the hook.
		select {
		case got := <-serverPongCh:
			if got != "session-ping" {
				t.Errorf("unexpected pong payload: got %q, want session-ping", got)
			}
			pongDeliveredOnce.Do(func() { close(pongDeliveredDuringWrite) })
		case <-time.After(5 * time.Second):
			t.Errorf("pong was not received while payload write was in progress")
			return
		}

		// The held client write is released together with the pong. Wait until the
		// request frame arrives before writing the terminal event and closing.
		select {
		case <-payloadReceived:
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for client payload after pong")
			return
		}

		// Now send terminal response.
		respPayload := []byte(`{"type":"response.completed","response":{"id":"resp-1","status":"completed","output":[]}}`)
		_ = conn.WriteMessage(websocket.TextMessage, respPayload)
		<-serverDone
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		SDKConfig: config.SDKConfig{
			DisableImageGeneration: config.DisableImageGenerationAll,
		},
	})
	auth := &cliproxyauth.Auth{ID: "auth-session-ping", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-sol",
		Payload: []byte(`{"model":"gpt-5.6-sol","input":[{"type":"message","role":"user","content":"ping test"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: "session-ping-test",
		},
	}

	result, errStream := exec.ExecuteStream(context.Background(), auth, req, opts)
	if errStream != nil {
		t.Fatalf("ExecuteStream() failed: %v", errStream)
	}

	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("chunk error: %v", chunk.Err)
		}
	}
}

func TestCodexWebsockets_KeepalivePingDuringUpload_Sessionless(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	serverPongCh := make(chan string, 1)
	inWriteHook := make(chan struct{})
	var inWriteHookOnce sync.Once
	pongDeliveredDuringWrite := make(chan struct{})
	var pongDeliveredOnce sync.Once
	serverDone := make(chan struct{})
	defer close(serverDone)

	testWebsocketWritePayloadHook = func(conn *websocket.Conn) {
		inWriteHookOnce.Do(func() { close(inWriteHook) })
		select {
		case <-pongDeliveredDuringWrite:
		case <-time.After(5 * time.Second):
			t.Error("timed out waiting for pong delivery while payload write was held in hook")
		}
	}
	defer func() { testWebsocketWritePayloadHook = nil }()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		conn.SetPongHandler(func(appData string) error {
			serverPongCh <- appData
			return nil
		})

		payloadReceived := make(chan struct{})
		go func() {
			signaled := false
			for {
				if _, _, errRead := conn.ReadMessage(); errRead != nil {
					return
				}
				if !signaled {
					signaled = true
					close(payloadReceived)
				}
			}
		}()

		// Wait until client has entered writeMessage on sessionless path.
		select {
		case <-inWriteHook:
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for client write hook")
			return
		}

		// Upstream sends Ping WHILE client payload write is in progress.
		_ = conn.WriteControl(websocket.PingMessage, []byte("sessionless-ping"), time.Now().Add(5*time.Second))

		// Server asserts Pong arrives while client write is still in progress.
		select {
		case got := <-serverPongCh:
			if got != "sessionless-ping" {
				t.Errorf("unexpected pong payload: got %q, want sessionless-ping", got)
			}
			pongDeliveredOnce.Do(func() { close(pongDeliveredDuringWrite) })
		case <-time.After(5 * time.Second):
			t.Errorf("pong was not received while payload write was in progress on sessionless connection")
			return
		}

		select {
		case <-payloadReceived:
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for client payload after pong on sessionless connection")
			return
		}

		respPayload := []byte(`{"type":"response.completed","response":{"id":"resp-1","status":"completed","output":[]}}`)
		_ = conn.WriteMessage(websocket.TextMessage, respPayload)
		<-serverDone
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		SDKConfig: config.SDKConfig{
			DisableImageGeneration: config.DisableImageGenerationAll,
		},
	})
	auth := &cliproxyauth.Auth{ID: "auth-sessionless-ping", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-sol",
		Payload: []byte(`{"model":"gpt-5.6-sol","input":[{"type":"message","role":"user","content":"ping test sessionless"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
	}

	result, errStream := exec.ExecuteStream(context.Background(), auth, req, opts)
	if errStream != nil {
		t.Fatalf("ExecuteStream() failed: %v", errStream)
	}

	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("chunk error: %v", chunk.Err)
		}
	}
}

func TestCodexWebsockets_KeepalivePingDuringUpload_NonstreamSessionless(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	serverPongCh := make(chan string, 1)
	inWriteHook := make(chan struct{})
	var inWriteHookOnce sync.Once
	pongDeliveredDuringWrite := make(chan struct{})
	var pongDeliveredOnce sync.Once
	serverDone := make(chan struct{})
	defer close(serverDone)

	testWebsocketWritePayloadHook = func(conn *websocket.Conn) {
		inWriteHookOnce.Do(func() { close(inWriteHook) })
		select {
		case <-pongDeliveredDuringWrite:
		case <-time.After(5 * time.Second):
			t.Error("timed out waiting for pong delivery while nonstream payload write was held in hook")
		}
	}
	defer func() { testWebsocketWritePayloadHook = nil }()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		conn.SetPongHandler(func(appData string) error {
			serverPongCh <- appData
			return nil
		})

		payloadReceived := make(chan struct{})
		go func() {
			signaled := false
			for {
				if _, _, errRead := conn.ReadMessage(); errRead != nil {
					return
				}
				if !signaled {
					signaled = true
					close(payloadReceived)
				}
			}
		}()

		// Wait until client has entered writeMessage on nonstream path.
		select {
		case <-inWriteHook:
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for client write hook")
			return
		}

		// Upstream sends Ping WHILE client payload write is in progress.
		_ = conn.WriteControl(websocket.PingMessage, []byte("nonstream-sessionless-ping"), time.Now().Add(5*time.Second))

		// Server asserts Pong arrives while client write is still in progress.
		select {
		case got := <-serverPongCh:
			if got != "nonstream-sessionless-ping" {
				t.Errorf("unexpected pong payload: got %q, want nonstream-sessionless-ping", got)
			}
			pongDeliveredOnce.Do(func() { close(pongDeliveredDuringWrite) })
		case <-time.After(5 * time.Second):
			t.Errorf("pong was not received while payload write was in progress on nonstream sessionless connection")
			return
		}

		select {
		case <-payloadReceived:
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for client payload after pong on nonstream sessionless connection")
			return
		}

		respPayload := []byte(`{"type":"response.completed","response":{"id":"resp-1","status":"completed","output":[]}}`)
		_ = conn.WriteMessage(websocket.TextMessage, respPayload)
		<-serverDone
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		SDKConfig: config.SDKConfig{
			DisableImageGeneration: config.DisableImageGenerationAll,
		},
	})
	auth := &cliproxyauth.Auth{ID: "auth-nonstream-ping", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-sol",
		Payload: []byte(`{"model":"gpt-5.6-sol","input":[{"type":"message","role":"user","content":"ping test nonstream"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
	}

	resp, errExec := exec.Execute(context.Background(), auth, req, opts)
	if errExec != nil {
		t.Fatalf("Execute() failed: %v", errExec)
	}
	if len(resp.Payload) == 0 {
		t.Fatal("Execute() returned empty payload")
	}
}

func TestCodexWebsockets_SessionlessBufferingImmediateTerminalClosesConnection(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	serverClosed := make(chan struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() {
			_ = conn.Close()
			close(serverClosed)
		}()

		// Read client request.
		if _, _, errRead := conn.ReadMessage(); errRead != nil {
			return
		}

		// Send immediate terminal event while buffering is enabled.
		respPayload := []byte(`{"type":"response.completed","response":{"id":"resp-1","status":"completed","output":[]}}`)
		_ = conn.WriteMessage(websocket.TextMessage, respPayload)

		// Wait until client closes connection.
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		Codex: config.CodexConfig{
			StreamBootstrapBuffering: true,
		},
		SDKConfig: config.SDKConfig{
			DisableImageGeneration: config.DisableImageGenerationAll,
		},
	})
	auth := &cliproxyauth.Auth{ID: "auth-buffering-close", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-sol",
		Payload: []byte(`{"model":"gpt-5.6-sol","input":[{"type":"message","role":"user","content":"buffering close test"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		// Sessionless
	}

	result, errStream := exec.ExecuteStream(context.Background(), auth, req, opts)
	if errStream != nil {
		t.Fatalf("ExecuteStream() failed: %v", errStream)
	}

	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("chunk error: %v", chunk.Err)
		}
	}

	// Server connection must be closed by client immediately upon terminal buffering.
	select {
	case <-serverClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("sessionless connection was not closed after immediate terminal buffering")
	}
}

func TestCodexWebsockets_LastEventAndTerminalTracking(t *testing.T) {
	conn1 := &websocket.Conn{}
	conn2 := &websocket.Conn{}
	sess := &codexWebsocketSession{sessionID: "track-session"}

	// Initially empty
	sess.resetUpstreamDisconnectError(conn1)
	if got := sess.getLastEventType(conn1); got != "" {
		t.Fatalf("initial lastEventType = %q, want empty", got)
	}

	// Non-terminal event
	sess.setLastEventType(conn1, "response.output_item.added")
	if got := sess.getLastEventType(conn1); got != "response.output_item.added" {
		t.Fatalf("lastEventType = %q, want response.output_item.added", got)
	}
	if isTerminalEvent(sess.getLastEventType(conn1)) {
		t.Fatalf("output_item.added should not be terminal")
	}

	// Terminal event
	sess.setLastEventType(conn1, "response.completed")
	if got := sess.getLastEventType(conn1); got != "response.completed" {
		t.Fatalf("lastEventType = %q, want response.completed", got)
	}
	if !isTerminalEvent(sess.getLastEventType(conn1)) {
		t.Fatalf("response.completed must be terminal")
	}

	// Reset for new connection resets tracking
	sess.resetUpstreamDisconnectError(conn2)
	if got := sess.getLastEventType(conn2); got != "" {
		t.Fatalf("reconnected lastEventType = %q, want empty", got)
	}
	// Old conn should not match
	if got := sess.getLastEventType(conn1); got != "" {
		t.Fatalf("stale conn lastEventType = %q, want empty", got)
	}
}

func TestCodexWebsockets_ChunkedWriteAllowsPongInterleaving(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	serverPongCh := make(chan string, 1)
	pongReceivedBeforeReadComplete := make(chan struct{})

	firstChunkReadOnServer := make(chan struct{})
	allowRemainingChunks := make(chan struct{})

	testWebsocketWriteChunkHook = func(chunkIndex int, totalChunks int) {
		if chunkIndex == 1 {
			// Chunk 0 was sent to the network. Now wait until server confirms it has
			// received chunk 0 and sent a keepalive Ping:
			select {
			case <-firstChunkReadOnServer:
			case <-time.After(5 * time.Second):
			}
			select {
			case <-allowRemainingChunks:
			case <-time.After(5 * time.Second):
			}
		}
	}
	defer func() { testWebsocketWriteChunkHook = nil }()

	// Large message that spans multiple 32KB chunks (128KB total).
	largeContent := strings.Repeat("A", 128*1024)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()

		conn.SetPongHandler(func(appData string) error {
			serverPongCh <- appData
			return nil
		})

		// Read the first chunk of data using NextReader, proving receipt of partial message on the wire.
		msgType, reader, errNext := conn.NextReader()
		if errNext != nil {
			t.Errorf("server NextReader error: %v", errNext)
			return
		}
		if msgType != websocket.TextMessage {
			t.Errorf("unexpected msgType: %d", msgType)
			return
		}

		firstChunk := make([]byte, 8192)
		n, errRead := io.ReadFull(reader, firstChunk)
		if errRead != nil || n < 8192 {
			t.Errorf("failed reading first chunk from wire: n=%d err=%v", n, errRead)
			return
		}

		// Server confirmed reading chunk 0 from the wire!
		close(firstChunkReadOnServer)

		// Server injects keepalive Ping while client is paused between chunks.
		_ = conn.WriteControl(websocket.PingMessage, []byte("chunked-interleaved-ping"), time.Now().Add(time.Second))

		// Goroutine to read reader so Gorilla processes the interleaved Pong frame.
		readDone := make(chan struct{})
		var totalMsg []byte
		var readErr error
		go func() {
			rest, errRest := io.ReadAll(reader)
			readErr = errRest
			totalMsg = append(firstChunk, rest...)
			close(readDone)
		}()

		// Server asserts Pong is received while remaining chunks are still paused.
		select {
		case got := <-serverPongCh:
			if got != "chunked-interleaved-ping" {
				t.Errorf("unexpected pong: got %q, want chunked-interleaved-ping", got)
			}
			close(pongReceivedBeforeReadComplete)
			close(allowRemainingChunks)
		case <-time.After(2 * time.Second):
			t.Errorf("pong was not received while client was paused between chunks")
			close(allowRemainingChunks)
			return
		}

		// Wait for read to finish now that allowRemainingChunks was closed.
		select {
		case <-readDone:
			if readErr != nil {
				t.Errorf("server ReadAll rest error: %v", readErr)
				return
			}
		case <-time.After(2 * time.Second):
			t.Errorf("timed out reading remaining message frames")
			return
		}

		if len(totalMsg) < 128*1024 {
			t.Errorf("total received payload too short: %d bytes", len(totalMsg))
			return
		}

		// Send terminal response.
		respPayload := []byte(`{"type":"response.completed","response":{"id":"resp-1","status":"completed","output":[]}}`)
		_ = conn.WriteMessage(websocket.TextMessage, respPayload)
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	clientConn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial error: %v", errDial)
	}
	defer func() { _ = clientConn.Close() }()

	sess := &codexWebsocketSession{sessionID: "session-chunked-test"}
	sess.configureConn(clientConn)
	_ = sess.activate(clientConn)
	exec := NewCodexWebsocketsExecutor(&config.Config{})
	go exec.readUpstreamLoop(sess, clientConn)

	// Write 128KB message through production sess.writeMessage path:
	payload := []byte(largeContent)
	errWrite := sess.writeMessage(clientConn, websocket.TextMessage, payload)
	if errWrite != nil {
		t.Fatalf("writeMessage failed: %v", errWrite)
	}

	select {
	case <-pongReceivedBeforeReadComplete:
	case <-time.After(2 * time.Second):
		t.Fatal("pong was not received before message read completed")
	}
}

func TestCodexWebsockets_PingLoggingRedacted(t *testing.T) {
	origOut := log.StandardLogger().Out
	origLevel := log.GetLevel()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	log.SetLevel(log.DebugLevel)
	defer func() {
		log.SetOutput(origOut)
		log.SetLevel(origLevel)
	}()

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	clientConn, _, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if errDial != nil {
		t.Fatalf("dial websocket failed: %v", errDial)
	}
	defer func() { _ = clientConn.Close() }()

	sess := &codexWebsocketSession{sessionID: "redact-session"}
	sess.configureConn(clientConn)

	sensitiveData := "SUPER-SECRET-PAYLOAD-12345"
	pingHandler := clientConn.PingHandler()
	if pingHandler == nil {
		t.Fatal("pingHandler is nil")
	}
	_ = pingHandler(sensitiveData)

	logOutput := buf.String()
	if strings.Contains(logOutput, sensitiveData) {
		t.Fatalf("log output leaked sensitive ping payload: %s", logOutput)
	}
	if !strings.Contains(logOutput, "ping_bytes=") {
		t.Fatalf("log output missing ping_bytes: %s", logOutput)
	}
}

func TestCodexWebsockets_SendErrorLogsSessionObject(t *testing.T) {
	origOut := log.StandardLogger().Out
	origLevel := log.GetLevel()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	log.SetLevel(log.DebugLevel)
	defer func() {
		log.SetOutput(origOut)
		log.SetLevel(origLevel)
	}()

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade websocket: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, errRead := conn.ReadMessage(); errRead != nil {
				return
			}
		}
	}))
	defer server.Close()

	// Deterministically cause send error by expiring write deadline right before writing.
	testWebsocketWritePayloadHook = func(conn *websocket.Conn) {
		_ = conn.SetWriteDeadline(time.Now().Add(-time.Second))
	}
	defer func() { testWebsocketWritePayloadHook = nil }()

	exec := NewCodexWebsocketsExecutor(&config.Config{
		SDKConfig: config.SDKConfig{
			DisableImageGeneration: config.DisableImageGenerationAll,
		},
	})
	auth := &cliproxyauth.Auth{ID: "auth-send-fail", Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL}}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.6-sol",
		Payload: []byte(`{"model":"gpt-5.6-sol","input":[{"type":"message","role":"user","content":"send fail"}]}`),
	}
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FromString("openai-response"),
		ResponseFormat: sdktranslator.FromString("openai-response"),
		// Sessionless -> ephemeral
	}

	result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
	if err == nil && result != nil {
		for chunk := range result.Chunks {
			if chunk.Err != nil {
				err = chunk.Err
			}
		}
	}
	if err == nil {
		t.Fatal("expected ExecuteStream to fail when connection is closed before send")
	}

	logOutput := buf.String()
	if !strings.Contains(logOutput, "session_object=ephemeral") {
		t.Fatalf("expected session_object=ephemeral in log output, got: %s", logOutput)
	}
	if !strings.Contains(logOutput, "reason=send_error") {
		t.Fatalf("expected reason=send_error in log output, got: %s", logOutput)
	}
}

func TestCodexWebsocketReconnectUpgradeRejectionRecordedWhenRequestLogDisabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

	for _, stream := range []bool{false, true} {
		name := "execute"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			var dials atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if dials.Add(1) == 1 {
					conn, errUpgrade := upgrader.Upgrade(w, r, nil)
					if errUpgrade != nil {
						return
					}
					defer func() { _ = conn.Close() }()
					for {
						if _, _, errRead := conn.ReadMessage(); errRead != nil {
							return
						}
					}
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "11")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":{"message":"codex websocket reconnect forbidden"}}`))
			}))
			defer server.Close()

			var writes atomic.Int32
			testWebsocketWritePayloadHook = func(conn *websocket.Conn) {
				if writes.Add(1) == 1 {
					_ = conn.SetWriteDeadline(time.Now().Add(-time.Second))
				}
			}
			defer func() { testWebsocketWritePayloadHook = nil }()

			ginCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx := context.WithValue(context.Background(), "gin", ginCtx)
			exec := NewCodexWebsocketsExecutor(&config.Config{
				SDKConfig: config.SDKConfig{
					DisableImageGeneration: config.DisableImageGenerationAll,
				},
			})
			auth := &cliproxyauth.Auth{
				ID:         "codex-ws-reconnect",
				Attributes: map[string]string{"api_key": "sk-test", "base_url": server.URL},
			}
			req := cliproxyexecutor.Request{
				Model:   "gpt-5.6-sol",
				Payload: []byte(`{"model":"gpt-5.6-sol","input":[{"type":"message","role":"user","content":"reconnect"}]}`),
			}
			opts := cliproxyexecutor.Options{
				SourceFormat:   sdktranslator.FormatOpenAIResponse,
				ResponseFormat: sdktranslator.FormatOpenAIResponse,
				Metadata: map[string]any{
					cliproxyexecutor.ExecutionSessionMetadataKey: "sess-codex-reconnect-" + name,
				},
			}

			var errExec error
			if stream {
				_, errExec = exec.ExecuteStream(ctx, auth, req, opts)
			} else {
				_, errExec = exec.Execute(ctx, auth, req, opts)
			}
			if errExec == nil {
				t.Fatal("expected reconnect upgrade rejection to fail")
			}

			value, exists := ginCtx.Get(logging.DeferredAPIResponseContextKey)
			if !exists {
				t.Fatal("deferred API response was not recorded on codex websocket reconnect rejection")
			}
			deferred, ok := value.(logging.DeferredAPIResponse)
			if !ok || deferred == nil {
				t.Fatalf("deferred API response = %#v, want logging.DeferredAPIResponse", value)
			}
			rendered := string(deferred.RenderAPIResponse())
			for _, want := range []string{
				"=== API RESPONSE 1 ===",
				"Status: 101",
				"=== API RESPONSE 2 ===",
				"Status: 403",
				"Retry-After: 11",
				`{"error":{"message":"codex websocket reconnect forbidden"}}`,
			} {
				if !strings.Contains(rendered, want) {
					t.Fatalf("deferred API response missing %q:\n%s", want, rendered)
				}
			}

			var transportDials atomic.Int32
			transportServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if transportDials.Add(1) == 1 {
					conn, errUpgrade := upgrader.Upgrade(w, r, nil)
					if errUpgrade != nil {
						return
					}
					defer func() { _ = conn.Close() }()
					for {
						if _, _, errRead := conn.ReadMessage(); errRead != nil {
							return
						}
					}
				}
				if hijacker, ok := w.(http.Hijacker); ok {
					if rawConn, _, errHijack := hijacker.Hijack(); errHijack == nil {
						_ = rawConn.Close()
					}
				}
			}))
			defer transportServer.Close()

			writes.Store(0)
			subGinCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
			subCtx := context.WithValue(context.Background(), "gin", subGinCtx)
			subAuth := &cliproxyauth.Auth{
				ID:         "codex-ws-transport-" + name,
				Attributes: map[string]string{"api_key": "sk-test", "base_url": transportServer.URL},
			}
			subOpts := cliproxyexecutor.Options{
				SourceFormat:   sdktranslator.FormatOpenAIResponse,
				ResponseFormat: sdktranslator.FormatOpenAIResponse,
				Metadata: map[string]any{
					cliproxyexecutor.ExecutionSessionMetadataKey: "sess-codex-transport-" + name,
				},
			}
			if stream {
				_, errExec = exec.ExecuteStream(subCtx, subAuth, req, subOpts)
			} else {
				_, errExec = exec.Execute(subCtx, subAuth, req, subOpts)
			}
			if errExec == nil {
				t.Fatal("expected transport reconnect failure")
			}
			subVal, ok := subGinCtx.Get(logging.DeferredAPIResponseContextKey)
			if !ok {
				t.Fatal("deferred API response missing on transport reconnect failure")
			}
			subRendered := string(subVal.(logging.DeferredAPIResponse).RenderAPIResponse())
			for _, want := range []string{
				"=== API RESPONSE 1 ===",
			} {
				if !strings.Contains(subRendered, want) {
					t.Fatalf("transport reconnect response missing %q:\n%s", want, subRendered)
				}
			}

			initServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hijacker, ok := w.(http.Hijacker)
				if !ok {
					t.Error("hijacker unsupported")
					return
				}
				rawConn, rawBuf, errHijack := hijacker.Hijack()
				if errHijack != nil {
					t.Errorf("hijack: %v", errHijack)
					return
				}
				_, _ = rawBuf.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: invalid\r\n\r\n")
				_ = rawBuf.Flush()
				_ = rawConn.Close()
			}))
			defer initServer.Close()

			initGinCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
			initCtx := context.WithValue(context.Background(), "gin", initGinCtx)
			initAuth := &cliproxyauth.Auth{
				ID:         "codex-ws-init-" + name,
				Attributes: map[string]string{"api_key": "sk-test", "base_url": initServer.URL},
			}
			initOpts := cliproxyexecutor.Options{
				SourceFormat:   sdktranslator.FormatOpenAIResponse,
				ResponseFormat: sdktranslator.FormatOpenAIResponse,
			}
			if stream {
				_, errExec = exec.ExecuteStream(initCtx, initAuth, req, initOpts)
			} else {
				_, errExec = exec.Execute(initCtx, initAuth, req, initOpts)
			}
			if errExec == nil {
				t.Fatal("expected initial invalid-101 handshake to fail")
			}
			initVal, ok := initGinCtx.Get(logging.DeferredAPIResponseContextKey)
			if !ok {
				t.Fatal("deferred API response missing on initial invalid-101 handshake")
			}
			initRendered := string(initVal.(logging.DeferredAPIResponse).RenderAPIResponse())
			if !strings.Contains(initRendered, "Status: 101") || strings.Contains(initRendered, "Error: dial:") {
				t.Fatalf("initial handshake response must contain only upstream details:\n%s", initRendered)
			}
		})
	}
}

type zeroTokenIncompleteLifecycle struct {
	cancel context.CancelFunc
}

func (*zeroTokenIncompleteLifecycle) Bind(func() error) error { return nil }
func (l *zeroTokenIncompleteLifecycle) End(string)            { l.cancel() }

func (s *codexWebsocketSession) setActive(conn *websocket.Conn, ch chan codexWebsocketRead) {
	if s == nil {
		return
	}
	s.activeMu.Lock()
	s.setActiveLocked(conn, ch)
	s.activeMu.Unlock()
}

func TestCodexWebsocketErrorStatusClassifiesStatuslessHeaderlessKnownCodes(t *testing.T) {
	limitPayload := []byte(`{"type":"error","error":{"code":"websocket_connection_limit_reached","message":"limit reached"}}`)
	limitErr, ok := parseCodexWebsocketError(limitPayload)
	if !ok {
		t.Fatal("expected statusless/headerless websocket_connection_limit_reached to be classified")
	}
	if got := statusCodeFromTestError(t, limitErr); got != http.StatusTooManyRequests {
		t.Fatalf("connection limit status = %d, want %d", got, http.StatusTooManyRequests)
	}
	if retryErr, ok := limitErr.(interface{ RetryAfter() *time.Duration }); !ok || retryErr.RetryAfter() == nil || *retryErr.RetryAfter() != 0 {
		t.Fatalf("connection limit RetryAfter = %#v, want immediate 0s retry", limitErr)
	}

	prevNotFoundPayload := []byte(`{"type":"error","error":{"code":"previous_response_not_found","message":"Previous response not found"}}`)
	prevErr, ok := parseCodexWebsocketError(prevNotFoundPayload)
	if !ok {
		t.Fatal("expected statusless/headerless previous_response_not_found to be classified")
	}
	if got := statusCodeFromTestError(t, prevErr); got != http.StatusBadRequest {
		t.Fatalf("previous_response_not_found status = %d, want %d", got, http.StatusBadRequest)
	}
}

func TestFinalizeCodexHeadersSIWCAndOperatorPrecedence(t *testing.T) {
	body := []byte(`{"client_metadata":{"x-codex-window-id":"meta-window","x-codex-turn-metadata":"{\"tool_namespaces_info\":{\"a\":1},\"turn\":\"t1\"}","session_id":"meta-session","x-codex-turn-state":"meta-state"}}`)
	auth := &cliproxyauth.Auth{
		ID:       "codex-header-precedence",
		Provider: "codex",
		Attributes: map[string]string{
			"header:X-Codex-Window-Id": "operator-window",
			"header:Session-Id":        "operator-session",
		},
	}

	t.Run("siwc_skips_chatgpt_client_metadata_headers", func(t *testing.T) {
		httpHeaders := http.Header{"Session-Id": []string{"siwc-session"}}
		finalizeCodexHTTPHeaders(context.Background(), httpHeaders, auth, true, body, "gpt-5-codex", nil)
		if got := httpHeaders.Get("Session-Id"); got != "siwc-session" {
			t.Fatalf("HTTP SIWC Session-Id = %q, want siwc-session", got)
		}
		if got := httpHeaders.Get("X-Codex-Window-Id"); got != "" {
			t.Fatalf("HTTP SIWC X-Codex-Window-Id = %q, want empty", got)
		}
		if got := httpHeaders.Get("X-Codex-Turn-Metadata"); got != "" {
			t.Fatalf("HTTP SIWC X-Codex-Turn-Metadata = %q, want empty", got)
		}

		wsHeaders := http.Header{"Session-Id": []string{"siwc-session"}}
		finalizeCodexWebsocketHeaders(context.Background(), wsHeaders, auth, true, body, "gpt-5-codex", nil)
		if got := wsHeaders.Get("Session-Id"); got != "siwc-session" {
			t.Fatalf("WS SIWC Session-Id = %q, want siwc-session", got)
		}
		if got := wsHeaders.Get("X-Codex-Window-Id"); got != "" {
			t.Fatalf("WS SIWC X-Codex-Window-Id = %q, want empty", got)
		}
	})

	t.Run("operator_headers_override_client_metadata_and_strip_tool_namespaces", func(t *testing.T) {
		headers := http.Header{
			"X-Codex-Window-Id": []string{"operator-window"},
			"Session-Id":        []string{"operator-session"},
		}
		finalizeCodexHTTPHeaders(context.Background(), headers, auth, false, body, "gpt-5-codex", nil)
		if got := headers.Get("X-Codex-Window-Id"); got != "operator-window" {
			t.Fatalf("X-Codex-Window-Id = %q, want operator-window", got)
		}
		if got := headers.Get("Session-Id"); got != "operator-session" {
			t.Fatalf("Session-Id = %q, want operator-session", got)
		}
		turnMeta := headers.Get("X-Codex-Turn-Metadata")
		if ojson.Get(turnMeta, "tool_namespaces_info").Exists() {
			t.Fatalf("X-Codex-Turn-Metadata retained tool_namespaces_info: %s", turnMeta)
		}
		if got := ojson.Get(turnMeta, "turn").String(); got != "t1" {
			t.Fatalf("X-Codex-Turn-Metadata turn = %q, want t1: %s", got, turnMeta)
		}
	})
}

type recordingCodexLifecycle struct {
	mu      sync.Mutex
	closeFn func() error
	once    sync.Once
	ended   atomic.Int32
	reason  string
}

func (l *recordingCodexLifecycle) Bind(closeFn func() error) error {
	l.mu.Lock()
	l.closeFn = closeFn
	l.mu.Unlock()
	return nil
}

func (l *recordingCodexLifecycle) End(reason string) {
	l.once.Do(func() {
		l.mu.Lock()
		l.reason = reason
		closeFn := l.closeFn
		l.mu.Unlock()
		l.ended.Add(1)
		if closeFn != nil {
			_ = closeFn()
		}
	})
}

func TestCodexWebsocketReadLoopIdleVsActiveDisconnectHomeLifecycle(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

	t.Run("idle_disconnect_ends_lifecycle", func(t *testing.T) {
		closeUpstream := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, errUpgrade := upgrader.Upgrade(w, r, nil)
			if errUpgrade != nil {
				return
			}
			<-closeUpstream
			_ = conn.Close()
		}))
		defer server.Close()

		conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if errDial != nil {
			t.Fatalf("dial websocket: %v", errDial)
		}
		closer := newWebsocketConnectionCloser(conn)
		lifecycle := &recordingCodexLifecycle{}
		sess := &codexWebsocketSession{
			sessionID:  "idle-disconnect-lifecycle",
			conn:       conn,
			connCloser: closer,
			readerConn: conn,
		}
		if errBind := sess.bindExecutionLifecycle(cliproxyexecutor.Options{ExecutionLifecycle: lifecycle}, conn, closer, "gpt-5-codex"); errBind != nil {
			t.Fatalf("bind lifecycle: %v", errBind)
		}

		exec := NewCodexWebsocketsExecutor(nil)
		loopDone := make(chan struct{})
		go func() {
			defer close(loopDone)
			exec.readUpstreamLoop(sess, conn)
		}()

		close(closeUpstream)
		select {
		case <-loopDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for idle readUpstreamLoop exit")
		}
		if got := lifecycle.ended.Load(); got != 1 {
			t.Fatalf("idle disconnect lifecycle End count = %d, want 1", got)
		}
	})

	t.Run("active_reader_disconnect_preserves_lifecycle_and_delivers_reset", func(t *testing.T) {
		closeUpstream := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, errUpgrade := upgrader.Upgrade(w, r, nil)
			if errUpgrade != nil {
				return
			}
			<-closeUpstream
			_ = conn.Close()
		}))
		defer server.Close()

		conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if errDial != nil {
			t.Fatalf("dial websocket: %v", errDial)
		}
		closer := newWebsocketConnectionCloser(conn)
		lifecycle := &recordingCodexLifecycle{}
		sess := &codexWebsocketSession{
			sessionID:  "active-disconnect-lifecycle",
			conn:       conn,
			connCloser: closer,
			readerConn: conn,
		}
		if errBind := sess.bindExecutionLifecycle(cliproxyexecutor.Options{ExecutionLifecycle: lifecycle}, conn, closer, "gpt-5-codex"); errBind != nil {
			t.Fatalf("bind lifecycle: %v", errBind)
		}
		activeCh := sess.activateCodex(conn)
		// Observe the cancellation boundary synchronously, before the reader resumes.
		detachedBeforeWake := false
		cancelActive := sess.activeCancel
		sess.activeCancel = func() {
			detachedBeforeWake = sess.conn == nil && sess.upstreamGeneration == 1
			cancelActive()
		}

		exec := NewCodexWebsocketsExecutor(nil)
		loopDone := make(chan struct{})
		go func() {
			defer close(loopDone)
			exec.readUpstreamLoop(sess, conn)
		}()

		close(closeUpstream)
		select {
		case <-loopDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for active readUpstreamLoop exit")
		}
		if !detachedBeforeWake {
			t.Fatal("active reader resumed before the stale connection and replay generation were updated")
		}
		if got := lifecycle.ended.Load(); got != 0 {
			t.Fatalf("active disconnect lifecycle End count = %d, want 0 (preserved for recovery)", got)
		}
		if errRead := sess.closedActiveErrorFor(activeCh); errRead == nil {
			t.Fatal("expected active reader reset error to be recorded")
		}
	})
}
