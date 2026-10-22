package executor

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestCodexWebsocketsExecutorRestoresMultiAgentV2NamespaceAcrossIncrementalTurns(t *testing.T) {
	for _, tt := range []struct {
		name   string
		stream bool
	}{
		{name: "execute"},
		{name: "stream", stream: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			capturedPayload := make(chan []byte, 6)
			var connectionCount atomic.Int32
			var requestCount atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				connectionCount.Add(1)
				conn, errUpgrade := upgrader.Upgrade(w, request, nil)
				if errUpgrade != nil {
					t.Errorf("upgrade websocket: %v", errUpgrade)
					return
				}
				defer func() { _ = conn.Close() }()

				for {
					_, payload, errRead := conn.ReadMessage()
					if errRead != nil {
						return
					}
					capturedPayload <- append([]byte(nil), payload...)
					turn := requestCount.Add(1)
					completed := []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%d","object":"response","status":"completed","output":[{"type":"function_call","name":"spawn_agent","namespace":"collaboration-optimize","arguments":"{}","call_id":"call_%d"}]}}`, turn, turn))
					if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
						t.Errorf("write websocket response: %v", errWrite)
						return
					}
					if turn == 6 {
						return
					}
				}
			}))
			t.Cleanup(server.Close)

			cfg := &config.Config{}
			cfg.Client.Codex.OptimizeMultiAgentV2 = true
			cfg.Payload.Override = []config.PayloadRule{{
				Models: []config.PayloadModelRule{{Name: "*", Match: []map[string]any{{"input.1.namespace": "collaboration-optimize"}}}},
				Params: map[string]any{"input.1.name": "operator_alias"},
			}}
			executor := NewCodexWebsocketsExecutor(cfg)
			const executionSessionID = "multi-agent-v2-incremental"
			t.Cleanup(func() { executor.CloseExecutionSession(executionSessionID) })
			auth := &cliproxyauth.Auth{
				ID: "codex-test",
				Attributes: map[string]string{
					"base_url": server.URL,
					"api_key":  "test",
				},
			}
			opts := cliproxyexecutor.Options{
				SourceFormat:   sdktranslator.FromString("openai-response"),
				ResponseFormat: sdktranslator.FromString("openai-response"),
				Headers:        http.Header{"User-Agent": []string{"overridden-client/1.0"}},
				Metadata: map[string]any{
					cliproxyexecutor.ExecutionSessionMetadataKey: executionSessionID,
				},
			}
			execute := func(payload []byte) []byte {
				t.Helper()
				req := cliproxyexecutor.Request{Model: "gpt-5.4", Payload: payload}
				if !tt.stream {
					response, errExecute := executor.Execute(codexSpawnAgentTestContext(), auth, req, opts)
					if errExecute != nil {
						t.Fatalf("Execute() error = %v", errExecute)
					}
					return response.Payload
				}

				result, errExecute := executor.ExecuteStream(codexSpawnAgentTestContext(), auth, req, opts)
				if errExecute != nil {
					t.Fatalf("ExecuteStream() error = %v", errExecute)
				}
				var responsePayload []byte
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						t.Fatalf("stream chunk error = %v", chunk.Err)
					}
					responsePayload = append(responsePayload, chunk.Payload...)
				}
				return responsePayload
			}

			firstClientPayload := execute(codexSpawnAgentTestPayload())
			firstUpstreamPayload := <-capturedPayload
			if namespace := ojson.GetBytes(firstUpstreamPayload, "input.0.tools.0.name").String(); namespace != "collaboration-optimize" {
				t.Fatalf("first upstream namespace = %q, want collaboration-optimize", namespace)
			}
			assertCodexSpawnAgentClientNamespace(t, firstClientPayload)

			// Responses Lite repeats the inventory and can resume history without
			// repeating the additional_tools item from the parent.
			continueTurn := func(parent int, wantNamespace, wantName string) []byte {
				t.Helper()
				request := fmt.Sprintf(`{
					"model":"gpt-5.4","previous_response_id":"resp_%[1]d",
					"input":[
						{"type":"function_call_output","call_id":"call_%[1]d","output":"done"},
						{"type":"function_call","namespace":"collaboration","name":"spawn_agent","call_id":"history_%[1]d","arguments":"{}"},
						{"type":"function_call_output","call_id":"history_%[1]d","output":"done"}
					],
					"client_metadata":{"x-codex-turn-metadata":"{\"tool_namespaces_info\":{\"collaboration\":{\"name\":\"collaboration\",\"functions\":{\"spawn_agent\":{\"code_mode_name\":\"collaboration__spawn_agent\"}}}}}"}
				}`, parent)
				response := execute([]byte(request))
				upstream := <-capturedPayload
				call := ojson.GetBytesNoCopy(upstream, "input.1")
				if call.Get("namespace").String() != wantNamespace || call.Get("name").String() != wantName {
					t.Fatalf("historical call after payload rules = %s, want %s.%s", call.Raw, wantNamespace, wantName)
				}
				metadata := ojson.GetBytesNoCopy(upstream, "client_metadata.x-codex-turn-metadata").String()
				namespace := ojson.Get(metadata, "tool_namespaces_info."+wantNamespace)
				if namespace.Get("name").String() != wantNamespace || namespace.Get("functions.spawn_agent.code_mode_name").String() != wantNamespace+"__spawn_agent" {
					t.Fatalf("tool inventory for %q = %s", wantNamespace, metadata)
				}
				return response
			}
			assertCodexSpawnAgentClientNamespace(t, continueTurn(1, "collaboration-optimize", "operator_alias"))

			conflictingRequest := []byte(`{"model":"gpt-5.4","tools":[{"type":"namespace","name":"collaboration-optimize","tools":[{"type":"function","name":"spawn_agent","description":"User-defined tool."}]}],"input":[{"type":"message","role":"user","content":"use the user-defined namespace"}]}`)
			conflictingClientPayload := execute(conflictingRequest)
			conflictingUpstreamPayload := <-capturedPayload
			if namespace := ojson.GetBytes(conflictingUpstreamPayload, "tools.0.name").String(); namespace != "collaboration-optimize" {
				t.Fatalf("conflicting upstream namespace = %q, want collaboration-optimize", namespace)
			}
			if !strings.Contains(string(conflictingClientPayload), `"namespace":"collaboration-optimize"`) {
				t.Fatalf("user-defined collaboration-optimize namespace was rewritten: %s", conflictingClientPayload)
			}

			fourthClientPayload := continueTurn(3, "collaboration", "spawn_agent")
			if !strings.Contains(string(fourthClientPayload), `"namespace":"collaboration-optimize"`) {
				t.Fatalf("user-defined namespace was rewritten on the post-conflict incremental turn: %s", fourthClientPayload)
			}

			fifthClientPayload := execute(codexSpawnAgentTestPayload())
			fifthUpstreamPayload := <-capturedPayload
			if namespace := ojson.GetBytes(fifthUpstreamPayload, "input.0.tools.0.name").String(); namespace != "collaboration-optimize" {
				t.Fatalf("re-enabled upstream namespace = %q, want collaboration-optimize", namespace)
			}
			assertCodexSpawnAgentClientNamespace(t, fifthClientPayload)

			sixthRequest := []byte(`{"model":"gpt-5.4","previous_response_id":"resp_5","input":[{"type":"function_call_output","call_id":"call_5","output":"done"}]}`)
			sixthClientPayload := execute(sixthRequest)
			sixthUpstreamPayload := <-capturedPayload
			if ojson.GetBytesNoCopy(sixthUpstreamPayload, `input.#(type=="additional_tools")`).Exists() ||
				ojson.GetBytesNoCopy(sixthUpstreamPayload, `tools.#(type=="namespace")`).Exists() {
				t.Fatalf("incremental request repeated the tool declarations: %s", sixthUpstreamPayload)
			}
			assertCodexSpawnAgentClientNamespace(t, sixthClientPayload)

			if got := connectionCount.Load(); got != 1 {
				t.Fatalf("upstream websocket connections = %d, want 1", got)
			}
		})
	}
}

func TestCodexWebsocketsExecutorOptimizeMultiAgentV2(t *testing.T) {
	modelID := "codex-websocket-spawn-agent-test-model"
	clientID := "codex-websocket-spawn-agent-test-client"
	modelRegistry := registry.GetGlobalRegistry()
	modelRegistry.RegisterClient(clientID, "codex", []*registry.ModelInfo{{
		ID:          modelID,
		Description: "Executor test model.",
		Thinking: &registry.ThinkingSupport{
			Levels: []string{"low", "medium", "high"},
		},
	}})
	defer modelRegistry.UnregisterClient(clientID)

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	capturedPayload := make(chan []byte, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		conn, errUpgrade := upgrader.Upgrade(w, request, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		defer func() { _ = conn.Close() }()
		_, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			t.Errorf("read websocket request: %v", errRead)
			return
		}
		capturedPayload <- payload
		namespace := ojson.GetBytes(payload, "input.0.tools.0.name").String()
		completed := []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_1","object":"response","status":"completed","output":[{"type":"function_call","name":"spawn_agent","namespace":%q,"arguments":"{}","call_id":"call_1"}]}}`, namespace))
		if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
			t.Errorf("write websocket response: %v", errWrite)
		}
	}))
	defer server.Close()

	auth := &cliproxyauth.Auth{Attributes: map[string]string{
		"base_url": server.URL,
		"api_key":  "test",
	}}
	req := cliproxyexecutor.Request{Model: "gpt-5.4", Payload: codexSpawnAgentTestPayload()}
	opts := cliproxyexecutor.Options{
		SourceFormat: sdktranslator.FromString("openai-response"),
		Headers:      http.Header{"User-Agent": []string{"overridden-client/1.0"}},
	}

	for _, tt := range []struct {
		name    string
		enabled bool
		stream  bool
	}{
		{name: "execute enabled", enabled: true},
		{name: "execute disabled", enabled: false},
		{name: "stream enabled", enabled: true, stream: true},
		{name: "stream disabled", enabled: false, stream: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			executor := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{Client: config.ClientConfig{Codex: config.CodexClientConfig{OptimizeMultiAgentV2: tt.enabled}}}})
			var clientPayload []byte
			if tt.stream {
				result, errExecute := executor.ExecuteStream(codexSpawnAgentTestContext(), auth, req, opts)
				if errExecute != nil {
					t.Fatalf("ExecuteStream() error = %v", errExecute)
				}
				for chunk := range result.Chunks {
					clientPayload = append(clientPayload, chunk.Payload...)
				}
			} else {
				response, errExecute := executor.Execute(codexSpawnAgentTestContext(), auth, req, opts)
				if errExecute != nil {
					t.Fatalf("Execute() error = %v", errExecute)
				}
				clientPayload = response.Payload
			}
			upstreamPayload := <-capturedPayload
			assertCodexSpawnAgentOptimization(t, upstreamPayload, modelID, tt.enabled)
			assertCodexSpawnAgentRequestMessage(t, upstreamPayload, tt.enabled)
			assertCodexSpawnAgentClientNamespace(t, clientPayload)
		})
	}
}

func TestCodexWebsocketsExecutorOptimizeMultiAgentV2IncrementalSendMessage(t *testing.T) {
	for _, tt := range []struct {
		name   string
		stream bool
	}{
		{name: "execute"},
		{name: "stream", stream: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			capturedPayload := make(chan []byte, 2)
			var requestCount atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				conn, errUpgrade := upgrader.Upgrade(w, request, nil)
				if errUpgrade != nil {
					t.Errorf("upgrade websocket: %v", errUpgrade)
					return
				}
				defer func() { _ = conn.Close() }()

				for {
					_, payload, errRead := conn.ReadMessage()
					if errRead != nil {
						return
					}
					capturedPayload <- append([]byte(nil), payload...)
					turn := requestCount.Add(1)
					completed := []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%d","object":"response","status":"completed","output":[{"type":"function_call","name":"send_message","namespace":"collaboration-optimize","arguments":"{}","call_id":"call_%d"}]}}`, turn, turn))
					if errWrite := conn.WriteMessage(websocket.TextMessage, completed); errWrite != nil {
						t.Errorf("write websocket response: %v", errWrite)
						return
					}
					if turn == 2 {
						return
					}
				}
			}))
			t.Cleanup(server.Close)

			executor := NewCodexWebsocketsExecutor(&config.Config{SDKConfig: config.SDKConfig{Client: config.ClientConfig{Codex: config.CodexClientConfig{OptimizeMultiAgentV2: true}}}})
			executionSessionID := "multi-agent-v2-incremental-send-message-" + tt.name
			t.Cleanup(func() { executor.CloseExecutionSession(executionSessionID) })
			auth := &cliproxyauth.Auth{
				ID: "codex-test",
				Attributes: map[string]string{
					"base_url": server.URL,
					"api_key":  "test",
				},
			}
			opts := cliproxyexecutor.Options{
				SourceFormat:   sdktranslator.FromString("openai-response"),
				ResponseFormat: sdktranslator.FromString("openai-response"),
				Headers:        http.Header{"User-Agent": []string{"codex_exec/0.179.0"}},
				Metadata: map[string]any{
					cliproxyexecutor.ExecutionSessionMetadataKey: executionSessionID,
				},
			}
			execute := func(payload []byte) []byte {
				t.Helper()
				req := cliproxyexecutor.Request{Model: "gpt-5.4", Payload: payload}
				if !tt.stream {
					response, errExecute := executor.Execute(context.Background(), auth, req, opts)
					if errExecute != nil {
						t.Fatalf("Execute() error = %v", errExecute)
					}
					return response.Payload
				}
				result, errExecute := executor.ExecuteStream(context.Background(), auth, req, opts)
				if errExecute != nil {
					t.Fatalf("ExecuteStream() error = %v", errExecute)
				}
				var responsePayload []byte
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						t.Fatalf("stream chunk error = %v", chunk.Err)
					}
					responsePayload = append(responsePayload, chunk.Payload...)
				}
				return responsePayload
			}

			firstRequest := []byte(`{"model":"gpt-5.4","input":[{"type":"additional_tools","role":"developer","tools":[{"type":"namespace","name":"collaboration","tools":[{"type":"function","name":"send_message","description":"Send a message.","parameters":{"type":"object","properties":{"message":{"type":"string","encrypted":true}}}}]}]},{"type":"message","role":"user","content":[{"type":"input_text","text":"Reply OK."}]}]}`)
			firstClientPayload := execute(firstRequest)
			firstUpstreamPayload := <-capturedPayload
			if namespace := ojson.GetBytes(firstUpstreamPayload, "input.0.tools.0.name").String(); namespace != "collaboration-optimize" {
				t.Fatalf("first upstream namespace = %q, want collaboration-optimize", namespace)
			}
			if encrypted := ojson.GetBytes(firstUpstreamPayload, "input.0.tools.0.tools.0.parameters.properties.message.encrypted"); encrypted.Exists() {
				t.Fatalf("first upstream message.encrypted was not removed: %s", encrypted.Raw)
			}
			assertCodexSpawnAgentClientNamespace(t, firstClientPayload)

			secondRequest := []byte(`{"model":"gpt-5.4","previous_response_id":"resp_1","input":[{"type":"function_call_output","call_id":"call_1","output":"ok"}]}`)
			secondClientPayload := execute(secondRequest)
			<-capturedPayload
			assertCodexSpawnAgentClientNamespace(t, secondClientPayload)
		})
	}
}
