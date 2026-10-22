package executor

import (
	"net/http"
	"testing"

	"github.com/MoeForge/moego/ojson"
)

func TestCodexParallelToolCalls(t *testing.T) {
	for _, tc := range []struct {
		name, body, want string
	}{
		{"missing tools", `{"parallel_tool_calls":true}`, `{}`},
		{"empty tools", `{"tools":[],"parallel_tool_calls":false}`, `{"tools":[]}`},
		{"function tool", `{"tools":[{"type":"function","name":"lookup"}],"parallel_tool_calls":true}`, `{"tools":[{"type":"function","name":"lookup"}],"parallel_tool_calls":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := ojson.NewDocString(tc.body)
			normalizeCodexParallelToolCallsForToolsDoc(doc)
			if got := doc.String(); got != tc.want {
				t.Fatalf("request = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestCodexResponsesLiteToolCalls(t *testing.T) {
	headers := make(http.Header)
	headers.Set(codexResponsesLiteHeader, "true")
	for _, tc := range []struct {
		name, body string
		headers    http.Header
	}{
		{"metadata", `{"tools":[{"type":"function","name":"lookup"}],"parallel_tool_calls":true,"client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":"true"}}`, nil},
		{"header", `{"instructions":"hello"}`, headers},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := ojson.NewDocString(tc.body)
			if !normalizeCodexResponsesLiteRequestDoc(doc, tc.headers) || doc.Get("parallel_tool_calls").Type != ojson.False || doc.Get("instructions").Exists() {
				t.Fatalf("want a Lite request with parallel calls disabled, got %s", doc.String())
			}
		})
	}
}
