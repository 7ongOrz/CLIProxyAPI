package helps

import (
	"testing"

	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestHasMeaningfulCodexOutputDelta(t *testing.T) {
	for _, tc := range []struct {
		event string
		want  bool
	}{
		{`{"type":"response.output_text.delta","delta":""}`, false},
		{`{"type":"response.output_text.delta","delta":"   "}`, false},
		{`{"type":"response.reasoning_text.delta","delta":""}`, false},
		{`{"type":"response.function_call_arguments.delta","delta":""}`, false},
		{`{"type":"response.output_text.delta","delta":"Hello"}`, true},
		{`{"type":"response.reasoning_text.delta","delta":"thinking"}`, true},
		{`{"type":"response.function_call_arguments.delta","delta":"{\"id\":1}"}`, true},
		{`{"type":"response.custom_tool_call_input.delta","delta":"*** Begin Patch"}`, true},
	} {
		if got := HasMeaningfulCodexOutputDelta([]byte(tc.event)); got != tc.want {
			t.Errorf("event %s: meaningful delta = %t, want %t", tc.event, got, tc.want)
		}
	}
}

func TestIsCodexEmptyStreamFailure(t *testing.T) {
	const empty = `{"type":"response.incomplete","response":{"output":[],"usage":{"output_tokens":0}}}`
	for _, tc := range []struct {
		name     string
		format   sdktranslator.Format
		event    string
		items    int
		sawDelta bool
		want     bool
	}{
		{name: "Responses", format: sdktranslator.FormatOpenAIResponse, event: empty},
		{name: "Codex", format: sdktranslator.FormatCodex, event: empty},
		{name: "empty chat completion", format: sdktranslator.FormatOpenAI, event: empty, want: true},
		{name: "partial delta", format: sdktranslator.FormatOpenAI, event: empty, sawDelta: true},
		{name: "completed item", format: sdktranslator.FormatOpenAI, event: empty, items: 1},
		{name: "interruption", format: sdktranslator.FormatOpenAI, event: `{"type":"response.incomplete","response":{"incomplete_details":{"reason":"interrupted"},"usage":{"output_tokens":0}}}`},
		{name: "moderation", format: sdktranslator.FormatOpenAI, event: `{"type":"response.incomplete","response":{"incomplete_details":{"reason":"content_filter"},"usage":{"output_tokens":0}}}`},
		{name: "nonempty output", format: sdktranslator.FormatOpenAI, event: `{"type":"response.incomplete","response":{"output":[{"type":"message"}],"usage":{"output_tokens":0}}}`},
		{name: "completed", format: sdktranslator.FormatOpenAI, event: `{"type":"response.completed","response":{"usage":{"output_tokens":0}}}`},
		{name: "positive tokens", format: sdktranslator.FormatOpenAI, event: `{"type":"response.incomplete","response":{"usage":{"output_tokens":5}}}`},
		{name: "fractional tokens", format: sdktranslator.FormatOpenAI, event: `{"type":"response.incomplete","response":{"usage":{"output_tokens":0.5}}}`},
		{name: "missing tokens", format: sdktranslator.FormatOpenAI, event: `{"type":"response.incomplete","response":{"usage":{}}}`},
		{name: "null tokens", format: sdktranslator.FormatOpenAI, event: `{"type":"response.incomplete","response":{"usage":{"output_tokens":null}}}`},
	} {
		if got := IsCodexEmptyStreamFailure(tc.format, []byte(tc.event), tc.items, tc.sawDelta); got != tc.want {
			t.Errorf("%s: failure = %t, want %t", tc.name, got, tc.want)
		}
	}
}
