package helps

import (
	"strings"

	"github.com/MoeForge/moego/ojson"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

const (
	// CodexEmptyIncompleteStreamMessage is the error message emitted when upstream ChatGPT Codex
	// terminates with response.incomplete having 0 output tokens and 0 content output.
	CodexEmptyIncompleteStreamMessage = "stream error: upstream terminated with incomplete empty response (0 tokens)"
)

// HasMeaningfulCodexOutputDelta reports whether an event carries non-empty generated content
// (such as non-empty text, reasoning, or function call arguments delta).
func HasMeaningfulCodexOutputDelta(eventData []byte) bool {
	eventType := ojson.GetBytesNoCopy(eventData, "type").String()
	switch eventType {
	case "response.output_text.delta", "response.refusal.delta", "response.reasoning_text.delta",
		"response.reasoning_summary_text.delta", "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
		return strings.TrimSpace(ojson.GetBytesNoCopy(eventData, "delta").String()) != ""
	}
	return false
}

// IsCodexEmptyStreamFailure detects silent aborts when translating to another protocol.
// Responses clients consume response.incomplete directly, including its reason and usage.
func IsCodexEmptyStreamFailure(format sdktranslator.Format, eventData []byte, outputItemsCount int, sawOutputDelta bool) bool {
	if format == sdktranslator.FormatOpenAIResponse || format == sdktranslator.FormatCodex {
		return false
	}
	if sawOutputDelta || outputItemsCount > 0 || ojson.GetBytesNoCopy(eventData, "type").String() != "response.incomplete" {
		return false
	}
	// A requested interruption or a moderation decision can precede the first token.
	switch ojson.GetBytesNoCopy(eventData, "response.incomplete_details.reason").String() {
	case "interrupted", "content_filter":
		return false
	}
	output := ojson.GetBytesNoCopy(eventData, "response.output")
	if output.IsArray() && len(output.Array()) > 0 {
		return false
	}
	outputTokens := ojson.GetBytesNoCopy(eventData, "response.usage.output_tokens")
	return outputTokens.Type == ojson.Number && outputTokens.Raw == "0"
}
