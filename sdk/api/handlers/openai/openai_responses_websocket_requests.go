package openai

import (
	"bytes"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	log "github.com/sirupsen/logrus"
)

func normalizeResponsesWebsocketRequest(rawJSON []byte, lastRequest []byte, lastResponseOutput []byte, allowCompactionReplayBypass bool) ([]byte, *interfaces.ErrorMessage) {
	requestType := strings.TrimSpace(ojson.GetBytes(rawJSON, "type").String())
	switch requestType {
	case wsRequestTypeCreate:
		if len(lastRequest) == 0 {
			return normalizeResponseCreateRequest(ojson.NewDoc(rawJSON), nil, allowCompactionReplayBypass)
		}
		return normalizeResponseSubsequentRequest(rawJSON, lastRequest, lastResponseOutput, allowCompactionReplayBypass)
	case wsRequestTypeAppend:
		return normalizeResponseSubsequentRequest(rawJSON, lastRequest, lastResponseOutput, allowCompactionReplayBypass)
	default:
		return nil, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("unsupported websocket request type: %s", requestType),
		}
	}
}

func normalizeResponseCreateRequest(doc *ojson.Doc, lastRequest []byte, allowCompactionReplayBypass bool) ([]byte, *interfaces.ErrorMessage) {
	input := doc.Get("input")
	if input.Exists() && !input.IsArray() {
		return nil, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("websocket request requires array field: input"),
		}
	}

	if inputContainsFullTranscript(input) && !allowCompactionReplayBypass {
		return nil, responsesWebsocketUnsupportedCompactionReplayError()
	}
	normalizeResponseTranscriptReplacementDoc(doc, lastRequest)
	if !input.Exists() {
		_ = doc.SetRawBytes("input", []byte("[]"))
	}

	modelName := strings.TrimSpace(doc.Get("model").String())
	if modelName == "" {
		return nil, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("missing model in response.create request"),
		}
	}
	return doc.Bytes(), nil
}

func normalizeResponseSubsequentRequest(rawJSON []byte, lastRequest []byte, lastResponseOutput []byte, allowCompactionReplayBypass bool) ([]byte, *interfaces.ErrorMessage) {
	if len(lastRequest) == 0 {
		return nil, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("websocket request received before response.create"),
		}
	}

	nextInput, errInput := responsesWebsocketFollowupInput(rawJSON)
	if errInput != nil {
		return nil, errInput
	}

	doc := ojson.NewDoc(rawJSON)
	if inputContainsFullTranscript(nextInput) {
		if !allowCompactionReplayBypass {
			return nil, responsesWebsocketUnsupportedCompactionReplayError()
		}
		log.Infof("responses websocket: full transcript detected, skipping stale merge (input items=%d)", len(nextInput.Array()))
	} else if !shouldReplaceWebsocketTranscript(rawJSON, nextInput, lastRequest, lastResponseOutput) {
		mergedInput, errMerge := mergeResponsesWebsocketInput(lastRequest, lastResponseOutput, nextInput.Array())
		if errMerge != nil {
			return nil, &interfaces.ErrorMessage{StatusCode: http.StatusBadRequest, Error: errMerge}
		}
		if errSet := doc.SetRawBytes("input", mergedInput); errSet != nil {
			return nil, &interfaces.ErrorMessage{
				StatusCode: http.StatusBadRequest,
				Error:      fmt.Errorf("failed to merge websocket input: %w", errSet),
			}
		}
	}
	normalizeResponseTranscriptReplacementDoc(doc, lastRequest)
	return doc.Bytes(), nil
}

func responsesWebsocketUnsupportedCompactionReplayError() *interfaces.ErrorMessage {
	return &interfaces.ErrorMessage{
		StatusCode: http.StatusBadRequest,
		Error:      fmt.Errorf("selected upstream does not support compacted transcript replay"),
	}
}

func responsesWebsocketSnapshotWithoutCompactionTriggers(payload []byte) []byte {
	input := ojson.GetBytesNoCopy(payload, "input")
	if !input.IsArray() {
		return bytes.Clone(payload)
	}
	items := input.Array()
	filtered := make([]string, 0, len(items))
	removed := false
	for _, item := range items {
		if strings.TrimSpace(item.Get("type").String()) == "compaction_trigger" {
			removed = true
			continue
		}
		filtered = append(filtered, item.Raw)
	}
	if !removed {
		return bytes.Clone(payload)
	}
	doc := ojson.NewDoc(payload)
	if errSet := doc.SetRawBytes("input", []byte("["+strings.Join(filtered, ",")+"]")); errSet != nil {
		return bytes.Clone(payload)
	}
	return doc.Bytes()
}

func shouldReplaceWebsocketTranscript(rawJSON []byte, nextInput ojson.Result, lastRequest, lastResponseOutput []byte) bool {
	var fieldsBuf [2]ojson.Result
	fields := ojson.GetManyBytesNoCopy(fieldsBuf[:0], rawJSON, "type", "previous_response_id")
	requestType := strings.TrimSpace(fields[0].String())
	if requestType != wsRequestTypeCreate && requestType != wsRequestTypeAppend {
		return false
	}
	previousResponseID := fields[1]
	if strings.TrimSpace(previousResponseID.String()) != "" {
		return false
	}
	if requestType == wsRequestTypeCreate {
		if hasCodexWebsocketCreateFields(rawJSON) {
			return true
		}
		if !previousResponseID.Exists() && inputHasCodexLocalCompactionSummary(nextInput) {
			return true
		}
	}
	if !nextInput.IsArray() {
		return false
	}
	for _, raw := range nextInput.Array() {
		item := responsesWebsocketInputItemFromResult(raw)
		if item.isToolCall() || (item.itemType == "message" && strings.TrimSpace(raw.Get("role").String()) == "assistant") {
			return true
		}
	}
	return inputStartsWithPreviousRequestInput(nextInput, lastRequest) ||
		responsesWebsocketHasUnansweredCalls(nextInput, lastRequest, lastResponseOutput)
}

// A parentless native Codex create carries the complete input. Responses Lite
// can carry tools inside input, so only check fields shared by both formats.
func hasCodexWebsocketCreateFields(rawJSON []byte) bool {
	metadata := ojson.GetBytesNoCopy(rawJSON, "client_metadata")
	return strings.TrimSpace(metadata.Get("x-codex-installation-id").String()) != "" &&
		strings.TrimSpace(metadata.Get("x-codex-window-id").String()) != "" &&
		strings.TrimSpace(ojson.GetBytesNoCopy(rawJSON, "model").String()) != "" &&
		ojson.GetBytesNoCopy(rawJSON, "tool_choice").Exists() &&
		ojson.GetBytesNoCopy(rawJSON, "parallel_tool_calls").Exists() &&
		ojson.GetBytesNoCopy(rawJSON, "store").Exists() &&
		ojson.GetBytesNoCopy(rawJSON, "stream").Exists() &&
		ojson.GetBytesNoCopy(rawJSON, "include").Exists()
}

func inputStartsWithPreviousRequestInput(nextInput ojson.Result, lastRequest []byte) bool {
	if !nextInput.Exists() || !nextInput.IsArray() {
		return false
	}
	previousInput := ojson.GetBytes(lastRequest, "input")
	if !previousInput.Exists() || !previousInput.IsArray() {
		return false
	}
	previousItems := previousInput.Array()
	nextItems := nextInput.Array()
	if len(previousItems) == 0 || len(nextItems) < len(previousItems) {
		return false
	}
	for i := range previousItems {
		if !jsonRawValuesEqual(previousItems[i].Raw, nextItems[i].Raw) {
			return false
		}
	}
	return true
}

func jsonRawValuesEqual(a, b string) bool {
	a = strings.TrimSpace(a)
	b = strings.TrimSpace(b)
	if a == b {
		return true
	}
	normalizedA, okA := normalizeJSONValueRaw(a)
	normalizedB, okB := normalizeJSONValueRaw(b)
	if okA && okB {
		return bytes.Equal(normalizedA, normalizedB)
	}
	return false
}

func inputHasCodexLocalCompactionSummary(input ojson.Result) bool {
	if !input.IsArray() {
		return false
	}

	hasSummary := false
	for index, item := range input.Array() {
		itemType := strings.TrimSpace(item.Get("type").String())
		if itemType == "additional_tools" {
			tools := item.Get("tools")
			if index != 0 || strings.TrimSpace(item.Get("role").String()) != "developer" || !tools.IsArray() {
				return false
			}
			for _, tool := range tools.Array() {
				if !tool.IsObject() || strings.TrimSpace(tool.Get("type").String()) == "" {
					return false
				}
			}
			continue
		}
		if itemType != "" && itemType != "message" {
			return false
		}

		role := strings.TrimSpace(item.Get("role").String())
		if role != "user" && role != "developer" {
			return false
		}
		if role == "user" && strings.HasPrefix(codexLocalCompactionMessageText(item), codexLocalCompactionSummaryPrefix+"\n") {
			hasSummary = true
		}
	}
	return hasSummary
}

func codexLocalCompactionMessageText(message ojson.Result) string {
	content := message.Get("content")
	if content.Type == ojson.String {
		return content.String()
	}
	if !content.IsArray() {
		return ""
	}

	var text strings.Builder
	for _, part := range content.Array() {
		if strings.TrimSpace(part.Get("type").String()) == "input_text" {
			text.WriteString(part.Get("text").String())
		}
	}
	return text.String()
}

func normalizeJSONValueRaw(raw string) ([]byte, bool) {
	var value any
	if err := json.Unmarshal([]byte(raw), &value); err != nil {
		return nil, false
	}
	normalized, err := json.Marshal(value)
	if err != nil {
		return nil, false
	}
	return normalized, true
}

func normalizeResponseTranscriptReplacementDoc(doc *ojson.Doc, lastRequest []byte) {
	_ = doc.Delete("type")
	_ = doc.Delete("previous_response_id")
	if strings.TrimSpace(doc.Get("model").String()) == "" {
		modelName := strings.TrimSpace(ojson.GetBytesNoCopy(lastRequest, "model").String())
		if modelName != "" {
			_ = doc.Set("model", modelName)
		}
	}
	if !doc.Get("instructions").Exists() {
		instructions := ojson.GetBytesNoCopy(lastRequest, "instructions")
		if instructions.Exists() {
			_ = doc.SetRawBytes("instructions", []byte(instructions.Raw))
		}
	}
	_ = doc.Set("stream", true)
}

// Raw values borrow their request buffer until serialization or cache insertion.
type responsesWebsocketInputItem struct {
	raw      string
	itemType string
	id       string
	tool     websocketToolKey
}

// responsesWebsocketReplayPassthroughPath is the passthrough object that can
// carry output-only upstream fields on response items.
const responsesWebsocketReplayPassthroughPath = "internal_chat_message_metadata_passthrough"

// responsesWebsocketReplaySanitizedItem removes every output-only
// content_token_count member from a valid response item that CPA replays as
// input, along with every passthrough object left empty. Parent and child
// members are matched by their decoded key names, including duplicates and
// escaped spellings. Retained members are rebuilt from raw field slices
// without reserializing values; invalid items return unchanged.
func responsesWebsocketReplaySanitizedItem(raw string) string {
	if !responsesWebsocketReplayMayContainPassthroughKey(raw) || !ojson.Valid(raw) {
		return raw
	}
	item := ojson.Parse(raw)
	if !item.IsObject() || item.Raw != raw {
		return raw
	}
	cleaned, changed := responsesWebsocketSanitizeReplayResult(item)
	if !changed {
		return raw
	}
	return string(cleaned)
}

// responsesWebsocketReplayMayContainPassthroughKey is a conservative,
// copy-free screen. A decoded passthrough key contains an underscore and the
// fragments on either side of one underscore; Unicode escapes therefore
// require the universal \\u prefix, while literal spellings contain either
// "internal" or "chat_message_metadata_passthrough".
func responsesWebsocketReplayMayContainPassthroughKey(raw string) bool {
	return strings.Contains(raw, "internal") ||
		strings.Contains(raw, "chat_message_metadata_passthrough") ||
		strings.Contains(raw, `\u`)
}

func responsesWebsocketSanitizeReplayResult(item ojson.Result) ([]byte, bool) {
	memberCount := len(item.Map())
	if memberCount == 0 {
		return nil, false
	}
	members := make([]struct{ key, value string }, 0, memberCount)
	changed := false
	invalid := false
	item.ForEach(func(key, value ojson.Result) bool {
		if key.Raw == "" || value.Raw == "" {
			invalid = true
			return false
		}
		valueRaw := value.Raw
		if key.String() == responsesWebsocketReplayPassthroughPath && value.IsObject() {
			cleaned, valueChanged, keep := responsesWebsocketSanitizePassthroughObject(value)
			if valueChanged {
				changed = true
				if !keep {
					return true
				}
				valueRaw = cleaned
			}
		}
		members = append(members, struct{ key, value string }{key: key.Raw, value: valueRaw})
		return true
	})
	if invalid || !changed {
		return nil, false
	}

	out := make([]byte, 0, len(item.Raw))
	out = append(out, '{')
	for index, member := range members {
		if index > 0 {
			out = append(out, ',')
		}
		out = append(out, member.key...)
		out = append(out, ':')
		out = append(out, member.value...)
	}
	out = append(out, '}')
	return out, true
}

// responsesWebsocketSanitizePassthroughObject drops every decoded
// content_token_count member from a passthrough object. Members are collected
// as raw slices and materialized only after a removal is confirmed.
func responsesWebsocketSanitizePassthroughObject(passthrough ojson.Result) (string, bool, bool) {
	members := make([]struct{ key, value string }, 0, len(passthrough.Map()))
	removed := false
	invalid := false
	passthrough.ForEach(func(key, value ojson.Result) bool {
		if key.String() == "content_token_count" {
			removed = true
			return true
		}
		if key.Raw == "" || value.Raw == "" {
			invalid = true
			return false
		}
		members = append(members, struct{ key, value string }{key: key.Raw, value: value.Raw})
		return true
	})
	if invalid || !removed {
		return "", false, len(passthrough.Map()) > 0
	}
	if len(members) == 0 {
		return "{}", true, false
	}

	out := make([]byte, 0, len(passthrough.Raw))
	out = append(out, '{')
	for index, member := range members {
		if index > 0 {
			out = append(out, ',')
		}
		out = append(out, member.key...)
		out = append(out, ':')
		out = append(out, member.value...)
	}
	out = append(out, '}')
	return string(out), true, true
}

func responsesWebsocketFollowupInput(rawJSON []byte) (ojson.Result, *interfaces.ErrorMessage) {
	input := ojson.GetBytesNoCopy(rawJSON, "input")
	if input.IsArray() && ojson.Valid(input.Raw) {
		return input, nil
	}
	return ojson.Result{}, &interfaces.ErrorMessage{
		StatusCode: http.StatusBadRequest,
		Error:      fmt.Errorf("websocket request requires array field: input"),
	}
}

func mergeResponsesWebsocketInput(lastRequest, lastResponseOutput []byte, nextInput []ojson.Result) ([]byte, error) {
	previousInput, errPrevious := responsesWebsocketRequestInput(lastRequest)
	if errPrevious != nil {
		return nil, fmt.Errorf("invalid previous request input: %w", errPrevious)
	}
	items := appendResponsesWebsocketInputItems(nil, previousInput.Array())

	trimmedResponse := bytes.TrimSpace(lastResponseOutput)
	if len(trimmedResponse) > 0 && trimmedResponse[0] == '[' && json.Valid(trimmedResponse) {
		itemCountBeforeResponse := len(items)
		items = appendResponsesWebsocketInputItems(items, util.ParseGJSONBytesNoCopy(trimmedResponse).Array())
		// Replayed response items become upstream input. Drop output-only
		// fields the client never sends so another credential cannot reject
		// them; previous-request and appended client items stay untouched.
		for index := itemCountBeforeResponse; index < len(items); index++ {
			items[index].raw = responsesWebsocketReplaySanitizedItem(items[index].raw)
		}
	}

	items = appendResponsesWebsocketInputItems(items, nextInput)
	items = dedupeResponsesWebsocketMergeToolCalls(items)
	items, errDedupe := dedupeResponsesWebsocketInputItems(items)
	if errDedupe != nil {
		return nil, errDedupe
	}
	return marshalResponsesWebsocketInputItems(items), nil
}

func responsesWebsocketRequestInput(lastRequest []byte) (ojson.Result, error) {
	if !json.Valid(lastRequest) {
		return ojson.Result{}, responsesWebsocketPreviousInputDecodeError(lastRequest)
	}

	root := util.ParseGJSONBytesNoCopy(lastRequest)
	if root.Type == ojson.Null {
		return ojson.Parse("[]"), nil
	}
	if !root.IsObject() {
		return ojson.Result{}, responsesWebsocketPreviousInputDecodeError(lastRequest)
	}

	var input ojson.Result
	inputFound := false
	invalidInput := false
	root.ForEach(func(key, value ojson.Result) bool {
		if !strings.EqualFold(key.String(), "input") {
			return true
		}
		// encoding/json processes matching duplicate fields in source order,
		// retains the last value, and still reports a type error from any
		// incompatible duplicate. Preserve those semantics without copying the
		// selected array out of the caller-owned request buffer.
		inputFound = true
		input = value
		if value.Type != ojson.Null && !value.IsArray() {
			invalidInput = true
		}
		return true
	})
	if invalidInput {
		return ojson.Result{}, responsesWebsocketPreviousInputDecodeError(lastRequest)
	}
	if !inputFound || input.Type == ojson.Null {
		return ojson.Parse("[]"), nil
	}
	return input, nil
}

func responsesWebsocketPreviousInputDecodeError(lastRequest []byte) error {
	var previousRequest struct {
		Input []json.RawMessage `json:"input"`
	}
	return json.Unmarshal(lastRequest, &previousRequest)
}

func appendResponsesWebsocketInputItems(items []responsesWebsocketInputItem, rawItems []ojson.Result) []responsesWebsocketInputItem {
	items = slices.Grow(items, len(rawItems))
	for _, raw := range rawItems {
		items = append(items, responsesWebsocketInputItemFromResult(raw))
	}
	return items
}

func responsesWebsocketInputItemFromResult(raw ojson.Result) responsesWebsocketInputItem {
	item := responsesWebsocketInputItem{raw: raw.Raw}
	if raw.IsObject() {
		var callID string
		raw.ForEach(func(key, value ojson.Result) bool {
			name := key.String()
			switch {
			case strings.EqualFold(name, "type"):
				item.itemType = strings.TrimSpace(value.String())
			case strings.EqualFold(name, "id"):
				item.id = strings.TrimSpace(value.String())
			case strings.EqualFold(name, "call_id"):
				callID = strings.TrimSpace(value.Str)
			}
			return true
		})
		switch item.itemType {
		case "function_call", "function_call_output":
			item.tool = websocketToolKey{"function_call_output", callID}
		case "custom_tool_call", "custom_tool_call_output":
			item.tool = websocketToolKey{"custom_tool_call_output", callID}
		case "local_shell_call":
			if callID != "" {
				item.tool = websocketToolKey{"function_call_output", callID}
			}
		case "tool_search_call", "tool_search_output":
			// Server searches can return standalone results.
			if callID != "" && raw.Get("execution").Str == "client" {
				item.tool = websocketToolKey{"tool_search_output", callID}
			}
		}
	}
	return item
}

func (item responsesWebsocketInputItem) isToolCall() bool {
	return item.tool.outputType != "" && item.itemType != item.tool.outputType
}

func dedupeResponsesWebsocketMergeToolCalls(items []responsesWebsocketInputItem) []responsesWebsocketInputItem {
	seen := make(map[websocketToolKey]bool)
	filtered := items[:0]
	for _, item := range items {
		if item.isToolCall() && item.tool.callID != "" {
			if seen[item.tool] {
				continue
			}
			seen[item.tool] = true
		}
		filtered = append(filtered, item)
	}
	clear(items[len(filtered):])
	return filtered
}

func responsesWebsocketToolIDs(items []responsesWebsocketInputItem) (calls, outputs map[websocketToolKey]bool) {
	calls = make(map[websocketToolKey]bool)
	outputs = make(map[websocketToolKey]bool)
	for _, item := range items {
		if item.tool.callID == "" {
			continue
		}
		if item.itemType == item.tool.outputType {
			outputs[item.tool] = true
		} else {
			calls[item.tool] = true
		}
	}
	return calls, outputs
}

func dedupeResponsesWebsocketInputItems(items []responsesWebsocketInputItem) ([]responsesWebsocketInputItem, error) {
	calls, outputs := responsesWebsocketToolIDs(items)
	paired := func(key websocketToolKey) bool { return calls[key] && outputs[key] }
	// Prefer the last paired item, then the last occurrence.
	keep := make(map[string]int, len(items))
	for index, item := range items {
		if item.id == "" {
			continue
		}
		if previous, exists := keep[item.id]; exists && paired(items[previous].tool) && !paired(item.tool) {
			continue
		}
		keep[item.id] = index
	}

	filtered := make([]responsesWebsocketInputItem, 0, len(items))
	for index, item := range items {
		if chosen, exists := keep[item.id]; exists && chosen != index {
			other := items[chosen]
			sameTool := item.tool == other.tool && item.itemType == other.itemType
			if sameTool || !paired(item.tool) {
				continue
			}
			// A distinct paired item keeps its call_id and drops the colliding optional id.
			doc := ojson.NewDocString(item.raw)
			if errDeleteID := doc.Delete("id"); errDeleteID != nil {
				return nil, errDeleteID
			}
			item.raw = doc.String()
			item.id = ""
		}
		filtered = append(filtered, item)
	}
	return filtered, nil
}

func marshalResponsesWebsocketInputItems(items []responsesWebsocketInputItem) []byte {
	outputLength := 2
	if len(items) > 1 {
		outputLength += len(items) - 1
	}
	for _, item := range items {
		outputLength += len(item.raw)
	}

	// This allocation establishes ownership of the merged transcript and is the
	// only large allocation the merge path retains after it returns.
	out := make([]byte, 0, outputLength)
	out = append(out, '[')
	for index, item := range items {
		if index > 0 {
			out = append(out, ',')
		}
		out = append(out, item.raw...)
	}
	out = append(out, ']')
	return out
}

func replaceResponsesWebsocketInput(payload []byte, items []responsesWebsocketInputItem) []byte {
	// Emit one canonical input field so readers agree on the repaired transcript.
	doc := ojson.NewDoc(payload)
	util.ParseGJSONBytesNoCopy(payload).ForEach(func(key, _ ojson.Result) bool {
		if name := key.String(); strings.EqualFold(name, "input") {
			_ = doc.Delete(name)
		}
		return true
	})
	if errSet := doc.SetRawBytes("input", marshalResponsesWebsocketInputItems(items)); errSet != nil {
		return payload
	}
	return doc.Bytes()
}

func normalizeResponsesWebsocketPassthroughRequest(rawJSON []byte, modelName string) ([]byte, *interfaces.ErrorMessage) {
	if !json.Valid(rawJSON) {
		return nil, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("invalid websocket request JSON"),
		}
	}

	var fieldsBuf [2]ojson.Result
	fields := ojson.GetManyBytesNoCopy(fieldsBuf[:0], rawJSON, "type", "model")
	requestType := strings.TrimSpace(fields[0].String())
	switch requestType {
	case wsRequestTypeCreate, wsRequestTypeAppend:
	default:
		return nil, &interfaces.ErrorMessage{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("unsupported websocket request type: %s", requestType),
		}
	}

	doc := ojson.NewDoc(rawJSON)
	if strings.TrimSpace(fields[1].String()) == "" {
		modelName = strings.TrimSpace(modelName)
		if modelName == "" {
			return nil, &interfaces.ErrorMessage{
				StatusCode: http.StatusBadRequest,
				Error:      fmt.Errorf("missing model in response.create request"),
			}
		}
		_ = doc.Set("model", modelName)
	}
	_ = doc.Set("stream", true)
	return doc.Bytes(), nil
}

func responsesWebsocketHasUnansweredCalls(input ojson.Result, lastRequest, lastResponseOutput []byte) bool {
	pending := make(map[websocketToolKey]bool)
	for _, raw := range util.ParseGJSONBytesNoCopy(lastResponseOutput).Array() {
		item := responsesWebsocketInputItemFromResult(raw)
		if item.isToolCall() && item.tool.callID != "" {
			pending[item.tool] = true
		}
	}
	if len(pending) == 0 {
		return false
	}
	matchOutputs := func(items ojson.Result) {
		items.ForEach(func(_, raw ojson.Result) bool {
			item := responsesWebsocketInputItemFromResult(raw)
			if item.itemType == item.tool.outputType {
				delete(pending, item.tool)
			}
			return len(pending) > 0
		})
	}
	matchOutputs(input)
	if len(pending) > 0 {
		matchOutputs(ojson.GetBytesNoCopy(lastRequest, "input"))
	}
	return len(pending) > 0
}
