package executor

import (
	"bytes"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const codexIncompleteStreamMessage = "stream error: stream disconnected before completion: stream closed before response.completed"
const codexIncompleteImageStreamMessage = "stream error: image stream disconnected before completion"

type codexIncompleteStreamError struct {
	statusErr
}

func newCodexIncompleteStreamError() codexIncompleteStreamError {
	return codexIncompleteStreamError{statusErr: statusErr{
		code: http.StatusRequestTimeout,
		msg:  codexIncompleteStreamMessage,
	}}
}

func newCodexIncompleteImageStreamError() codexIncompleteStreamError {
	return codexIncompleteStreamError{statusErr: statusErr{
		code: http.StatusRequestTimeout,
		msg:  codexIncompleteImageStreamMessage,
	}}
}

func (codexIncompleteStreamError) IsRequestScoped() bool {
	return true
}

type codexEmptyIncompleteStreamError struct {
	statusErr
}

func newCodexEmptyIncompleteStreamError() codexEmptyIncompleteStreamError {
	return codexEmptyIncompleteStreamError{statusErr: statusErr{
		code: http.StatusBadGateway,
		msg:  helps.CodexEmptyIncompleteStreamMessage,
	}}
}

func (codexEmptyIncompleteStreamError) IsRequestScoped() bool {
	return true
}

// Streamed Codex responses may emit response.output_item.done events while leaving
// response.completed.response.output empty. Keep the stream path aligned with the
// already-patched non-stream path by reconstructing response.output from those items.
func collectCodexOutputItemDone(eventData []byte, outputItemsByIndex map[int64][]byte, outputItemsFallback *[][]byte) {
	itemResult := ojson.GetBytesNoCopy(eventData, "item")
	if !itemResult.Exists() || itemResult.Type != ojson.JSON {
		return
	}
	outputIndexResult := ojson.GetBytesNoCopy(eventData, "output_index")
	if outputIndexResult.Exists() {
		outputItemsByIndex[outputIndexResult.Int()] = []byte(itemResult.Raw)
		return
	}
	*outputItemsFallback = append(*outputItemsFallback, []byte(itemResult.Raw))
}

func hydrateCodexCompletedOutputItemIDs(eventData []byte, outputItems []ojson.Result, outputItemsByIndex map[int64][]byte) []byte {
	var doc *ojson.Doc
	changed := false
	for outputIndex, outputItem := range outputItems {
		itemID := outputItem.Get("id")
		if itemID.Exists() && itemID.Type != ojson.Null && (itemID.Type != ojson.String || strings.TrimSpace(itemID.String()) != "") {
			continue
		}

		completedItem, ok := outputItemsByIndex[int64(outputIndex)]
		if !ok {
			continue
		}
		completedID := ojson.GetBytesNoCopy(completedItem, "id")
		if completedID.Type != ojson.String || strings.TrimSpace(completedID.String()) == "" {
			continue
		}

		if doc == nil {
			doc = ojson.NewDoc(eventData)
		}
		if errSet := doc.SetRawBytes("response.output."+strconv.Itoa(outputIndex)+".id", []byte(completedID.Raw)); errSet == nil {
			changed = true
		}
	}
	if !changed || doc == nil {
		return eventData
	}
	return doc.Bytes()
}

func patchCodexCompletedOutput(eventData []byte, outputItemsByIndex map[int64][]byte, outputItemsFallback [][]byte) []byte {
	outputResult := ojson.GetBytesNoCopy(eventData, "response.output")
	if outputResult.Exists() && outputResult.IsArray() && len(outputResult.Array()) > 0 {
		return hydrateCodexCompletedOutputItemIDs(eventData, outputResult.Array(), outputItemsByIndex)
	}

	shouldPatchOutput := (!outputResult.Exists() || !outputResult.IsArray() || len(outputResult.Array()) == 0) && (len(outputItemsByIndex) > 0 || len(outputItemsFallback) > 0)
	if !shouldPatchOutput {
		return eventData
	}

	indexes := make([]int64, 0, len(outputItemsByIndex))
	for idx := range outputItemsByIndex {
		indexes = append(indexes, idx)
	}
	sort.Slice(indexes, func(i, j int) bool {
		return indexes[i] < indexes[j]
	})

	items := make([][]byte, 0, len(outputItemsByIndex)+len(outputItemsFallback))
	for _, idx := range indexes {
		items = append(items, outputItemsByIndex[idx])
	}
	items = append(items, outputItemsFallback...)

	outputArray := []byte("[]")
	if len(items) > 0 {
		var buf bytes.Buffer
		totalLen := 2
		for _, item := range items {
			totalLen += len(item)
		}
		if len(items) > 1 {
			totalLen += len(items) - 1
		}
		buf.Grow(totalLen)
		buf.WriteByte('[')
		for i, item := range items {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.Write(item)
		}
		buf.WriteByte(']')
		outputArray = buf.Bytes()
	}

	doc := ojson.NewDoc(eventData)
	_ = doc.SetRawBytes("response.output", outputArray)
	return doc.Bytes()
}

func codexTerminalFailureErr(eventData []byte) (statusErr, []byte, bool) {
	return codexTerminalFailureErrWithCooling(eventData, false)
}

func codexTerminalFailureErrWithCooling(eventData []byte, modelLevelCooling bool) (statusErr, []byte, bool) {
	body, ok := codexTerminalFailureBody(eventData)
	if !ok {
		return statusErr{}, nil, false
	}
	headers := clienterror.CodexWebsocketErrorHeaders(eventData)
	status := clienterror.CodexFailureStatus(body)
	if status == 0 {
		status = http.StatusBadGateway
		if _, kind, _ := codexStatusErrorClassification(http.StatusBadRequest, body); kind == "invalid_request_error" {
			status = http.StatusBadRequest
		}
	}
	return newCodexStatusErrWithHeadersAndCooling(status, headers, body, modelLevelCooling), body, true
}

func codexTerminalFailureBody(eventData []byte) ([]byte, bool) {
	switch helps.CodexResponseEventType(eventData) {
	case "error", "response.failed":
	default:
		return nil, false
	}
	status := clienterror.CodexErrorStatus(eventData)
	doc, _ := clienterror.CodexErrorBody(eventData, status)
	if doc == nil {
		doc = ojson.NewDocString(`{"error":{"message":"upstream stream failed without error details"}}`)
	}
	if strings.EqualFold(strings.TrimSpace(doc.Get("error.type").String()), "image_generation_user_error") {
		msg := strings.TrimSpace(doc.Get("error.message").String())
		param := strings.ToLower(strings.TrimSpace(doc.Get("error.param").String()))
		if (param == "complexity" || strings.Contains(strings.ToLower(msg), "complexity")) && !strings.Contains(msg, "/v1/images/generations") {
			_ = doc.Set("error.message", msg+` (Set tool_choice to {"type":"image_generation"}, use a compatible Responses model such as gpt-5.4-mini, or call /v1/images/generations directly.)`)
		}
	}
	if status > 0 {
		_ = doc.Set("status", status)
	}
	if seq := ojson.GetBytesNoCopy(eventData, "sequence_number"); seq.Exists() {
		_ = doc.Set("sequence_number", seq.Int())
	}
	clienterror.RemoveCodexIdentityHeaders(doc)
	return doc.Bytes(), true
}

func newCodexStatusErr(statusCode int, body []byte) statusErr {
	return newCodexStatusErrWithHeadersAndCooling(statusCode, nil, body, false)
}

// Billing and sharing quotas always apply to the whole account. Plan limits
// follow the configured cooling scope, while capacity stays model-specific.
func codexQuotaErrorScope(body []byte, modelLevelCooling bool) (clienterror.CodexLimit, bool) {
	limit := clienterror.ClassifyCodexLimit(body)
	credentialScoped := limit == clienterror.CodexAccountQuota || (limit == clienterror.CodexUsageLimit && !modelLevelCooling)
	return limit, credentialScoped
}

func newCodexStatusErrWithHeadersAndCooling(statusCode int, headers http.Header, body []byte, modelLevelCooling bool) statusErr {
	// A workspace decision takes precedence over legacy message matching.
	if statusCode == http.StatusForbidden {
		code, fromHeader := clienterror.CodexAccessRejection(body, headers)
		if fromHeader {
			doc := ojson.NewDocString(`{}`)
			_ = doc.Set("error.code", code)
			body = doc.Bytes()
		}
		if code != "" {
			return statusErr{code: statusCode, msg: string(body)}
		}
	}
	errCode := statusCode
	limit, credentialScoped := codexQuotaErrorScope(body, modelLevelCooling)
	if limit != clienterror.CodexNoLimit {
		errCode = http.StatusTooManyRequests
	}
	body = classifyCodexStatusError(errCode, body)
	err := statusErr{code: errCode, msg: string(body), credentialScoped: credentialScoped, transientRateLimit: limit == clienterror.CodexTransientCapacity}
	// A usage_limit_reached body reset describes quota recovery and wins over
	// the generic Retry-After header. Other 429s and recoverable transient
	// upstream errors honour the upstream header so capacity rejections cool
	// until their real deadline.
	if retryAfter := parseCodexRetryAfter(errCode, body, time.Now()); retryAfter != nil {
		err.retryAfter = retryAfter
	} else if shouldParseCodexRetryAfterHeader(errCode) {
		if retryAfter := parseRetryAfterHeader(headers, time.Now()); retryAfter != nil {
			err.retryAfter = retryAfter
		}
	}
	return err
}

func classifyCodexStatusError(statusCode int, body []byte) []byte {
	code, errType, ok := codexStatusErrorClassification(statusCode, body)
	if !ok {
		return body
	}
	message := ojson.GetBytesNoCopy(body, "error.message").String()
	if message == "" {
		message = ojson.GetBytesNoCopy(body, "message").String()
	}
	if message == "" {
		message = strings.TrimSpace(string(body))
	}
	if message == "" {
		message = http.StatusText(statusCode)
	}
	doc := ojson.NewDoc([]byte(`{"error":{}}`))
	_ = doc.Set("error.message", message)
	_ = doc.Set("error.type", errType)
	_ = doc.Set("error.code", code)
	return doc.Bytes()
}

func codexStatusErrorClassification(statusCode int, body []byte) (code string, errType string, ok bool) {
	upstreamCode, upstreamType := clienterror.CodexErrorCodeAndType(body)
	// Only legacy errors need message matching. A specific provider code owns
	// the client's recovery decision, including compaction and signature reset.
	var message string
	if upstreamCode == "" || upstreamCode == "invalid_request_error" {
		message = ojson.GetBytesNoCopy(body, "error.message").Str
		if message == "" {
			message = ojson.GetBytesNoCopy(body, "message").Str
		}
		if message == "" && !ojson.ValidBytes(body) {
			message = string(body)
		}
		message = strings.ToLower(message)
	}
	contextLimit := (upstreamType == "" || upstreamType == "invalid_request_error") &&
		(strings.Contains(message, "context length") || strings.Contains(message, "context_length") ||
			strings.Contains(message, "context window") || strings.Contains(message, "maximum context") ||
			strings.Contains(message, "too many tokens"))
	switch {
	case statusCode == http.StatusRequestEntityTooLarge, upstreamCode == "context_length_exceeded", upstreamCode == "context_too_large", contextLimit:
		return "context_too_large", "invalid_request_error", true
	case upstreamCode == "invalid_encrypted_content", upstreamCode == "thinking_signature_invalid",
		strings.Contains(message, "invalid signature in thinking block"), strings.Contains(message, "invalid_encrypted_content"):
		return "thinking_signature_invalid", "invalid_request_error", true
	case clienterror.ClassifyCodexWebsocketError(string(body)) == clienterror.CodexPreviousResponseNotFound:
		return "previous_response_not_found", "invalid_request_error", true
	case statusCode == http.StatusUnauthorized, upstreamType == "authentication_error",
		upstreamCode == "invalid_api_key", upstreamCode == "refresh_token_reused",
		strings.Contains(message, "invalid or expired token"), strings.Contains(message, "refresh_token_reused"):
		return "auth_unavailable", "authentication_error", true
	default:
		return "", "", false
	}
}

func isCodexRetryAfterQuotaObject(quota ojson.Result) bool {
	code := strings.TrimSpace(quota.Get("code").String())
	return strings.EqualFold(code, "subscription_sharing_usage_limit_exceeded") ||
		strings.EqualFold(code, "usage_limit_reached") ||
		strings.EqualFold(strings.TrimSpace(quota.Get("type").String()), "usage_limit_reached")
}

func parseCodexRetryAfter(statusCode int, errorBody []byte, now time.Time) *time.Duration {
	if statusCode != http.StatusTooManyRequests || len(errorBody) == 0 {
		return nil
	}
	for _, quota := range []ojson.Result{
		ojson.GetBytesNoCopy(errorBody, "error"),
		util.ParseGJSONBytesNoCopy(errorBody),
		ojson.GetBytesNoCopy(errorBody, "body.error"),
		ojson.GetBytesNoCopy(errorBody, "response.error"),
	} {
		if !isCodexRetryAfterQuotaObject(quota) {
			continue
		}
		if resetsAt := quota.Get("resets_at").Int(); resetsAt > 0 {
			resetAtTime := time.Unix(resetsAt, 0)
			if resetAtTime.After(now) {
				retryAfter := resetAtTime.Sub(now)
				return &retryAfter
			}
		}
		if resetsInSeconds := quota.Get("resets_in_seconds").Int(); resetsInSeconds > 0 {
			retryAfter := time.Duration(resetsInSeconds) * time.Second
			return &retryAfter
		}
	}
	return nil
}

// codexBootstrapNowMu protects codexBootstrapNow across concurrent tests and goroutines.
var (
	codexBootstrapNowMu sync.RWMutex
	codexBootstrapNow   = time.Now
)

func nowCodexBootstrap() time.Time {
	codexBootstrapNowMu.RLock()
	fn := codexBootstrapNow
	codexBootstrapNowMu.RUnlock()
	return fn()
}

// codexBootstrapMaxBufferedFrames bounds how many upstream frames may be held back while probing
// for a rejection embedded in an HTTP 200 stream. It counts frames read from the upstream, not
// chunks handed downstream: a frame the downstream translator does not recognise renders as zero
// chunks, so a chunk count is a bound only for the formats that happen to render every frame.
//
// The two transports spend the budget differently: the SSE executor charges one unit per line it
// holds, the websocket executor one per message it reads whether or not it holds it. So the same
// number protects 15 heartbeats under the three-line event:/data:/blank shape a keepalive arrives
// in - 45 lines, with the rejection frame's own event: line spending a 46th - and more under terser
// framings; config.example.yaml lists the measured count for each. It is sized for that worst case
// rather than for a fixed event count, because deriving the unit from the framing is what lets an
// upstream evade the bound.
const codexBootstrapMaxBufferedFrames = 48

// codexBootstrapMaxBufferedBytes caps what a single bootstrap retains, counted over the upstream
// frames and the chunks they translate into. A frame budget alone would not bound that: on SSE
// scanner.Buffer allows 50MB per line, and the websocket dialer sets no read limit at all. The check
// runs before the frame is taken, so one oversized frame cannot be admitted on the strength of an
// empty buffer - but it bounds what is retained, not the peak: the transport has already
// materialised the frame by the time it is consulted.
const codexBootstrapMaxBufferedBytes = 1 << 20

// isCodexBootstrapBufferableEvent reports whether a frame may be held back before the downstream
// response headers are committed, i.e. whether nothing observable has happened yet.
//
// The list is closed on purpose. "Nothing has happened yet" cannot be derived from the absence of a
// TTFT token: TTFT deliberately ignores server-side tool traffic such as
// response.shell_call_output_content.delta and its .done counterpart, and holding one of those back
// would let a later rejection replay a tool call, and its side effects, on another credential. An
// unrecognised frame therefore releases the stream.
//
// Beyond the handshake preamble the list covers what upstream interleaves before the first token:
// keepalive heartbeats, and the *.added frames that announce an item or part with no content yet.
func isCodexBootstrapBufferableEvent(eventType string, payload []byte) bool {
	// An empty data: frame is the SSE heartbeat idiom and carries nothing at all, which is how the
	// websocket loop already treats an empty message. Without this it would fall through to the
	// default and release the stream, turning the feature off for any upstream that sends one.
	if len(bytes.TrimSpace(payload)) == 0 {
		return true
	}
	switch eventType {
	// response.metadata carries prompt-moderation flags, not generated output. Upstream now sends it
	// between response.in_progress and a server_is_overloaded rejection, so releasing on it leaked
	// the rejection to the client instead of failing over (issue #6856).
	case "response.created", "response.in_progress", "codex.rate_limits", "codex.response.metadata", "response.metadata", "keepalive":
		return true
	case "response.output_item.added":
		return isCodexBufferableOutputItem(payload)
	case "response.content_part.added":
		return isCodexEmptyPart(payload)
	case "response.reasoning_summary_part.added":
		return isCodexEmptyPart(payload)
	default:
		return false
	}
}

// isCodexBufferableOutputItem reports whether an announced output item is one the model produces by
// itself and has not started producing, so nothing is running upstream yet. The emptiness checks
// cover message and reasoning text, tool arguments, and encrypted reasoning. Every other item type
// is released, which covers the server-side operations that may already have been dispatched - a
// web_search_call is announced with status "in_progress" and its searching event follows
// immediately, and failing the attempt over after one would run it again on another credential - and
// errs the same way for anything else this list has not been taught about.
func isCodexBufferableOutputItem(payload []byte) bool {
	item := ojson.GetBytesNoCopy(payload, "item")
	switch item.Get("type").String() {
	case "message":
		return isCodexEmptyContentList(item.Get("content"))
	case "reasoning":
		if item.Get("encrypted_content").String() != "" {
			return false
		}
		return isCodexEmptyContentList(item.Get("summary")) && isCodexEmptyContentList(item.Get("content"))
	case "function_call":
		return item.Get("arguments").String() == ""
	case "custom_tool_call":
		return item.Get("input").String() == ""
	default:
		return false
	}
}

// isCodexEmptyContentList reports whether every entry of an item's content or summary array is a
// textual shape this list knows about and is still empty. An entry whose type is not on the list may
// carry content in a field this check cannot see - an output_audio entry keeps it in "audio" - so it
// is treated as already produced.
func isCodexEmptyContentList(list ojson.Result) bool {
	for _, entry := range list.Array() {
		switch entry.Get("type").String() {
		case "output_text", "summary_text", "text", "reasoning_text":
			if entry.Get("text").String() != "" {
				return false
			}
		case "refusal":
			if entry.Get("refusal").String() != "" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// isCodexEmptyPart reports whether an announced part is a textual one that is still empty. The part
// type is matched against a closed list for the same reason the event type is: a part shape this
// list has not been taught about may carry content in a field the emptiness check cannot see, so it
// releases the stream instead.
func isCodexEmptyPart(payload []byte) bool {
	part := ojson.GetBytesNoCopy(payload, "part")
	switch part.Get("type").String() {
	case "output_text", "summary_text", "text", "reasoning_text":
		return part.Get("text").String() == ""
	case "refusal":
		return part.Get("refusal").String() == ""
	default:
		return false
	}
}

// observeCodexTokenEvent inspects a stream payload, marks TTFT on the first substantive
// token event, and records the model the upstream reports serving.
func observeCodexTokenEvent(reporter *helps.UsageReporter, payload []byte) {
	helps.ObserveResponsesTokenEvent(reporter, payload)
	reporter.ObserveResponseModel(payload)
}

// A buffered overload gets 503 in place of the generic stream failure.
// Preserve explicit WebSocket errors, rate limits and their retry hints.
func codexBootstrapFailoverError(err cliproxyexecutor.StatusError) cliproxyexecutor.StatusError {
	if streamErr, ok := err.(statusErr); ok && streamErr.code == http.StatusBadGateway {
		streamErr.code = http.StatusServiceUnavailable
		return streamErr
	}
	return err
}

// isCodexOverloadBootstrapFailure reports whether a terminal failure delivered inside an HTTP 200
// stream is a transient capacity rejection that a different credential may be able to serve.
// Only these failures justify replacing the whole attempt during bootstrap; every other terminal
// failure keeps the original in-stream delivery semantics so downstream behaviour is unchanged.
func isCodexOverloadBootstrapFailure(body []byte) bool {
	if clienterror.ClassifyCodexLimit(body) == clienterror.CodexTransientCapacity {
		return true
	}
	errorType := strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(body, "error.type").String()))
	errorCode := strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(body, "error.code").String()))
	errorMessage := strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(body, "error.message").String()))
	if errorMessage == "" {
		errorMessage = strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(body, "message").String()))
	}
	switch {
	case errorType == "service_unavailable_error",
		errorCode == "server_is_overloaded",
		errorCode == "slow_down":
		return true
	case errorType == "rate_limit_error", errorCode == "rate_limit_exceeded":
		return true
	case (errorType == "server_error" || errorCode == "server_error") && strings.Contains(errorMessage, "you can retry your request"):
		return true
	default:
		return false
	}
}
