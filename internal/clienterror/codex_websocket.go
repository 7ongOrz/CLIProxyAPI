package clienterror

import (
	"net/http"
	"strings"

	"github.com/MoeForge/moego/base64"
	"github.com/MoeForge/moego/ojson"
)

// CodexWebsocketErrorCode identifies errors that allow rebuilding upstream state.
type CodexWebsocketErrorCode string

const (
	CodexPreviousResponseNotFound        CodexWebsocketErrorCode = "previous_response_not_found"
	CodexWebsocketConnectionLimitReached CodexWebsocketErrorCode = "websocket_connection_limit_reached"
)

// ClassifyCodexWebsocketError reads the upstream error envelope. An explicit code
// takes precedence over legacy types and messages. Other errors return an empty code.
func ClassifyCodexWebsocketError(raw string) CodexWebsocketErrorCode {
	if ojson.Valid(raw) {
		for _, path := range []string{"error.code", "body.error.code", "response.error.code", "code"} {
			code := CodexWebsocketErrorCode(strings.ToLower(strings.TrimSpace(ojson.Get(raw, path).String())))
			if code == "" {
				continue
			}
			switch code {
			case CodexPreviousResponseNotFound, CodexWebsocketConnectionLimitReached:
				return code
			default:
				return ""
			}
		}
		for _, path := range []string{"error.type", "body.error.type", "response.error.type", "error"} {
			if strings.EqualFold(strings.TrimSpace(ojson.Get(raw, path).String()), string(CodexWebsocketConnectionLimitReached)) {
				return CodexWebsocketConnectionLimitReached
			}
		}
		for _, path := range []string{"error.message", "body.error.message", "response.error.message", "message"} {
			if codexPreviousResponseMissingMessage(ojson.Get(raw, path).String()) {
				return CodexPreviousResponseNotFound
			}
		}
		return ""
	}
	if codexPreviousResponseMissingMessage(raw) {
		return CodexPreviousResponseNotFound
	}
	return ""
}

func codexPreviousResponseMissingMessage(message string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(message)), "no response found for previous_response_id")
}

// CodexLimit distinguishes account and plan quotas from transient model capacity.
type CodexLimit uint8

const (
	CodexNoLimit CodexLimit = iota
	CodexAccountQuota
	CodexUsageLimit
	CodexTransientCapacity
)

func codexErrorField(payload []byte, paths ...string) string {
	for _, path := range paths {
		value := ojson.GetBytesNoCopy(payload, path)
		if text := strings.TrimSpace(value.String()); text != "" && value.Type != ojson.JSON {
			return strings.ToLower(text)
		}
	}
	return ""
}

// CodexErrorCodeAndType reads nested and flat errors. Flat events use
// error_type for the failure kind because type identifies the event.
func CodexErrorCodeAndType(payload []byte) (code, kind string) {
	code = codexErrorField(payload, "error.code", "body.error.code", "response.error.code", "code")
	kind = codexErrorField(payload, "error.type", "body.error.type", "response.error.type", "error_type", "type")
	return code, kind
}

// CodexStrongSessionRequired asks the client to sign in again.
const CodexStrongSessionRequired = "daybreak_red_strong_session_required"

// CodexAccessRejection reads a final 403 in Codex's precedence order.
// For a header-only decision, expose just the code from the identity service.
func CodexAccessRejection(body []byte, headers http.Header) (code string, fromHeader bool) {
	code = codexErrorField(body, "detail.code", "error.code", "body.error.code", "response.error.code", "code")
	switch code {
	case "inference_hook_denied", "request_authorization_denied", "model_not_found":
		return code, false
	case "":
		if headers == nil {
			headers = CodexWebsocketErrorHeaders(body)
		}
		raw, err := base64.StdEncoding.DecodeString(headers.Get("X-Error-Json"))
		if err != nil || !ojson.ValidBytes(raw) {
			return "", false
		}
		code = codexErrorField(raw, "error.code")
		fromHeader = true
	}
	switch code {
	case "invalid_workspace_selected", "codex_workspace_access_denied", "access_program_not_enabled", CodexStrongSessionRequired:
		return code, fromHeader
	}
	return "", false
}

// ClassifyCodexLimit gives quota signals precedence over per-turn capacity.
// A legacy capacity message applies only in the absence of an explicit code.
func ClassifyCodexLimit(payload []byte) CodexLimit {
	code, kind := CodexErrorCodeAndType(payload)
	return classifyCodexLimit(payload, code, kind)
}

func classifyCodexLimit(payload []byte, code, kind string) CodexLimit {
	switch {
	case kind == "permission_error":
		// The API pairs a local 403 permission denial with the code insufficient_quota.
		return CodexNoLimit
	case kind == "insufficient_quota", code == "insufficient_quota", code == "credit_balance_exhausted",
		code == "organization_usage_limit_exceeded", code == "subscription_sharing_usage_limit_exceeded":
		return CodexAccountQuota
	case kind == "usage_limit_reached", code == "usage_limit_reached":
		return CodexUsageLimit
	case code == "turn_rate_limit_exceeded", code == "model_at_capacity", code == "model_is_at_capacity":
		return CodexTransientCapacity
	case code == "":
		message := codexErrorField(payload, "error.message", "body.error.message", "response.error.message", "message")
		if message == "" && !ojson.ValidBytes(payload) {
			message = strings.ToLower(string(payload))
		}
		if strings.Contains(message, "at capacity") && (kind == "rate_limit_error" || strings.Contains(message, "model")) {
			return CodexTransientCapacity
		}
	}
	return CodexNoLimit
}

// CodexFailureStatus classifies stream failures for scheduling and delivery.
// A zero result leaves transport-specific failures to the caller.
func CodexFailureStatus(payload []byte) int {
	code, kind := CodexErrorCodeAndType(payload)
	limit := classifyCodexLimit(payload, code, kind)
	if limit == CodexAccountQuota {
		return http.StatusTooManyRequests
	}
	if status := CodexErrorStatus(payload); status > 0 {
		return status
	}
	switch {
	case code == CodexStrongSessionRequired:
		return http.StatusForbidden
	case code == "cyber_policy", code == "cyber_policy_violation", code == "bio_policy",
		code == "misalignment_policy_violation", code == "invalid_prompt",
		code == "content_policy_violation", code == "image_content_policy_violation":
		return http.StatusBadRequest
	case limit != CodexNoLimit, kind == "rate_limit_error", code == "rate_limit_exceeded",
		kind == "usage_not_included", code == "usage_not_included":
		return http.StatusTooManyRequests
	case kind == "authentication_error", code == "invalid_api_key", code == "unauthorized":
		return http.StatusUnauthorized
	case kind == "permission_error", code == "forbidden", code == "permission_denied":
		return http.StatusForbidden
	case kind == "not_found_error", code == "not_found", code == "model_not_found":
		return http.StatusNotFound
	case kind == "invalid_request_error", kind == "bad_request_error", kind == "image_generation_user_error",
		code == "invalid_value", code == "invalid_request_error", code == "context_length_exceeded",
		code == "context_too_large", code == "budget_reached",
		ClassifyCodexWebsocketError(string(payload)) == CodexPreviousResponseNotFound:
		return http.StatusBadRequest
	default:
		return 0
	}
}

// CodexErrorStatus reads an explicit HTTP failure status, preferring the outer envelope.
func CodexErrorStatus(payload []byte) int {
	for _, path := range []string{
		"status", "status_code",
		"body.status", "body.status_code",
		"response.status_code", "response.error.status", "response.error.status_code",
		"error.status", "error.status_code",
		"body.error.status", "body.error.status_code",
	} {
		if status := int(ojson.GetBytesNoCopy(payload, path).Int()); status >= 400 && status <= 599 {
			return status
		}
	}
	return 0
}

var codexErrorHeaderPaths = [...]string{"headers", "body.headers", "error.headers", "body.error.headers", "response.error.headers"}

// RemoveCodexIdentityHeaders keeps the identity service's private error body upstream.
func RemoveCodexIdentityHeaders(doc *ojson.Doc) {
	for _, path := range codexErrorHeaderPaths {
		for name := range doc.Get(path).Map() {
			if strings.EqualFold(strings.TrimSpace(name), "X-Error-Json") {
				_ = doc.Delete(path + "." + name)
			}
		}
	}
}

// CodexWebsocketErrorHeaders returns upstream headers in envelope precedence order.
// Callers select which values may be sent downstream.
func CodexWebsocketErrorHeaders(payload []byte) http.Header {
	if len(payload) == 0 {
		return nil
	}
	mapped := make(http.Header)
	seen := make(map[string]struct{})
	for _, path := range codexErrorHeaderPaths {
		headersNode := ojson.GetBytesNoCopy(payload, path)
		if !headersNode.IsObject() {
			continue
		}
		headersNode.ForEach(func(key, value ojson.Result) bool {
			name := strings.TrimSpace(key.String())
			if name == "" {
				return true
			}
			canonical := http.CanonicalHeaderKey(name)
			if _, exists := seen[canonical]; exists {
				return true
			}
			// Mark the header as seen before validating its value so an explicit outer
			// blank or unsupported entry still shadows any nested fallback value.
			seen[canonical] = struct{}{}
			var text string
			switch value.Type {
			case ojson.String:
				text = strings.TrimSpace(value.Str)
			case ojson.Number, ojson.True, ojson.False:
				text = value.Raw
			}
			if text != "" {
				mapped.Set(strings.Clone(name), strings.Clone(text))
			}
			return true
		})
	}
	if len(mapped) == 0 {
		return nil
	}
	return mapped
}

// CodexEventErrorTarget identifies the field Codex reads and the public code
// to insert when the identity service alone supplied the rejection.
func CodexEventErrorTarget(payload []byte, status int) (path, identityCode string) {
	if ojson.GetBytesNoCopy(payload, "type").String() == "response.failed" {
		return "response.error", ""
	}
	if status == http.StatusForbidden {
		if ojson.GetBytesNoCopy(payload, "detail.code").Str != "" {
			return "detail", ""
		}
		if code, fromHeader := CodexAccessRejection(payload, nil); fromHeader {
			return "error", code
		}
	}
	return "error", ""
}

// CodexErrorBody extracts a single error object from an SSE or WebSocket event.
// Both transports accept nested objects, string errors, and flat code/message fields.
func CodexErrorBody(payload []byte, status int) *ojson.Doc {
	path, identityCode := CodexEventErrorTarget(payload, status)
	doc := ojson.NewDocString(`{}`)
	if identityCode != "" {
		_ = doc.Set("error.code", identityCode)
		return doc
	}
	paths := []string{path, "body.error", "response.error"}
	if path == "response.error" {
		paths = []string{path, "error", "body.error"}
	}
	var node ojson.Result
	for _, source := range paths {
		node = ojson.GetBytesNoCopy(payload, source)
		if node.Type != ojson.Null {
			break
		}
	}

	switch {
	case node.IsObject():
		_ = doc.SetRaw("error", node.Raw)
	case node.Type != ojson.Null:
		_ = doc.Set("error.message", node.String())
	case path == "response.error":
		return nil
	default:
		for _, key := range []string{"message", "code", "error_type", "param"} {
			if value := strings.TrimSpace(ojson.GetBytesNoCopy(payload, key).String()); value != "" {
				_ = doc.Set("error."+strings.TrimPrefix(key, "error_"), value)
			}
		}
		if !doc.Get("error").Exists() {
			return nil
		}
		for _, key := range []string{"resets_at", "resets_in_seconds"} {
			if reset := ojson.GetBytesNoCopy(payload, key); reset.Type != ojson.Null {
				_ = doc.SetRaw("error."+key, reset.Raw)
			}
		}
	}
	if strings.TrimSpace(doc.Get("error.message").String()) == "" {
		message := strings.TrimSpace(ojson.GetBytesNoCopy(payload, "response.error.message").String())
		if message == "" {
			message = codexPolicyFallbackMessage(strings.TrimSpace(doc.Get("error.code").String()))
		}
		if message == "" {
			message = strings.TrimSpace(doc.Get("error.type").String())
		}
		if message != "" {
			_ = doc.Set("error.message", message)
		}
	}
	return doc
}

func codexPolicyFallbackMessage(code string) string {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "bio_policy":
		return "This content was flagged for possible biological risk."
	case "cyber_policy", "cyber_policy_violation":
		return "This request has been flagged for possible cybersecurity risk."
	case "misalignment_policy_violation":
		return "This request was blocked due to a misalignment policy violation."
	case "invalid_prompt":
		return "Invalid request."
	default:
		return code
	}
}
