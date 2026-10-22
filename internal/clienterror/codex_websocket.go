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
	var message string
	if ojson.Valid(raw) {
		payload := []byte(raw)
		code, kind := CodexErrorCodeAndType(payload)
		reason := CodexWebsocketErrorCode(code)
		switch {
		case reason == CodexPreviousResponseNotFound, reason == CodexWebsocketConnectionLimitReached:
			return reason
		case code != "":
			return ""
		case kind == string(CodexWebsocketConnectionLimitReached),
			codexErrorField(payload, "error") == string(CodexWebsocketConnectionLimitReached):
			return CodexWebsocketConnectionLimitReached
		}
		message = codexErrorValue(payload, "message")
	} else {
		message = strings.ToLower(strings.TrimSpace(raw))
	}
	if strings.HasPrefix(message, "no response found for previous_response_id") {
		return CodexPreviousResponseNotFound
	}
	return ""
}

// CodexLimit distinguishes account and plan quotas from transient model capacity.
type CodexLimit uint8

const (
	CodexNoLimit CodexLimit = iota
	CodexAccountQuota
	CodexUsageLimit
	CodexTransientCapacity
	CodexModelCooldown
)

// IsQuotaOrCooldown identifies limits eligible for credential failover.
func (limit CodexLimit) IsQuotaOrCooldown() bool {
	return limit == CodexAccountQuota || limit == CodexUsageLimit || limit == CodexModelCooldown
}

func codexErrorField(payload []byte, paths ...string) string {
	for _, path := range paths {
		value := ojson.GetBytesNoCopy(payload, path)
		if text := strings.TrimSpace(value.String()); text != "" && value.Type != ojson.JSON {
			return strings.ToLower(text)
		}
	}
	return ""
}

// Read flat fields from the same envelope that CodexErrorBody promotes.
func codexErrorValue(payload []byte, key string) string {
	if nested := codexErrorField(payload, "error."+key, "body.error."+key, "response.error."+key); nested != "" {
		return nested
	}
	prefix, _ := codexFlatError(payload)
	return codexErrorField(payload, prefix+key)
}

// CodexErrorCodeAndType reads nested and flat errors. Flat events use
// error_type for the failure kind because type identifies the event.
func CodexErrorCodeAndType(payload []byte) (code, kind string) {
	code = codexErrorValue(payload, "code")
	kind = codexErrorField(payload, "error.type", "body.error.type", "response.error.type")
	if kind == "" {
		_, kind = codexFlatError(payload)
	}
	if kind == "" {
		kind = codexErrorField(payload, "type")
	}
	return code, kind
}

func codexFlatError(payload []byte) (prefix, kind string) {
	for _, prefix := range []string{"", "response.", "body."} {
		if kind := codexErrorField(payload, prefix+"error_type"); kind != "" {
			return prefix, kind
		}
	}
	return "", ""
}

// CodexStrongSessionRequired asks the client to sign in again.
const CodexStrongSessionRequired = "daybreak_red_strong_session_required"

// CodexAccessRejection reads a final 403 in Codex's precedence order.
// For a header-only decision, expose just the code from the identity service.
func CodexAccessRejection(body []byte, headers http.Header) (code string, fromHeader bool) {
	code = codexErrorField(body, "detail.code")
	if code == "" {
		code = codexErrorValue(body, "code")
	}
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
	case kind == "model_cooldown", code == "model_cooldown":
		return CodexModelCooldown
	case code == "turn_rate_limit_exceeded", code == "model_at_capacity", code == "model_is_at_capacity":
		return CodexTransientCapacity
	case code == "":
		message := codexErrorValue(payload, "message")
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
	if limit.IsQuotaOrCooldown() {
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
	path = "error"
	if ojson.GetBytesNoCopy(payload, "type").String() == "response.failed" {
		path = "response.error"
	}
	if status == http.StatusForbidden {
		if path == "error" && ojson.GetBytesNoCopy(payload, "detail.code").Str != "" {
			return "detail", ""
		}
		if code, fromHeader := CodexAccessRejection(payload, nil); fromHeader {
			return path, code
		}
	}
	return path, ""
}

// CodexErrorBody extracts one error and the source fields to remove when
// promoting it in the original event. Keep response IDs and other metadata.
func CodexErrorBody(payload []byte, status int) (*ojson.Doc, []string) {
	path, identityCode := CodexEventErrorTarget(payload, status)
	doc := ojson.NewDocString(`{}`)
	if identityCode != "" {
		_ = doc.Set("error.code", identityCode)
		return doc, nil
	}
	paths := []string{path, "body.error", "response.error"}
	if path == "response.error" {
		paths = []string{path, "error", "body.error"}
	}
	var node ojson.Result
	var moved []string
	for _, source := range paths {
		node = ojson.GetBytesNoCopy(payload, source)
		if node.Type != ojson.Null {
			if source != path {
				root, _, _ := strings.Cut(source, ".")
				moved = []string{root}
			}
			break
		}
	}

	switch {
	case node.IsObject():
		_ = doc.SetRaw("error", node.Raw)
	case node.Type != ojson.Null:
		_ = doc.Set("error.message", node.String())
	default:
		prefix, _ := codexFlatError(payload)
		for _, key := range []string{"message", "code", "error_type", "param"} {
			if value := strings.TrimSpace(ojson.GetBytesNoCopy(payload, prefix+key).String()); value != "" {
				_ = doc.Set("error."+strings.TrimPrefix(key, "error_"), value)
				moved = append(moved, prefix+key)
			}
		}
		if !doc.Get("error").Exists() {
			return nil, nil
		}
		for _, key := range []string{"plan_type", "limit_window_minutes", "resets_at", "resets_in_seconds"} {
			if value := ojson.GetBytesNoCopy(payload, prefix+key); value.Type != ojson.Null {
				_ = doc.SetRaw("error."+key, value.Raw)
				moved = append(moved, prefix+key)
			}
		}
		if prefix == "body." {
			moved = []string{"body"}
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
	return doc, moved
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
