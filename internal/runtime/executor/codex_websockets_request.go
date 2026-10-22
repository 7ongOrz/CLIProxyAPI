package executor

import (
	"context"
	"net/http"
	"net/textproto"
	"sort"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/google/uuid"
	multiagentv2 "github.com/router-for-me/CLIProxyAPI/v8/internal/client/codex/optimize-multi-agent-v2"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func (e *CodexWebsocketsExecutor) prepareSessionPayload(ctx context.Context, doc *ojson.Doc, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, sess *codexWebsocketSession, wsURL string, useSIWC bool) (helps.CodexInstructionTurn, error) {
	// A fresh HTTP-to-WS connection cannot resume a previous socket's response.
	// Match HTTP cleanup before payload rules so explicit overrides still win.
	if sess.ephemeral && !cliproxyexecutor.DownstreamWebsocket(ctx) && codexHTTPToWebsocketsEnabled(auth) {
		_ = doc.Delete("previous_response_id")
	}
	if opts.SourceFormat != sdktranslator.FormatOpenAIResponse {
		return helps.CodexInstructionTurn{}, nil
	}
	authID := ""
	if auth != nil {
		authID = auth.ID
	}
	conn, _ := existingWebsocketSessionConn(sess, authID, wsURL, executionProxyURL(ctx, sess.effectiveConfig(authID, e.cfg), auth), useSIWC)
	// Responses Lite can send additional_tools once and then only the input delta.
	if strings.TrimSpace(doc.Get("previous_response_id").String()) != "" && sess.isMultiAgentV2Optimized(conn) {
		multiagentv2.OptimizeCodexCollaborationReferencesDoc(doc)
	}
	return helps.PrepareCodexSessionInstructions(ctx, doc, req, opts, &sess.sessionInstructions, conn, false)
}

func applyCodexPromptCacheHeadersWithContextDoc(ctx context.Context, from sdktranslator.Format, req cliproxyexecutor.Request, doc *ojson.Doc, requestHeaders http.Header) (http.Header, error) {
	headers := http.Header{}
	if doc == nil || doc.Len() == 0 {
		return headers, nil
	}

	cacheID, errCache := codexPromptCacheID(ctx, from, req, doc, requestHeaders)
	if errCache != nil {
		return nil, errCache
	}

	if cacheID != "" {
		helps.SetStringIfDifferentDoc(doc, "prompt_cache_key", cacheID)
		setCodexSessionHeader(headers, cacheID)
	}
	return headers, nil
}

func applyCodexWebsocketHeaders(ctx context.Context, headers http.Header, auth *cliproxyauth.Auth, token string, cfg *config.Config, nativeRequest bool, clientHeaders http.Header) http.Header {
	if headers == nil {
		headers = http.Header{}
	}
	if strings.TrimSpace(token) != "" {
		headers.Set("Authorization", "Bearer "+token)
	} else {
		headers.Del("Authorization")
	}

	req := (&http.Request{Header: headers}).WithContext(ctx)
	ginHeaders := util.ResolveClientHeaders(req, clientHeaders)
	betaHeader := strings.TrimSpace(headers.Get("OpenAI-Beta"))
	if betaHeader == "" {
		betaHeader = strings.TrimSpace(ginHeaders.Get("OpenAI-Beta"))
	}
	if !strings.Contains(betaHeader, "responses_websockets=") {
		betaHeader = codexResponsesWebsocketBetaHeaderValue
	}
	headers.Set("OpenAI-Beta", betaHeader)

	if codexUseSIWCForRequest(ctx, auth, clientHeaders) {
		ensureCodexWebsocketSessionHeader(headers, ginHeaders, "")
		applyCodexSIWCHeaders(req, auth, cfg, ginHeaders)
		if headers.Get("X-Client-Request-Id") == "" {
			misc.EnsureHeader(headers, ginHeaders, "X-Client-Request-Id", "")
		}
		return headers
	}

	isAPIKey := codexAuthUsesAPIKey(auth)
	cfgUserAgent, cfgBetaFeatures := codexHeaderDefaults(cfg, auth)
	if headerValueCaseInsensitive(headers, "x-codex-beta-features") == "" {
		if val := headerValueCaseInsensitive(ginHeaders, "x-codex-beta-features"); val != "" {
			headers.Set("x-codex-beta-features", val)
		} else if cfgBetaFeatures != "" {
			headers.Set("x-codex-beta-features", cfgBetaFeatures)
		}
	}
	misc.EnsureHeader(headers, ginHeaders, "x-codex-turn-state", "")
	misc.EnsureHeader(headers, ginHeaders, "x-codex-turn-metadata", "")
	if turnMetadata := strings.TrimSpace(headers.Get("x-codex-turn-metadata")); turnMetadata != "" {
		headers.Set("x-codex-turn-metadata", codexCompatibilityTurnMetadata(turnMetadata))
	}
	misc.EnsureHeader(headers, ginHeaders, "x-codex-window-id", "")
	misc.EnsureHeader(headers, ginHeaders, "x-codex-parent-thread-id", "")
	misc.EnsureHeader(headers, ginHeaders, "x-openai-subagent", "")
	misc.EnsureHeader(headers, ginHeaders, "x-client-request-id", "")
	misc.EnsureHeader(headers, ginHeaders, "thread-id", "")
	ensureMultiValueHeader(headers, ginHeaders, "x-codex-exclude")
	ensureMultiValueHeader(headers, ginHeaders, "x-codex-exclude-stream-fields")
	misc.EnsureHeader(headers, ginHeaders, "x-responsesapi-include-timing-metrics", "")
	misc.EnsureHeader(headers, ginHeaders, "Version", "")
	if nativeRequest {
		misc.EnsureHeader(headers, ginHeaders, codexResponsesLiteHeader, "")
	}
	fallbackUA := codexUserAgent
	if isAPIKey {
		fallbackUA = ""
	}
	ensureCodexUserAgent(headers, ginHeaders, cfgUserAgent, fallbackUA)

	preserveNativeRouting := nativeRequest && !codexCloakingEnabled(cfg, auth)
	if preserveNativeRouting {
		// Native routing uses the client's session independently of its prompt cache key.
		clearCodexSessionHeaders(headers)
		if routingHint := strings.TrimSpace(headerValueCaseInsensitive(ginHeaders, codexRoutingHintHeader)); routingHint != "" {
			headers.Set(codexRoutingHintHeader, routingHint)
		}
	}

	applyCodexIdentityHeaders(req, auth, cfg, ginHeaders)
	sessionFallback := ""
	if !preserveNativeRouting && strings.Contains(headers.Get("User-Agent"), "Mac OS") {
		sessionFallback = uuid.NewString()
	}
	ensureCodexWebsocketSessionHeader(headers, ginHeaders, sessionFallback)

	return headers
}

func finalizeCodexWebsocketHeaders(ctx context.Context, headers http.Header, auth *cliproxyauth.Auth, useSIWC bool, body []byte, modelName string, clientHeaders http.Header) {
	if !useSIWC {
		operatorHeaders := codexOperatorHeaders(ctx, auth, clientHeaders)
		applyCodexClientMetadataCompatibilityHeaders(headers, ojson.GetBytesNoCopy(body, "client_metadata"), clientHeaders, operatorHeaders)
	}
	applyModelHeaderOverrides(headers, modelName)
	if !useSIWC {
		ensureCodexWebsocketSessionHeader(headers, nil, "")
	}
}

func ensureCodexWebsocketSessionHeader(target http.Header, source http.Header, fallbackValue string) {
	if target == nil {
		return
	}
	sessionID := codexSessionHeaderValue(target)
	if sessionID == "" {
		sessionID = codexSessionHeaderValue(source)
	}
	if sessionID == "" {
		sessionID = strings.TrimSpace(fallbackValue)
	}
	setCodexSessionHeader(target, sessionID)
	deleteHeaderCaseInsensitive(target, "Conversation_id")
}

func codexSessionHeaderValue(headers http.Header) string {
	for _, key := range []string{"Session-Id", "Session_id"} {
		if value := strings.TrimSpace(headerValueCaseInsensitive(headers, key)); value != "" {
			return value
		}
	}
	return ""
}

func codexAuthUsesAPIKey(auth *cliproxyauth.Auth) bool {
	if auth == nil {
		return false
	}
	if auth.AuthKind() == cliproxyauth.AuthKindAPIKey {
		return true
	}
	if auth.Attributes != nil {
		return strings.TrimSpace(auth.Attributes["api_key"]) != ""
	}
	return false
}

func setCodexSessionHeader(headers http.Header, value string) {
	clearCodexSessionHeaders(headers)
	if value = strings.TrimSpace(value); headers != nil && value != "" {
		headers.Set("Session-Id", value)
	}
}

func clearCodexSessionHeaders(headers http.Header) {
	for existingKey := range headers {
		if codexSessionHeaderKey(existingKey) {
			delete(headers, existingKey)
		}
	}
}

func codexSessionHeaderKey(key string) bool {
	normalized := strings.ToLower(strings.TrimSpace(key))
	return normalized == "session_id" || normalized == "session-id"
}

func headerValueCaseInsensitive(headers http.Header, key string) string {
	key = strings.TrimSpace(key)
	if headers == nil || key == "" {
		return ""
	}
	if val := strings.TrimSpace(headers.Get(key)); val != "" {
		return val
	}
	for existingKey, values := range headers {
		if !strings.EqualFold(existingKey, key) {
			continue
		}
		for _, value := range values {
			if trimmed := strings.TrimSpace(value); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func deleteHeaderCaseInsensitive(headers http.Header, key string) {
	for existingKey := range headers {
		if strings.EqualFold(existingKey, key) {
			delete(headers, existingKey)
		}
	}
}

func codexHeaderDefaults(cfg *config.Config, auth *cliproxyauth.Auth) (string, string) {
	if cfg == nil || auth == nil || codexAuthUsesAPIKey(auth) {
		return "", ""
	}
	return strings.TrimSpace(cfg.CodexHeaderDefaults.UserAgent), strings.TrimSpace(cfg.CodexHeaderDefaults.BetaFeatures)
}

// ensureMultiValueHeader copies all non-empty trimmed values for key from source
// into target under the canonical header name, preserving repeated header lines.
func ensureMultiValueHeader(target http.Header, source http.Header, key string) {
	key = strings.TrimSpace(key)
	if target == nil || source == nil || key == "" {
		return
	}
	canonicalKey := textproto.CanonicalMIMEHeaderKey(key)
	matchingKeys := make([]string, 0, 1)
	for existingKey := range source {
		if strings.EqualFold(existingKey, key) {
			matchingKeys = append(matchingKeys, existingKey)
		}
	}
	if len(matchingKeys) == 0 {
		return
	}
	if len(matchingKeys) > 1 {
		sort.Slice(matchingKeys, func(i, j int) bool {
			if matchingKeys[i] == matchingKeys[j] {
				return false
			}
			if matchingKeys[i] == canonicalKey {
				return true
			}
			if matchingKeys[j] == canonicalKey {
				return false
			}
			return matchingKeys[i] < matchingKeys[j]
		})
	}
	values := make([]string, 0, len(source[matchingKeys[0]]))
	for _, existingKey := range matchingKeys {
		for _, raw := range source[existingKey] {
			if trimmed := strings.TrimSpace(raw); trimmed != "" {
				values = append(values, trimmed)
			}
		}
	}
	if len(values) == 0 {
		return
	}
	deleteHeaderCaseInsensitive(target, key)
	for _, val := range values {
		target.Add(canonicalKey, val)
	}
}
