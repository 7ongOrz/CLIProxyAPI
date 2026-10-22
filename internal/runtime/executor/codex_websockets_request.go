package executor

import (
	"context"
	"net/http"
	"net/textproto"
	"sort"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func (e *CodexWebsocketsExecutor) prepareSessionInstructions(ctx context.Context, doc *ojson.Doc, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, sess *codexWebsocketSession, wsURL string, useSIWC bool) (helps.CodexInstructionTurn, error) {
	if opts.SourceFormat != sdktranslator.FormatOpenAIResponse {
		return helps.CodexInstructionTurn{}, nil
	}
	authID := ""
	if auth != nil {
		authID = auth.ID
	}
	conn, _ := existingWebsocketSessionConn(sess, authID, wsURL, executionProxyURL(ctx, sess.effectiveConfig(authID, e.cfg), auth), useSIWC)
	var chain *helps.CodexInstructionChain
	if sess != nil {
		chain = &sess.sessionInstructions
	}
	return helps.PrepareCodexSessionInstructions(ctx, doc, req, opts, chain, conn, false)
}

func applyCodexPromptCacheHeadersWithContextDoc(ctx context.Context, from sdktranslator.Format, req cliproxyexecutor.Request, doc *ojson.Doc, requestHeaders http.Header) (http.Header, error) {
	headers := http.Header{}
	if doc == nil || doc.Len() == 0 {
		return headers, nil
	}

	var cache helps.CodexCache
	if sourceFormatEqual(from, sdktranslator.FormatClaude) {
		modelName := strings.TrimSpace(doc.Get("model").String())
		if modelName == "" {
			modelName = thinking.ParseSuffix(req.Model).ModelName
		}
		cached, ok, errCache := helps.ClaudeCodePromptCache(ctx, modelName, req.Payload, requestHeaders)
		if errCache != nil {
			return nil, errCache
		}
		if ok {
			cache = cached
		}
	} else if sourceFormatEqual(from, sdktranslator.FormatOpenAIResponse) {
		if promptCacheKey := ojson.GetBytesNoCopy(req.Payload, "prompt_cache_key"); promptCacheKey.Exists() {
			cache.ID = strings.Clone(promptCacheKey.String())
		}
	}
	if cache.ID == "" {
		cache.ID = helps.ProviderSessionUUID("codex", req.Metadata)
	}

	if cache.ID != "" {
		helps.SetStringIfDifferentDoc(doc, "prompt_cache_key", cache.ID)
		setCodexSessionHeader(headers, cache.ID)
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
		if sessionID := codexSessionHeaderValue(headers); sessionID != "" {
			headers.Set("X-Client-Request-Id", sessionID)
		} else {
			misc.EnsureHeader(headers, ginHeaders, "X-Client-Request-Id", "")
		}
		headers.Set("User-Agent", codexSIWCUserAgent(cfg))
		util.ApplyCustomHeadersFromAttrs(req, auth.Attributes, ginHeaders)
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
		if routingHint := strings.TrimSpace(headerValueCaseInsensitive(ginHeaders, "X-Codex-Routing-Hint")); routingHint != "" {
			setHeaderCasePreserved(headers, "X-Codex-Routing-Hint", routingHint)
		}
	}
	if originator := strings.TrimSpace(ginHeaders.Get("Originator")); originator != "" {
		headers.Set("Originator", originator)
	} else if !isAPIKey {
		headers.Set("Originator", codexOriginator)
	}
	if !isAPIKey && auth != nil {
		accountID, _ := auth.Metadata["account_id"].(string)
		if trimmed := strings.TrimSpace(accountID); trimmed != "" {
			setHeaderCasePreserved(headers, "ChatGPT-Account-ID", trimmed)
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
		applyCodexClientMetadataCompatibilityHeaders(headers, body, clientHeaders, operatorHeaders)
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

func setHeaderCasePreserved(headers http.Header, key string, value string) {
	if headers == nil {
		return
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)
	if key == "" || value == "" {
		return
	}
	deleteHeaderCaseInsensitive(headers, key)
	headers[key] = []string{value}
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
