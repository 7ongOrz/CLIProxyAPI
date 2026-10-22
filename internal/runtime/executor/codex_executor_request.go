package executor

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	neturl "net/url"
	"runtime"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/google/uuid"
	"github.com/klauspost/compress/zstd"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/httpfetch"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	log "github.com/sirupsen/logrus"
)

const (
	codexUserAgent                = "codex-tui/0.180.0 (Mac OS 26.5.2; arm64) iTerm.app/3.6.11 (codex-tui; 0.180.0)"
	codexOriginator               = "codex-tui"
	codexDefaultImageToolModel    = "gpt-image-2"
	codexTurnStateHeader          = "X-Codex-Turn-State"
	codexResponsesLiteHeader      = "X-OpenAI-Internal-Codex-Responses-Lite"
	codexResponsesLiteMetadataKey = "ws_request_header_x_openai_internal_codex_responses_lite"
)

var dataTag = []byte("data:")

// prepareCodexOriginalPayloadMode determines whether a Codex request path must
// translate/snapshot originalPayload or can inspect the translated doc directly
// for original tools metadata before auto-injecting image_generation.
func prepareCodexOriginalPayloadMode(cfg *config.Config, executor, model, protocol string, originalPayload, payload []byte, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, auth *cliproxyauth.Auth, autoInjectsImageGen bool) (translateOriginal bool, useDocForOriginalTools bool) {
	needsFullOriginal, needsToolsSnapshot := helps.NeedsOriginalPayloadSnapshot(cfg, executor, model, protocol, req, opts, auth)
	if needsFullOriginal {
		return true, false
	}
	if !needsToolsSnapshot || !autoInjectsImageGen || len(originalPayload) == 0 {
		return false, false
	}
	if bytes.Equal(originalPayload, payload) {
		return false, true
	}
	return true, false
}

func translateCodexRequestPairDocWithUpdateIntentContext(ctx context.Context, from, to sdktranslator.Format, model string, originalPayload, payload []byte, stream, isCompat bool) ([]byte, *ojson.Doc, []ojson.Result, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	translateDoc := func(raw []byte) (*ojson.Doc, []ojson.Result, bool, error) {
		if isCompat && from == sdktranslator.FormatClaude && to == sdktranslator.FormatCodex {
			body, err := helps.TranslateRequestReturningError(ctx, nil, nil, from, to, model, raw, stream, true)
			return ojson.NewDoc(body), nil, false, err
		}
		translated := sdktranslator.TranslateRequestEnvelopeDoc(ctx, from, to, sdktranslator.RequestEnvelope{Format: from, Model: model, Stream: stream, Body: raw})
		return translated.Doc, translated.InputItems, translated.ConfigurationUpdatesChanged, translated.Err
	}
	if len(originalPayload) == 0 {
		doc, inputItems, changed, err := translateDoc(payload)
		return nil, doc, inputItems, changed, err
	}
	if bytes.Equal(originalPayload, payload) {
		doc, inputItems, changed, err := translateDoc(payload)
		if err != nil || doc == nil {
			return nil, doc, inputItems, changed, err
		}
		// Snapshot the translated bytes before subsequent executor mutations alter doc in place.
		return doc.Bytes(), doc, inputItems, changed, nil
	}
	var originalTranslated []byte
	if isCompat && from == sdktranslator.FormatClaude && to == sdktranslator.FormatCodex {
		originalTranslated, _ = helps.TranslateRequestReturningError(ctx, nil, nil, from, to, model, originalPayload, stream, true)
	} else {
		originalEnv := sdktranslator.TranslateRequestEnvelope(ctx, from, to, sdktranslator.RequestEnvelope{Format: from, Model: model, Stream: stream, Body: originalPayload})
		originalTranslated = originalEnv.Body
	}
	doc, inputItems, changed, err := translateDoc(payload)
	return originalTranslated, doc, inputItems, changed, err
}

// codexMinOutputTokens is the smallest integer max_output_tokens value the ChatGPT
// Codex backend accepts; smaller integers are rejected with invalid_request_error.
const codexMinOutputTokens = 16

// shouldPreserveFullCodexOpenAIInclude reports whether the target Codex upstream
// is a non-ChatGPT OpenAI Responses API endpoint (SIWC or custom codex-api-key)
// that should preserve the full official OpenAI ResponseIncludable set in
// addition to Codex's opt-in output.encrypted_content.
func shouldPreserveFullCodexOpenAIInclude(ctx context.Context, auth *cliproxyauth.Auth, baseURL string, headers http.Header) bool {
	return !codexTargetsChatGPTBackend(ctx, auth, baseURL, headers)
}

// Codex OAuth uses the Codex dialect even with a custom proxy. API keys
// and SIWC normally use the public Responses API.
func codexTargetsChatGPTBackend(ctx context.Context, auth *cliproxyauth.Auth, baseURL string, headers http.Header) bool {
	return (!codexUseSIWCForRequest(ctx, auth, headers) && !codexAuthUsesAPIKey(auth)) || helps.IsChatGPTCodexBackendBaseURL(baseURL)
}

// shouldNormalizeCodexInputAudioToDataURL reports whether the target Codex
// upstream is the ChatGPT Codex backend or OpenAI's official Responses API
// (api.openai.com and its regional hosts), which expect input_audio content
// parts to use a sibling audio_url data URL instead of a nested input_audio object.
func shouldNormalizeCodexInputAudioToDataURL(ctx context.Context, auth *cliproxyauth.Auth, baseURL string, headers http.Header) bool {
	return codexTargetsChatGPTBackend(ctx, auth, baseURL, headers) || helps.IsOpenAIAPIBaseURL(baseURL)
}

// normalizeCodexOutputBudgetDoc raises small positive integer output budgets to the
// Codex minimum. It judges the translated payload (max_output_tokens) rather than the
// client payload so every source format and budget field (max_tokens,
// max_completion_tokens, generation_config, ...) is covered uniformly. Budgets that
// are missing, non-numeric, non-integral, or <= 0 are left untouched for the upstream
// to reject. This runs before user payload rules so overrides and filters stay final.
func normalizeCodexOutputBudgetDoc(doc *ojson.Doc) {
	if doc == nil {
		return
	}
	translated := doc.Get("max_output_tokens")
	if translated.Type != ojson.Number {
		return
	}
	tokens, errFloat := strconv.ParseFloat(translated.Raw, 64)
	if errFloat != nil || tokens < 1 || tokens >= codexMinOutputTokens || tokens != math.Trunc(tokens) {
		return
	}
	_ = doc.Set("max_output_tokens", codexMinOutputTokens)
}

// PrepareRequest injects Codex credentials into the outgoing HTTP request.
func (e *CodexExecutor) PrepareRequest(req *http.Request, auth *cliproxyauth.Auth) error {
	if req == nil {
		return nil
	}
	reqCtx := e.withCodexExtraUserAgents(req.Context())
	apiKey, _ := codexCredsForRequest(reqCtx, auth, req.Header)
	if codexUseSIWCForRequest(reqCtx, auth, req.Header) && req.URL != nil && req.URL.Scheme == "https" &&
		req.URL.Host == "chatgpt.com" && req.URL.Path == "/backend-api/codex/alpha/search" {
		// ChatGPT Alpha Search requires the original OAuth partition, not SIWC.
		apiKey, _ = auth.Metadata["access_token"].(string)
		if strings.TrimSpace(apiKey) == "" {
			return statusErr{code: http.StatusUnauthorized, msg: "codex executor: original OAuth access_token is required for ChatGPT Alpha Search"}
		}
	} else if errSIWC := ensureCodexSIWCCredentialsForRequest(reqCtx, auth, apiKey, req.Header); errSIWC != nil {
		return errSIWC
	}
	if strings.TrimSpace(apiKey) != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	} else {
		req.Header.Del("Authorization")
	}
	var attrs map[string]string
	if auth != nil {
		attrs = auth.Attributes
	}
	util.ApplyCustomHeadersFromAttrs(req, attrs)
	alignCodexContentEncoding(req)
	return nil
}

// HttpRequest injects Codex credentials into the request and executes it.
func (e *CodexExecutor) HttpRequest(ctx context.Context, auth *cliproxyauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, fmt.Errorf("codex executor: request is nil")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	ctx = e.withCodexExtraUserAgents(ctx)
	httpReq := req.WithContext(ctx)
	if err := e.PrepareRequest(httpReq, auth); err != nil {
		return nil, err
	}
	httpClient := helps.NewUtlsHTTPClient(ctx, e.cfg, auth, 0)
	return httpClient.Do(httpReq)
}

func (e *CodexExecutor) cacheHelper(ctx context.Context, from sdktranslator.Format, url string, req cliproxyexecutor.Request, rawJSON []byte, auth *cliproxyauth.Auth, headerSets ...http.Header) (*http.Request, []byte, error) {
	doc := ojson.NewDoc(rawJSON)
	return e.cacheHelperDoc(ctx, from, url, req, doc, auth, headerSets...)
}

// Converted HTTP requests must not turn generate:false into a WebSocket warmup.
func normalizeCodexHTTPOptionsDoc(doc *ojson.Doc, stream bool) {
	_ = doc.Delete("generate")
	_ = doc.Delete("prompt_cache_retention")
	_ = doc.Delete("safety_identifier")
	if stream {
		if delivery := doc.Get("stream_options.reasoning_summary_delivery"); delivery.Exists() {
			value := delivery.Value()
			_ = doc.Delete("stream_options")
			_ = doc.Set("stream_options.reasoning_summary_delivery", value)
			return
		}
	}
	_ = doc.Delete("stream_options")
}

func codexPromptCacheID(ctx context.Context, from sdktranslator.Format, req cliproxyexecutor.Request, doc *ojson.Doc, headers http.Header) (string, error) {
	isChat := sourceFormatEqual(from, sdktranslator.FormatOpenAI)
	isClaude := sourceFormatEqual(from, sdktranslator.FormatClaude)
	if isClaude {
		modelName := ""
		if doc != nil {
			modelName = strings.TrimSpace(doc.Get("model").String())
		}
		if modelName == "" {
			modelName = thinking.ParseSuffix(req.Model).ModelName
		}
		cached, ok, errCache := helps.ClaudeCodePromptCache(ctx, modelName, req.Payload, headers)
		if errCache != nil {
			return "", errCache
		}
		if ok && cached.ID != "" {
			return cached.ID, nil
		}
	}
	if isChat || isClaude || sourceFormatEqual(from, sdktranslator.FormatOpenAIResponse) {
		key := ojson.GetBytesNoCopy(req.Payload, "prompt_cache_key").String()
		if isChat || isClaude {
			key = strings.TrimSpace(key)
		}
		if key != "" {
			return strings.Clone(key), nil
		}
	}
	if sessionID := helps.ProviderSessionUUID("codex", req.Metadata); sessionID != "" {
		return sessionID, nil
	}
	if isChat || isClaude {
		if sessionID := helps.CodexHeaderSessionUUID(ctx, req.Metadata); sessionID != "" {
			return sessionID, nil
		}
	}
	if isChat {
		if apiKey := strings.TrimSpace(helps.APIKeyFromContext(ctx)); apiKey != "" {
			return uuid.NewSHA1(uuid.NameSpaceOID, []byte("cli-proxy-api:codex:prompt-cache:"+apiKey)).String(), nil
		}
	}
	return "", nil
}

func (e *CodexExecutor) cacheHelperDoc(ctx context.Context, from sdktranslator.Format, url string, req cliproxyexecutor.Request, doc *ojson.Doc, auth *cliproxyauth.Auth, headerSets ...http.Header) (*http.Request, []byte, error) {
	return e.cacheHelperDocWithInputItems(ctx, from, url, req, doc, nil, auth, headerSets...)
}

func docBytes(doc *ojson.Doc) []byte {
	if doc == nil {
		return nil
	}
	return doc.Bytes()
}

func docLen(doc *ojson.Doc) int {
	if doc == nil {
		return 0
	}
	return doc.Len()
}

func (e *CodexExecutor) cacheHelperDocWithInputItems(ctx context.Context, from sdktranslator.Format, url string, req cliproxyexecutor.Request, doc *ojson.Doc, inputItems []ojson.Result, auth *cliproxyauth.Auth, headerSets ...http.Header) (*http.Request, []byte, error) {
	httpReq, err := e.prepareCodexHTTPRequestDocWithInputItems(ctx, from, url, req, doc, inputItems, auth, headerSets...)
	if err != nil {
		return nil, nil, err
	}
	return httpReq, docBytes(doc), nil
}

func (e *CodexExecutor) prepareCodexHTTPRequestDocWithInputItems(ctx context.Context, from sdktranslator.Format, url string, req cliproxyexecutor.Request, doc *ojson.Doc, inputItems []ojson.Result, auth *cliproxyauth.Auth, headerSets ...http.Header) (*http.Request, error) {
	var headers http.Header
	if len(headerSets) > 0 {
		headers = headerSets[0]
	}
	cacheID, errCache := codexPromptCacheID(ctx, from, req, doc, headers)
	if errCache != nil {
		return nil, errCache
	}
	if cacheID != "" {
		helps.SetStringIfDifferentDoc(doc, "prompt_cache_key", cacheID)
	}
	if inputItems != nil {
		helps.SanitizeCodexInputItemIDsDocWithItems(doc, inputItems)
	} else {
		helps.SanitizeCodexInputItemIDsDoc(doc)
	}
	helps.FinalizePayloadDoc(ctx, doc)
	if errMarker := helps.ValidateCodexSessionInstructionMarkerDoc(doc, from); errMarker != nil {
		return nil, errMarker
	}
	plainLen := docLen(doc)
	var compressedBody []byte
	if e.cfg != nil && e.cfg.Codex.UpstreamRequestCompression && auth != nil &&
		!codexAuthUsesAPIKey(auth) && !codexUseSIWCForRequest(ctx, auth, headers) &&
		plainLen >= e.cfg.Codex.RequestCompressionMinBytes() {
		parsedURL, errParse := neturl.Parse(url)
		if errParse == nil && strings.EqualFold(parsedURL.Hostname(), "chatgpt.com") && strings.HasPrefix(parsedURL.Path, "/backend-api/codex/") {
			var compressedBuf bytes.Buffer
			encoder, errNewWriter := zstd.NewWriter(&compressedBuf, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
			if errNewWriter == nil {
				_, errWrite := doc.WriteTo(encoder)
				errClose := encoder.Close()
				if errClose != nil {
					log.Errorf("codex executor: close request encoder error: %v", errClose)
				} else if errWrite == nil && compressedBuf.Len() < plainLen {
					compressedBody = compressedBuf.Bytes()
				}
			}
		}
	}
	var httpReq *http.Request
	var err error
	if len(compressedBody) > 0 {
		httpReq, err = http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(compressedBody))
		if err != nil {
			return nil, err
		}
		httpReq.Header.Set("Content-Encoding", "zstd")
	} else {
		httpReq, err = http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
		if err != nil {
			return nil, err
		}
		helps.SetOJSONDocRequestBody(httpReq, doc)
	}
	alignCodexContentEncoding(httpReq)
	if httpReq.Header.Get("Accept-Encoding") == "" {
		httpReq.Header.Set("Accept-Encoding", "gzip, deflate, br, zstd")
	}
	if cacheID != "" {
		httpReq.Header.Set("Session-Id", cacheID)
	}
	return httpReq, nil
}

// alignCodexContentEncoding inspects a replay copy without consuming the live request body.
func alignCodexContentEncoding(req *http.Request) {
	if req == nil || req.GetBody == nil {
		return
	}
	body, errGetBody := req.GetBody()
	if errGetBody != nil || body == nil {
		return
	}
	defer func() {
		if errClose := body.Close(); errClose != nil {
			log.Errorf("codex executor: close request body copy error: %v", errClose)
		}
	}()
	prefix, errRead := io.ReadAll(io.LimitReader(body, 512))
	if errRead != nil {
		return
	}
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	plain := bytes.TrimSpace(prefix)
	jsonPlaintext := len(plain) > 0 && (plain[0] == '{' || plain[0] == '[')
	multipartPlaintext := strings.HasPrefix(strings.ToLower(strings.TrimSpace(req.Header.Get("Content-Type"))), "multipart/") && bytes.HasPrefix(plain, []byte("--"))
	if jsonPlaintext || multipartPlaintext {
		req.Header.Del("Content-Encoding")
		return
	}
	encodingCount := 0
	for _, value := range req.Header.Values("Content-Encoding") {
		for _, token := range strings.Split(value, ",") {
			token = strings.TrimSpace(token)
			if token != "" && !strings.EqualFold(token, "identity") {
				encodingCount++
			}
		}
	}
	// Magic identifies only the outermost layer, so trust declared encoding chains.
	if encodingCount > 1 {
		return
	}
	switch {
	case bytes.HasPrefix(prefix, []byte{0x28, 0xb5, 0x2f, 0xfd}):
		req.Header.Set("Content-Encoding", "zstd")
	case bytes.HasPrefix(prefix, []byte{0x1f, 0x8b}):
		req.Header.Set("Content-Encoding", "gzip")
	default:
		// Our zstd encoder always emits its magic; preserve opaque non-zstd encodings.
		var remaining []string
		removedZstd := false
		for _, value := range req.Header.Values("Content-Encoding") {
			for _, token := range strings.Split(value, ",") {
				token = strings.TrimSpace(token)
				if strings.EqualFold(token, "zstd") {
					removedZstd = true
				} else if token != "" {
					remaining = append(remaining, token)
				}
			}
		}
		if removedZstd {
			req.Header.Del("Content-Encoding")
			if len(remaining) > 0 {
				req.Header.Set("Content-Encoding", strings.Join(remaining, ", "))
			}
		}
	}
}

func decodeCodexUpstreamResponse(resp *http.Response) error {
	if resp == nil || resp.Body == nil {
		return nil
	}
	decoded, errDecode := helps.DecodeResponseBody(resp.Body, resp.Header)
	if errDecode != nil {
		return fmt.Errorf("codex executor: decode upstream response: %w", errDecode)
	}
	resp.Body = decoded
	resp.Header.Del("Content-Encoding")
	resp.Header.Del("Content-Length")
	resp.ContentLength = -1
	return nil
}

// doCodexRequest retries a rejected zstd body once without rerunning payload rules.
func doCodexRequest(client httpfetch.Doer, req *http.Request, upstreamBody []byte, prepareHeaders func(*http.Request), responseReady func(*http.Response)) (*http.Response, error) {
	return doCodexRequestWithRetryBuilder(client, req, func(ctx context.Context, method, rawURL string) (*http.Request, error) {
		return http.NewRequestWithContext(ctx, method, rawURL, bytes.NewReader(upstreamBody))
	}, prepareHeaders, responseReady)
}

// doCodexRequestWithDoc retries a rejected zstd body once by streaming plainDoc directly.
func doCodexRequestWithDoc(client httpfetch.Doer, req *http.Request, plainDoc *ojson.Doc, prepareHeaders func(*http.Request), responseReady func(*http.Response)) (*http.Response, error) {
	return doCodexRequestWithRetryBuilder(client, req, func(ctx context.Context, method, rawURL string) (*http.Request, error) {
		plainReq, errNewRequest := http.NewRequestWithContext(ctx, method, rawURL, nil)
		if errNewRequest != nil {
			return nil, errNewRequest
		}
		helps.SetOJSONDocRequestBody(plainReq, plainDoc)
		return plainReq, nil
	}, prepareHeaders, responseReady)
}

func doCodexRequestWithRetryBuilder(client httpfetch.Doer, req *http.Request, buildPlain func(context.Context, string, string) (*http.Request, error), prepareHeaders func(*http.Request), responseReady func(*http.Response)) (*http.Response, error) {
	alignCodexContentEncoding(req)
	compressed := req.Header.Get("Content-Encoding") == "zstd"
	resp, errDo := client.Do(req)
	if errDo != nil {
		return nil, errDo
	}
	if responseReady != nil {
		responseReady(resp)
	}
	if errDecode := decodeCodexUpstreamResponse(resp); errDecode != nil {
		return nil, errDecode
	}
	if !compressed || (resp.StatusCode != http.StatusBadRequest && resp.StatusCode != http.StatusUnsupportedMediaType) {
		return resp, nil
	}
	if errClose := resp.Body.Close(); errClose != nil {
		log.Errorf("codex executor: close rejected response body error: %v", errClose)
	}
	plainReq, errNewRequest := buildPlain(req.Context(), req.Method, req.URL.String())
	if errNewRequest != nil {
		return nil, errNewRequest
	}
	plainReq.Header = req.Header.Clone()
	plainReq.Header.Del("Content-Encoding")
	if prepareHeaders != nil {
		prepareHeaders(plainReq)
	}
	alignCodexContentEncoding(plainReq)
	resp, errDo = client.Do(plainReq)
	if errDo != nil {
		return nil, errDo
	}
	if responseReady != nil {
		responseReady(resp)
	}
	if errDecode := decodeCodexUpstreamResponse(resp); errDecode != nil {
		return nil, errDecode
	}
	return resp, nil
}

func applyCodexHeaders(r *http.Request, auth *cliproxyauth.Auth, token string, stream bool, cfg *config.Config, clientHeaders ...http.Header) {
	ginHeaders := util.ResolveClientHeaders(r, clientHeaders...)
	applyCodexHeadersWithSIWC(r, auth, codexUseSIWCForRequest(r.Context(), auth, ginHeaders), token, stream, cfg, ginHeaders)
}

// applyModelHeaderOverrides forces models.json config.override_header onto upstream headers.
func applyModelHeaderOverrides(headers http.Header, modelName string) {
	if headers == nil {
		return
	}
	overrides := registry.ModelOverrideHeaders(modelName)
	for key := range overrides {
		if codexSessionHeaderKey(key) {
			// A model session override replaces both spellings from earlier layers.
			clearCodexSessionHeaders(headers)
			break
		}
	}
	for key, value := range overrides {
		headers.Set(key, value)
	}
}

// applyCodexDirectImageHeaders sets Codex upstream headers for direct /images/* calls.
// Downstream client User-Agent values are not forwarded to reduce Cloudflare 1010 blocks.
func applyCodexDirectImageHeaders(r *http.Request, auth *cliproxyauth.Auth, token string, stream bool, cfg *config.Config, clientHeaders ...http.Header) {
	ginHeaders := util.ResolveClientHeaders(r, clientHeaders...).Clone()
	ginHeaders.Del("User-Agent")
	applyCodexHeadersWithSIWC(r, auth, false, token, stream, cfg, ginHeaders)
}

func codexSIWCUserAgent(cfg *config.Config) string {
	agentName := config.DefaultSignInWithChatGPTIdentifier
	if cfg != nil {
		agentName = cfg.Codex.EffectiveSignInWithChatGPTIdentifier()
	}
	return fmt.Sprintf("%s (%s; %s)", agentName, runtime.GOOS, runtime.GOARCH)
}

func applyCodexSIWCRequestBodyRulesDoc(doc *ojson.Doc, inputItems []ojson.Result, req cliproxyexecutor.Request) []ojson.Result {
	helps.SetBoolIfDifferentDoc(doc, "store", false)
	helps.SetBoolIfDifferentDoc(doc, "stream", true)
	return stripCodexSIWCUnsupportedFieldsDoc(doc, inputItems, req)
}

func applyCodexSIWCWebsocketBodyRulesDoc(doc *ojson.Doc, inputItems []ojson.Result, req cliproxyexecutor.Request) {
	helps.SetBoolIfDifferentDoc(doc, "store", false)
	_ = doc.Delete("stream")
	_ = doc.Delete("background")
	stripCodexSIWCUnsupportedFieldsDoc(doc, inputItems, req)
}

func stripCodexSIWCUnsupportedFieldsDoc(doc *ojson.Doc, inputItems []ojson.Result, req cliproxyexecutor.Request) []ojson.Result {
	// SIWC subscriptions reject configuration_update input items, so degrade
	// them to the classic top-level reasoning.effort and accept the cache loss.
	// An explicit model thinking suffix is an operator override: the thinking
	// layer has already resolved it into the top-level effort, so only the
	// unsupported items are removed in that case.
	inputItems = thinking.CollapseConfigurationUpdatesDocWithItems(doc, inputItems, thinking.HasThinkingSuffix(req.Model))
	_ = doc.Delete("prompt_cache_retention")
	_ = doc.Delete("prompt_cache_options")
	_ = doc.Delete("max_completion_tokens")
	_ = doc.Delete("temperature")
	if inst := doc.Get("instructions"); inst.Exists() && strings.TrimSpace(inst.String()) == "" {
		if strings.TrimSpace(ojson.GetBytesNoCopy(req.Payload, "instructions").String()) == "" {
			_ = doc.Delete("instructions")
		}
	}
	return inputItems
}

func ensureCodexUserAgent(headers, client http.Header, configured, fallback string) {
	if strings.TrimSpace(headers.Get("User-Agent")) != "" {
		return
	}
	if value := cmp.Or(configured, strings.TrimSpace(client.Get("User-Agent")), fallback); value != "" {
		headers.Set("User-Agent", value)
	}
}

func applyCodexHeadersWithSIWC(r *http.Request, auth *cliproxyauth.Auth, useSIWC bool, token string, stream bool, cfg *config.Config, ginHeaders http.Header) {
	r.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(token) != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	} else {
		r.Header.Del("Authorization")
	}

	if stream {
		r.Header.Set("Accept", "text/event-stream")
	} else {
		r.Header.Set("Accept", "application/json")
	}
	r.Header.Set("Connection", "Keep-Alive")

	if useSIWC {
		applyCodexSIWCHeaders(r, auth, cfg, ginHeaders)
		if sessionID := r.Header.Get("Session-Id"); sessionID != "" {
			// SIWC uses the legacy spelling on HTTP only.
			clearCodexSessionHeaders(r.Header)
			r.Header["session_id"] = []string{sessionID}
		}
		return
	}

	misc.EnsureHeader(r.Header, ginHeaders, "X-Codex-Beta-Features", "")
	misc.EnsureHeader(r.Header, ginHeaders, codexTurnStateHeader, "")
	misc.EnsureHeader(r.Header, ginHeaders, codexResponsesLiteHeader, "")
	misc.EnsureHeader(r.Header, ginHeaders, "Version", "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-Codex-Turn-Metadata", "")
	if turnMetadata := strings.TrimSpace(r.Header.Get("X-Codex-Turn-Metadata")); turnMetadata != "" {
		r.Header.Set("X-Codex-Turn-Metadata", codexCompatibilityTurnMetadata(turnMetadata))
	}

	misc.EnsureHeader(r.Header, ginHeaders, "X-Codex-Window-Id", "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-Codex-Parent-Thread-Id", "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-Codex-Installation-Id", "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-OpenAI-Subagent", "")
	misc.EnsureHeader(r.Header, ginHeaders, "X-Client-Request-Id", "")
	misc.EnsureHeader(r.Header, ginHeaders, "Thread-Id", "")
	ensureMultiValueHeader(r.Header, ginHeaders, "X-Codex-Exclude")
	ensureMultiValueHeader(r.Header, ginHeaders, "X-Codex-Exclude-Stream-Fields")

	cfgUserAgent, _ := codexHeaderDefaults(cfg, auth)
	ensureCodexUserAgent(r.Header, ginHeaders, cfgUserAgent, codexUserAgent)

	if sessionID := codexSessionHeaderValue(ginHeaders); sessionID != "" {
		setCodexSessionHeader(r.Header, sessionID)
	}

	applyCodexIdentityHeaders(r, auth, cfg, ginHeaders)
	if codexSessionHeaderValue(r.Header) == "" && strings.Contains(r.Header.Get("User-Agent"), "Mac OS") {
		setCodexSessionHeader(r.Header, uuid.NewString())
	}
}

const codexRoutingHintHeader = "X-Codex-Routing-Hint"

// applyCodexRoutingHint sends the routing hint native Codex attaches to every
// ChatGPT-backend Responses request: "model=<slug>" plus ";tier=<service_tier>"
// when the body requests a tier (openai/codex rust-v0.155.0,
// codex-rs/core/src/client.rs build_routing_hint_header). Without it, a
// translated request carries service_tier=priority only in the body. Whether
// the backend needs the header to grant priority is undocumented.
//
// The model is the resolved model written to the upstream body, while the tier
// is read from the final body so payload rules cannot make the hint stale. A
// hint forwarded by a native client names its original model and is replaced.
// Operator configuration keeps precedence: when an auth "header:" rule for the
// hint resolves to a value (static, or a "$Header" reference the request
// carries), that value is sent, and callers apply models.json override_header
// afterwards. A rule that resolves to nothing falls back to the derived hint.
// API-key requests are not touched, matching native Codex, which sends no hint
// to API-key providers.
func codexRoutingServiceTierDoc(doc *ojson.Doc) string {
	if doc == nil || doc.Len() == 0 {
		return ""
	}
	if tier := doc.Get("service_tier"); tier.Type == ojson.String {
		if value := strings.TrimSpace(tier.String()); value != "" {
			return strings.Clone(value)
		}
	}
	return ""
}

func applyCodexRoutingHint(ctx context.Context, headers http.Header, auth *cliproxyauth.Auth, baseModel string, upstreamBody []byte, clientHeaders http.Header) {
	serviceTier := ""
	if tier := ojson.GetBytesNoCopy(upstreamBody, "service_tier"); tier.Type == ojson.String {
		serviceTier = strings.TrimSpace(tier.String())
	}
	applyCodexRoutingHintWithServiceTier(ctx, headers, auth, baseModel, serviceTier, clientHeaders)
}

func applyCodexRoutingHintWithServiceTier(ctx context.Context, headers http.Header, auth *cliproxyauth.Auth, baseModel, serviceTier string, clientHeaders http.Header) {
	if codexAuthUsesAPIKey(auth) || codexUseSIWCForRequest(ctx, auth, clientHeaders) {
		return
	}
	deleteHeaderCaseInsensitive(headers, codexRoutingHintHeader)
	operator := codexOperatorHeaders(ctx, auth, clientHeaders)
	if operatorHint := strings.TrimSpace(operator.Get(codexRoutingHintHeader)); operatorHint != "" {
		headers.Set(codexRoutingHintHeader, operatorHint)
		return
	}
	model := strings.TrimSpace(baseModel)
	if model == "" {
		return
	}
	hint := "model=" + model
	if value := strings.TrimSpace(serviceTier); value != "" {
		hint += ";tier=" + value
	}
	headers.Set(codexRoutingHintHeader, hint)
}

func codexOperatorHeaders(ctx context.Context, auth *cliproxyauth.Auth, clientHeaders http.Header) http.Header {
	if auth == nil || len(auth.Attributes) == 0 {
		return nil
	}
	resolved := (&http.Request{Header: http.Header{}}).WithContext(ctx)
	util.ApplyCustomHeadersFromAttrs(resolved, auth.Attributes, clientHeaders)
	return resolved.Header
}

func codexCloakingEnabled(cfg *config.Config, auth *cliproxyauth.Auth) bool {
	if auth != nil && auth.AuthKind() == cliproxyauth.AuthKindAPIKey {
		cfg = cfg.ForAPIKey()
	}
	if auth != nil && len(auth.Attributes) > 0 {
		if val, ok := auth.Attributes[cliproxyauth.AttributeCodexDisableCloaking]; ok {
			if parsed, errParse := strconv.ParseBool(strings.TrimSpace(val)); errParse == nil {
				return !parsed
			}
		}
	}
	if entry := resolveCodexKeyConfig(cfg, auth); entry != nil && entry.DisableCodexCloaking != nil {
		return !*entry.DisableCodexCloaking
	}
	if cfg != nil && cfg.Codex.DisableCodexCloaking {
		return false
	}
	return true
}

func applyCodexCredentialHeaders(r *http.Request, auth *cliproxyauth.Auth, clientHeaders http.Header) {
	if auth == nil {
		return
	}
	util.ApplyCustomHeadersFromAttrs(r, auth.Attributes, clientHeaders)
	// Cache and client sessions use Session-Id. A credential rule using the
	// legacy spelling replaces that value before transport-specific formatting.
	if sessionID := r.Header.Get("Session_id"); sessionID != "" {
		setCodexSessionHeader(r.Header, sessionID)
	}
}

func applyCodexSIWCHeaders(r *http.Request, auth *cliproxyauth.Auth, cfg *config.Config, clientHeaders http.Header) {
	r.Header.Set("User-Agent", codexSIWCUserAgent(cfg))
	applyCodexCredentialHeaders(r, auth, clientHeaders)
	misc.EnsureHeader(r.Header, nil, "X-Client-Request-Id", r.Header.Get("Session-Id"))
}

func applyCodexIdentityHeaders(r *http.Request, auth *cliproxyauth.Auth, cfg *config.Config, clientHeaders http.Header) {
	isAPIKey := codexAuthUsesAPIKey(auth)
	if originator := strings.TrimSpace(clientHeaders.Get("Originator")); originator != "" {
		r.Header.Set("Originator", originator)
	} else if !isAPIKey {
		r.Header.Set("Originator", codexOriginator)
	}
	if auth != nil && !isAPIKey {
		accountID, _ := auth.Metadata["account_id"].(string)
		if id := strings.TrimSpace(accountID); id != "" {
			r.Header.Set("ChatGPT-Account-ID", id)
		}
	}
	applyCodexCredentialHeaders(r, auth, clientHeaders)
	if cfg != nil && codexCloakingEnabled(cfg, auth) {
		cfgUserAgent, _ := codexHeaderDefaults(cfg, auth)
		r.Header.Set("User-Agent", cmp.Or(cfgUserAgent, codexUserAgent))
		r.Header.Set("Originator", codexOriginator)
	}
}

func applyCodexClientMetadataCompatibilityHeaders(headers http.Header, clientMetadata ojson.Result, clientHeaders, operatorHeaders http.Header) {
	if headers == nil || !clientMetadata.IsObject() {
		return
	}
	setMetadataHeader := func(metadataKey string, headerName string) {
		if headerValueCaseInsensitive(operatorHeaders, headerName) != "" {
			return
		}
		if value := strings.TrimSpace(clientMetadata.Get(metadataKey).String()); value != "" {
			headers.Set(headerName, strings.Clone(value))
		}
	}
	if headerValueCaseInsensitive(operatorHeaders, "X-Codex-Turn-Metadata") == "" {
		if turnMetadata := strings.TrimSpace(clientMetadata.Get("x-codex-turn-metadata").String()); turnMetadata != "" {
			headers.Set("X-Codex-Turn-Metadata", codexCompatibilityTurnMetadata(strings.Clone(turnMetadata)))
		}
	}
	setMetadataHeader("x-codex-window-id", "X-Codex-Window-Id")
	setMetadataHeader("x-codex-parent-thread-id", "X-Codex-Parent-Thread-Id")
	setMetadataHeader("x-openai-subagent", "X-OpenAI-Subagent")
	// Root agents retain their explicit routing session, including fork overrides.
	// Cache keys are independent; child and internal agents use their own identity.
	if codexSessionHeaderValue(operatorHeaders) == "" {
		sessionID := strings.Clone(strings.TrimSpace(clientMetadata.Get("session_id").String()))
		if headers.Get("X-OpenAI-Subagent") == "" {
			if routingSessionID := codexSessionHeaderValue(clientHeaders); routingSessionID != "" {
				sessionID = routingSessionID
			}
		}
		if sessionID != "" {
			setCodexSessionHeader(headers, sessionID)
		}
	}
	if threadID := strings.Clone(strings.TrimSpace(clientMetadata.Get("thread_id").String())); threadID != "" {
		if headerValueCaseInsensitive(operatorHeaders, "Thread-Id") == "" {
			headers.Set("Thread-Id", threadID)
		}
		if headerValueCaseInsensitive(operatorHeaders, "X-Client-Request-Id") == "" {
			headers.Set("X-Client-Request-Id", threadID)
		}
	}
}

func codexCompatibilityTurnMetadata(turnMetadata string) string {
	if !ojson.Get(turnMetadata, "tool_namespaces_info").Exists() {
		return turnMetadata
	}
	doc := ojson.NewDocString(turnMetadata)
	if errDelete := doc.Delete("tool_namespaces_info"); errDelete != nil {
		return turnMetadata
	}
	return doc.String()
}

func applyCodexHTTPClientMetadataHeaders(headers http.Header, clientMetadata ojson.Result, clientHeaders, operatorHeaders http.Header) {
	if !clientMetadata.IsObject() {
		return
	}
	applyCodexClientMetadataCompatibilityHeaders(headers, clientMetadata, clientHeaders, operatorHeaders)
	if headerValueCaseInsensitive(operatorHeaders, codexTurnStateHeader) == "" {
		if turnState := strings.TrimSpace(clientMetadata.Get("x-codex-turn-state").String()); turnState != "" {
			headers.Set(codexTurnStateHeader, strings.Clone(turnState))
		}
	}
	if headerValueCaseInsensitive(operatorHeaders, codexResponsesLiteHeader) == "" {
		if strings.EqualFold(strings.TrimSpace(clientMetadata.Get(codexResponsesLiteMetadataKey).String()), "true") {
			headers.Set(codexResponsesLiteHeader, "true")
		}
	}
}

func finalizeCodexHTTPHeaders(ctx context.Context, headers http.Header, auth *cliproxyauth.Auth, useSIWC bool, doc *ojson.Doc, modelName string, clientHeaders http.Header) {
	if !useSIWC {
		operatorHeaders := codexOperatorHeaders(ctx, auth, clientHeaders)
		applyCodexHTTPClientMetadataHeaders(headers, doc.Get("client_metadata"), clientHeaders, operatorHeaders)
	}
	applyModelHeaderOverrides(headers, modelName)
}

func normalizeCodexInstructionsDoc(doc *ojson.Doc, nativeRequest ...bool) {
	if len(nativeRequest) > 0 && nativeRequest[0] {
		return
	}
	instructions := doc.Get("instructions")
	if !instructions.Exists() || instructions.Type == ojson.Null {
		_ = doc.Set("instructions", "")
	}
}

func isCodexResponsesLiteModel(model string) bool {
	return helps.CodexModelUsesResponsesLite(model)
}

func normalizeCodexResponsesLiteRequestDoc(doc *ojson.Doc, headers http.Header) bool {
	responsesLite := helps.CodexResponsesLiteRequestDoc(doc, headers)
	if responsesLite {
		_ = doc.Delete("instructions")
		helps.SetBoolIfDifferentDoc(doc, "parallel_tool_calls", false)
	}
	return responsesLite
}

var imageGenToolJSON = []byte(`{"type":"image_generation","output_format":"png"}`)
var imageGenToolArrayJSON = []byte(`[{"type":"image_generation","output_format":"png"}]`)
var webSearchToolJSON = []byte(`{"type":"web_search"}`)
var webSearchToolArrayJSON = []byte(`[{"type":"web_search"}]`)

func isCodexWebSearchToolType(toolType string) bool {
	switch strings.TrimSpace(toolType) {
	case "web_search", "web_search_preview", "web_search_preview_2025_03_11":
		return true
	default:
		return false
	}
}

// ensureWebSearchToolForHistoryDoc reconciles replayed web_search_call input items
// with the request's tool declarations so upstream Codex does not fail with
// "response protection is unavailable". Standard Responses requests receive a
// {"type":"web_search"} tool declaration when missing, while Responses Lite
// requests (which omit top-level hosted tools) strip the replayed search items.
func ensureWebSearchToolForHistoryDoc(doc *ojson.Doc, inputItems []ojson.Result, responsesLite bool) []ojson.Result {
	hasWebSearchCall := false
	var fallbackInput ojson.Result
	if inputItems != nil {
		// Match the uncached path's whole-input literal pre-screen before per-item decoding.
		hasLiteral := false
		for _, item := range inputItems {
			if strings.Contains(item.Raw, "web_search_call") {
				hasLiteral = true
				break
			}
		}
		if !hasLiteral {
			return inputItems
		}
		for _, item := range inputItems {
			if strings.TrimSpace(item.Get("type").String()) == "web_search_call" {
				hasWebSearchCall = true
				break
			}
		}
	} else {
		fallbackInput = doc.Get("input")
		if !fallbackInput.IsArray() || !strings.Contains(fallbackInput.Raw, "web_search_call") {
			return nil
		}
		fallbackInput.ForEach(func(_, item ojson.Result) bool {
			if strings.TrimSpace(item.Get("type").String()) == "web_search_call" {
				hasWebSearchCall = true
				return false
			}
			return true
		})
	}
	if !hasWebSearchCall {
		return inputItems
	}

	tools := doc.Get("tools")
	if tools.IsArray() {
		for _, t := range tools.Array() {
			if isCodexWebSearchToolType(t.Get("type").String()) {
				return inputItems
			}
		}
	}

	if responsesLite {
		if inputItems == nil {
			inputItems = fallbackInput.Array()
		}
		for idx := len(inputItems) - 1; idx >= 0; idx-- {
			if strings.TrimSpace(inputItems[idx].Get("type").String()) == "web_search_call" {
				if errDel := doc.Delete("input." + strconv.Itoa(idx)); errDel != nil {
					return nil
				}
				inputItems = append(inputItems[:idx], inputItems[idx+1:]...)
			}
		}
	} else if tools.IsArray() {
		_ = doc.SetRawBytes("tools.-1", webSearchToolJSON)
	} else {
		_ = doc.SetRawBytes("tools", webSearchToolArrayJSON)
	}
	return inputItems
}

func isCodexFreePlanAuth(auth *cliproxyauth.Auth) bool {
	if auth == nil || auth.Attributes == nil {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(auth.Attributes["plan_type"]), "free")
}

func isImageGenerationFunctionTool(tool ojson.Result) bool {
	switch tool.Get("type").String() {
	case "function":
		return tool.Get("name").String() == "image_gen.imagegen"
	case "namespace":
		if tool.Get("name").String() != "image_gen" {
			return false
		}
		tools := tool.Get("tools")
		if !tools.IsArray() {
			return false
		}
		for _, nestedTool := range tools.Array() {
			if nestedTool.Get("type").String() == "function" && nestedTool.Get("name").String() == "imagegen" {
				return true
			}
		}
	}
	return false
}

func ensureImageGenerationTool(body []byte, baseModel string, auth *cliproxyauth.Auth, headers http.Header) []byte {
	doc := ojson.NewDoc(body)
	if !ensureImageGenerationToolDoc(doc, baseModel, auth, headers) {
		return body
	}
	return doc.Bytes()
}

func codexRequestHasReasoningForHostedImageDoc(doc *ojson.Doc, model string) bool {
	return helps.CodexRequestHasReasoningForHostedImageDoc(doc, model)
}

func isCodexResponsesLiteRequestForAuthDoc(doc *ojson.Doc, modelName string, auth *cliproxyauth.Auth, headers http.Header) bool {
	return helps.CodexResponsesLiteRequestForAuthDoc(doc, modelName, auth, headers)
}

func codexToolsAlreadyContainImageGenDoc(doc *ojson.Doc) bool {
	if doc == nil {
		return false
	}
	tools := doc.Get("tools")
	if !tools.Exists() || !tools.IsArray() {
		return false
	}
	for _, t := range tools.Array() {
		if t.Get("type").String() == "image_generation" || isImageGenerationFunctionTool(t) {
			return true
		}
	}
	return false
}

func appendImageGenerationToolDoc(doc *ojson.Doc) bool {
	if doc == nil {
		return false
	}
	tools := doc.Get("tools")
	if !tools.Exists() || !tools.IsArray() {
		return doc.SetRawBytes("tools", imageGenToolArrayJSON) == nil
	}
	return doc.SetRawBytes("tools.-1", imageGenToolJSON) == nil
}

func ensureImageGenerationToolDoc(doc *ojson.Doc, baseModel string, auth *cliproxyauth.Auth, headers http.Header) bool {
	return ensureImageGenerationToolDocWithItems(doc, nil, baseModel, auth, headers)
}

func ensureImageGenerationToolDocWithItems(doc *ojson.Doc, inputItems []ojson.Result, baseModel string, auth *cliproxyauth.Auth, headers http.Header) bool {
	if doc == nil || isCodexFreePlanAuth(auth) || codexToolsAlreadyContainImageGenDoc(doc) {
		return false
	}
	modelName := strings.TrimSpace(thinking.ParseSuffix(baseModel).ModelName)
	docModelName := strings.TrimSpace(thinking.ParseSuffix(doc.Get("model").String()).ModelName)
	if modelName == "" {
		modelName = docModelName
	}
	if helps.CodexModelSkipsAutoImageGeneration(modelName) || (docModelName != "" && docModelName != modelName && helps.CodexModelSkipsAutoImageGeneration(docModelName)) {
		return false
	}
	if isCodexResponsesLiteRequestForAuthDoc(doc, modelName, auth, headers) {
		return false
	}
	if isCodexResponsesLiteModel(modelName) && helps.CodexRequestHasReasoningForHostedImageDocWithItems(doc, inputItems, baseModel) {
		return false
	}
	return appendImageGenerationToolDoc(doc)
}

func resolveCodexGPTImage2BaseModel(cfg *config.Config) string {
	if cfg == nil {
		return codexOpenAIImagesMainModel
	}
	model := strings.TrimSpace(cfg.GPTImage2BaseModel)
	if model == "" {
		return codexOpenAIImagesMainModel
	}
	if !strings.HasPrefix(strings.ToLower(model), "gpt-") || isCodexResponsesLiteModel(model) {
		return codexOpenAIImagesMainModel
	}
	return model
}

// normalizeCodexImageGenerationToolsDoc strips parameters rejected by the
// hosted image_generation tool on Codex /responses (which binds to
// gpt-image-2-codex and rejects the complexity parameter).
func normalizeCodexImageGenerationToolsDoc(doc *ojson.Doc) bool {
	_, changed := normalizeCodexImageGenerationToolsDocWithItems(doc, nil)
	return changed
}

func normalizeCodexImageGenerationToolsDocWithItems(doc *ojson.Doc, inputItems []ojson.Result) ([]ojson.Result, bool) {
	if doc == nil {
		return inputItems, false
	}
	changed := false
	stripAtPath := func(toolsPath string) bool {
		tools := doc.Get(toolsPath)
		if !tools.IsArray() {
			return false
		}
		localChanged := false
		for idx, tool := range tools.Array() {
			if strings.TrimSpace(tool.Get("type").String()) != "image_generation" {
				continue
			}
			if tool.Get("complexity").Exists() {
				if doc.Delete(fmt.Sprintf("%s.%d.complexity", toolsPath, idx)) == nil {
					changed = true
					localChanged = true
				}
			}
		}
		return localChanged
	}
	stripAtPath("tools")
	if inputItems != nil {
		for idx, item := range inputItems {
			if !strings.Contains(item.Raw, "additional_tools") && !strings.Contains(item.Raw, "\\u") {
				continue
			}
			if strings.TrimSpace(item.Get("type").String()) != "additional_tools" {
				continue
			}
			if stripAtPath(fmt.Sprintf("input.%d.tools", idx)) {
				inputItems[idx] = doc.Get("input." + strconv.Itoa(idx))
			}
		}
		return inputItems, changed
	}
	input := doc.Get("input")
	if input.IsArray() && (strings.Contains(input.Raw, "additional_tools") || strings.Contains(input.Raw, "\\u")) {
		items := input.Array()
		inputMutated := false
		for idx, item := range items {
			if strings.TrimSpace(item.Get("type").String()) != "additional_tools" {
				continue
			}
			if stripAtPath(fmt.Sprintf("input.%d.tools", idx)) {
				items[idx] = doc.Get("input." + strconv.Itoa(idx))
				inputMutated = true
			}
		}
		if inputMutated {
			return items, changed
		}
	}
	return nil, changed
}

func normalizeCodexParallelToolCallsForToolsDoc(doc *ojson.Doc) {
	if !doc.Get("parallel_tool_calls").Exists() {
		return
	}
	// Inspect the first tool directly. A tools.# query serializes the entire document.
	tools := doc.Get("tools")
	if tools.IsArray() && tools.Get("0").Exists() {
		return
	}
	_ = doc.Delete("parallel_tool_calls")
}

func publishCodexImageToolUsageWithOutputItems(ctx context.Context, reporter *helps.UsageReporter, body []byte, completedData []byte, itemsByIndex map[int64][]byte, fallback [][]byte) {
	detail, ok := helps.ParseCodexImageToolUsageWithOutputItems(body, completedData, itemsByIndex, fallback)
	if !ok {
		return
	}
	reporter.EnsurePublished(ctx)
	reporter.PublishAdditionalModel(ctx, codexImageGenerationToolModel(body), detail)
}

func codexImageGenerationToolModel(body []byte) string {
	return codexImageGenerationToolModelFromTools(ojson.GetBytesNoCopy(body, "tools"))
}

func codexImageGenerationToolModelDoc(doc *ojson.Doc) string {
	if doc == nil || doc.Len() == 0 {
		return codexDefaultImageToolModel
	}
	return codexImageGenerationToolModelFromTools(doc.Get("tools"))
}

func codexImageGenerationToolModelFromTools(tools ojson.Result) string {
	if tools.IsArray() {
		for _, tool := range tools.Array() {
			if tool.Get("type").String() != "image_generation" {
				continue
			}
			if model := strings.TrimSpace(tool.Get("model").String()); model != "" {
				return strings.Clone(model)
			}
			break
		}
	}
	return codexDefaultImageToolModel
}
