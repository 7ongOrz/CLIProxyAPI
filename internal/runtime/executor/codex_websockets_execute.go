package executor

import (
	"context"
	"net/http"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func (e *CodexWebsocketsExecutor) Execute(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (resp cliproxyexecutor.Response, err error) {
	ctx = e.withCodexExtraUserAgents(ctx)
	ctx = helps.EnsureSessionContext(ctx, opts, req.Payload)
	ctx = helps.WithCodexCommentaryPolicy(ctx, e.cfg)
	if opts.Alt == "responses/compact" {
		return e.CodexExecutor.executeCompact(ctx, auth, req, opts)
	}

	baseModel := thinking.ParseSuffix(req.Model).ModelName
	isCompat, errExpand := e.expandCodexResponsesCompaction(ctx, auth, &req, &opts, baseModel)
	if errExpand != nil {
		return resp, compactionExpandError(errExpand)
	}
	if e.shouldCompactCompatResponsesTrigger(isCompat, req, opts) {
		return e.CodexExecutor.executeCodexResponsesCompaction(ctx, auth, req, opts)
	}
	if errPrev := rejectSyntheticCompactionPreviousResponseID(ctx, req.Payload); errPrev != nil {
		return resp, errPrev
	}
	apiKey, baseURL := codexCredsForRequest(ctx, auth, opts.Headers)
	if errSIWC := ensureCodexSIWCCredentialsForRequest(ctx, auth, apiKey, opts.Headers); errSIWC != nil {
		return resp, errSIWC
	}
	useSIWC := codexUseSIWCForRequest(ctx, auth, opts.Headers)
	if baseURL == "" {
		if useSIWC {
			baseURL = defaultOpenAISIWCBaseURL
		} else {
			baseURL = "https://chatgpt.com/backend-api/codex"
		}
	}

	reporter := helps.NewExecutorUsageReporter(ctx, e, baseModel, auth)
	reportWebsocketFailure := true
	defer func() {
		if reportWebsocketFailure {
			reporter.TrackFailure(ctx, &err)
		}
	}()

	from := opts.SourceFormat
	responseFormat := cliproxyexecutor.ResponseFormatOrSource(opts)
	nativeRequest := helps.IsNativeCodexRequest(req.Payload, opts)
	to := sdktranslator.FromString("codex")
	originalPayload := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayload = opts.OriginalRequest
	}
	translateOriginal, useDocForOriginalTools := prepareCodexOriginalPayloadMode(e.cfg, "codex-websockets", baseModel, to.String(), originalPayload, req.Payload, req, opts, auth, !useSIWC)
	var translateOriginalPayload []byte
	if translateOriginal {
		translateOriginalPayload = originalPayload
	}
	targetModel := resolveResponsesSignatureTargetModel(baseModel, req, opts)
	originalTranslated, doc, inputItems, updatesChanged, err := translateCodexRequestPairDocWithUpdateIntentContext(ctx, from, to, targetModel, translateOriginalPayload, req.Payload, false, isCompat)
	if err != nil {
		return resp, err
	}
	if translateOriginal {
		originalTranslated = helps.SetStringIfDifferent(originalTranslated, "model", baseModel)
	}
	if shouldPreserveFullCodexOpenAIInclude(ctx, auth, baseURL, opts.Headers) {
		if translateOriginal {
			originalTranslated = helps.PreserveCodexOpenAIResponsesInclude(originalTranslated, originalPayload, from)
		}
		helps.PreserveCodexOpenAIResponsesIncludeDoc(doc, req.Payload, from)
	}
	if shouldNormalizeCodexInputAudioToDataURL(ctx, auth, baseURL, opts.Headers) {
		if translateOriginal {
			originalTranslated = helps.NormalizeCodexInputAudio(originalTranslated)
		}
		inputItems, _ = helps.NormalizeCodexInputAudioDocWithItems(doc, inputItems)
	}
	normalizeCodexOutputBudgetDoc(doc)
	helps.SetStringIfDifferentDoc(doc, "model", baseModel)

	persistent, inputItems, err := helps.ApplyCodexRequestThinkingDocWithItemsContext(ctx, doc, inputItems, req, opts, to, codexTargetsChatGPTBackend(ctx, auth, baseURL, opts.Headers), updatesChanged)
	if err != nil {
		return resp, err
	}

	var originalDoc *ojson.Doc
	if useDocForOriginalTools {
		originalDoc = doc
	}
	ctx = helps.WithPayloadFinalizer(ctx, helps.NewPayloadFinalizerWithOriginalDoc(e.cfg, "codex-websockets", baseModel, to.String(), "", originalTranslated, originalDoc, req, opts, auth))
	helps.SetStringIfDifferentDoc(doc, "model", baseModel)
	helps.SetBoolIfDifferentDoc(doc, "stream", true)
	if !cliproxyexecutor.DownstreamWebsocket(ctx) && codexHTTPToWebsocketsEnabled(auth) {
		normalizeCodexHTTPOptionsDoc(doc, false)
	} else {
		_ = doc.Delete("prompt_cache_retention")
		_ = doc.Delete("safety_identifier")
	}
	responsesLite := normalizeCodexResponsesLiteRequestDoc(doc, opts.Headers)
	inputItems = ensureWebSearchToolForHistoryDoc(doc, inputItems, responsesLite)
	if !useSIWC {
		if !responsesLite {
			normalizeCodexInstructionsDoc(doc, nativeRequest)
		}
		if helps.ResolveCodexDisableImageGenerationMode(e.cfg, auth) == config.DisableImageGenerationOff {
			checkModel := req.Model
			if strings.TrimSpace(checkModel) == "" {
				checkModel = baseModel
			}
			ensureImageGenerationToolDocWithItems(doc, inputItems, checkModel, auth, opts.Headers)
			if !codexAuthUsesAPIKey(auth) {
				inputItems, _ = normalizeCodexImageGenerationToolsDocWithItems(doc, inputItems)
			}
		}
	}
	helps.NormalizeCodexToolSchemasDoc(doc)
	multiAgentV2Conflict := helps.HasCodexMultiAgentV2NamespaceConflictDocWithItems(doc, inputItems)
	inputItems, optimizeMultiAgentV2 := helps.OptimizeCodexMultiAgentV2RequestForAuthDocWithItems(doc, inputItems, ctx, opts.Headers, e.cfg, auth, isCompat)
	replayScope, replayChanged, errReplay := applyCodexReasoningReplayCacheRequiredDocWithItems(ctx, from, req, opts, doc, inputItems)
	if errReplay != nil {
		return resp, errReplay
	}
	if replayChanged {
		inputItems = nil
	}
	replayScope.persistent = persistent
	inputItems, _ = sanitizeOpenAIResponsesReasoningEncryptedContentWithCompatModelAndBaseURLItemsDocWithItems(ctx, "codex websockets executor", doc, inputItems, isCompat, targetModel, baseURL)

	httpURL := strings.TrimSuffix(baseURL, "/") + "/responses"
	wsURL, err := buildCodexResponsesWebsocketURL(httpURL)
	if err != nil {
		return resp, err
	}

	wsHeaders, errPromptCache := applyCodexPromptCacheHeadersWithContextDoc(ctx, from, req, doc, opts.Headers)
	if errPromptCache != nil {
		return resp, errPromptCache
	}
	var idsChanged bool
	if inputItems != nil {
		idsChanged = helps.SanitizeCodexInputItemIDsDocWithItems(doc, inputItems)
	} else {
		idsChanged = helps.SanitizeCodexInputItemIDsDoc(doc)
	}
	if idsChanged {
		inputItems = nil
	}
	if useSIWC {
		applyCodexSIWCWebsocketBodyRulesDoc(doc, inputItems, req)
	}
	sess, releaseTurn := e.acquireRequestSession(opts)
	defer func() { releaseTurn(err) }()

	sessionInstructions, errSession := e.prepareSessionPayload(ctx, doc, auth, req, opts, sess, wsURL, useSIWC)
	if errSession != nil {
		return resp, errSession
	}
	if err = persistent.Apply(ctx, doc, req, opts, false); err != nil {
		return resp, err
	}
	helps.FinalizePayloadDoc(ctx, doc)
	body := doc.Bytes()
	if errMarker := helps.ValidateCodexSessionInstructionMarker(body, from); errMarker != nil {
		return resp, errMarker
	}
	if errFinal := sessionInstructions.CheckFinal(body); errFinal != nil {
		return resp, errFinal
	}
	upstreamModel := strings.TrimSpace(doc.Get("model").String())
	if upstreamModel != "" && upstreamModel != baseModel {
		reporter.SetUpstreamModel(upstreamModel)
	}
	reporter.SetCodexWebsocketMetadata(body)
	wsHeaders = applyCodexWebsocketHeaders(ctx, wsHeaders, auth, apiKey, e.cfg, nativeRequest, opts.Headers)
	applyCodexRoutingHint(ctx, wsHeaders, auth, upstreamModel, body, opts.Headers)
	clientHeaders := util.ResolveClientHeaders((&http.Request{}).WithContext(ctx), opts.Headers)
	finalizeCodexWebsocketHeaders(ctx, wsHeaders, auth, useSIWC, body, upstreamModel, clientHeaders)
	if errValidate := helps.ValidateCodexHostedImageGenerationDoc(ojson.NewDoc(body), wsHeaders, e.cfg, !useSIWC && !codexAuthUsesAPIKey(auth)); errValidate != nil {
		return resp, errValidate
	}

	var authID, authLabel, authType, authValue string
	if auth != nil {
		authID = auth.ID
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}

	wsReqBody := frameCodexWebsocketRequestBody(body)
	hasPreviousResponse := codexWebsocketRequestNeedsTranscriptReplayOnReset(wsReqBody)
	wsReqLog := helps.UpstreamRequestLog{
		URL:       wsURL,
		Method:    "WEBSOCKET",
		Headers:   wsHeaders.Clone(),
		Body:      sessionInstructions.LogBody(wsReqBody),
		Provider:  e.Identifier(),
		AuthID:    authID,
		AuthLabel: authLabel,
		AuthType:  authType,
		AuthValue: authValue,
	}
	helps.RecordAPIWebsocketRequest(ctx, e.cfg, wsReqLog)

	var conn *websocket.Conn
	var closer *websocketConnectionCloser
	var respHS *http.Response
	var upstreamCreated bool
	var errDial error
	dialCtx := ctx
	downstreamWebsocket := cliproxyexecutor.DownstreamWebsocket(ctx)
	transportDropMode := wsDropNotifyDownstream
	if downstreamWebsocket {
		transportDropMode = wsDropQuiet
	}
	requiresConnection := cliproxyexecutor.RequiredUpstreamWebsocket(ctx) || sessionInstructions.ConnectionBound()
	if requiresConnection {
		conn, closer = existingWebsocketSessionConn(sess, authID, wsURL, executionProxyURL(ctx, sess.effectiveConfig(authID, e.cfg), auth), useSIWC)
		if conn == nil {
			return resp, codexMissingRequiredWebsocketError(sessionInstructions)
		}
	} else {
		dialCtx = cliproxyexecutor.WithUpstreamAttemptTracker(ctx)
		conn, closer, respHS, upstreamCreated, errDial = e.ensureUpstreamConn(dialCtx, auth, sess, authID, wsURL, wsHeaders, useSIWC)
	}
	if errDial != nil {
		bodyErr := recordWebsocketDialFailure(ctx, e.cfg, wsReqLog, respHS, errDial)
		if canFallbackToCodexHTTP(respHS, opts.ExecutionLifecycle, downstreamWebsocket) {
			reportWebsocketFailure = false
			releaseTurn(errDial)
			return e.executeExpandedHTTP(ctx, auth, req, opts, baseModel, isCompat, nil)
		}
		return resp, e.codexWebsocketDialError(ctx, dialCtx, reporter, wsURL, respHS, bodyErr, errDial)
	}
	if errConn := sessionInstructions.OnConnection(conn); errConn != nil {
		return resp, errConn
	}
	if errBind := sess.bindExecutionLifecycle(opts.ExecutionLifecycle, conn, closer); errBind != nil {
		return resp, errBind
	}
	recordAPIWebsocketHandshake(ctx, e.cfg, respHS)
	reporter.StartResponseTTFT()
	if downstreamWebsocket && !sess.ephemeral && upstreamCreated && hasPreviousResponse {
		errReplay := &cliproxyexecutor.WebsocketTranscriptReplayError{Reason: "upstream_recreated"}
		helps.RecordAPIWebsocketError(ctx, e.cfg, "replay_required", errReplay)
		return resp, errReplay
	}
	if sess.ephemeral {
		defer func() {
			reason := "completed"
			if err != nil {
				reason = "error"
			}
			sess.close("codex", reason)
		}()
	}

	upstreamHeaders := sess.takeHandshakeHeaders(conn)
	readCh := sess.activateCodex(conn)
	defer func() {
		sess.clearActive(conn, readCh)
	}()
	restoreMultiAgentV2 := !multiAgentV2Conflict && (optimizeMultiAgentV2 || sess.isMultiAgentV2Optimized(conn))

	effortUpdate := sess.inheritEffort(reporter, body)
	sessionReceipt := sess.sessionInstructions.Sent(conn, sessionInstructions)
	cliproxyexecutor.MarkUpstreamAttempt(ctx)
	reporter.Upstream.ObserveWebsocket(wsURL)
	if errSend := writeCodexWebsocketRequest(ctx, sess, conn, closer, wsReqBody); errSend != nil {
		errSend = mapCodexWebsocketWriteError(sess, conn, errSend)
		helps.RecordAPIWebsocketError(ctx, e.cfg, "send", errSend)
		if sess.ephemeral {
			sess.dropUpstreamConn(e.Identifier(), conn, "send_error", errSend, wsDropNotifyDownstream)
			return resp, errSend
		}
		if !shouldRetryCodexWebsocketSend(errSend) {
			mode := wsDropNotifyDownstream
			if requiresConnection {
				mode = wsDropQuiet
			}
			sess.dropUpstreamConn(e.Identifier(), conn, "send_error", errSend, mode)
			return resp, errSend
		}
		sess.dropUpstreamConn(e.Identifier(), conn, "send_error", errSend, wsDropForRecovery)
		if requiresConnection {
			return resp, codexMissingRequiredWebsocketError(sessionInstructions)
		}
		sess.clearActive(conn, readCh)
		if hasPreviousResponse {
			errReplay := &cliproxyexecutor.WebsocketTranscriptReplayError{Reason: "send_error", Cause: errSend}
			helps.RecordAPIWebsocketError(ctx, e.cfg, "replay_required", errReplay)
			return resp, errReplay
		}

		// Retry a standalone request once on a fresh connection.
		connRetry, closerRetry, respHSRetry, _, errDialRetry := e.ensureUpstreamConn(ctx, auth, sess, authID, wsURL, wsHeaders, useSIWC)
		if errDialRetry != nil {
			bodyErrRetry := recordWebsocketDialRetryFailure(ctx, e.cfg, wsReqLog, respHSRetry, errDialRetry)
			if respHSRetry != nil && respHSRetry.StatusCode > 0 {
				errDialRetry = newCodexStatusErrWithHeadersAndCooling(respHSRetry.StatusCode, respHSRetry.Header, bodyErrRetry, e.modelLevelCooling())
			}
			return resp, errDialRetry
		}
		conn = connRetry
		closer = closerRetry
		if errBind := sess.bindExecutionLifecycle(opts.ExecutionLifecycle, conn, closer); errBind != nil {
			return resp, errBind
		}
		upstreamHeaders = sess.takeHandshakeHeaders(conn)
		readCh = sess.activateCodex(conn)
		restoreMultiAgentV2 = !multiAgentV2Conflict && (optimizeMultiAgentV2 || sess.isMultiAgentV2Optimized(conn))
		helps.RecordAPIWebsocketRequest(ctx, e.cfg, wsReqLog)
		recordAPIWebsocketHandshake(ctx, e.cfg, respHSRetry)
		reporter.StartResponseTTFT()
		sessionReceipt = sess.sessionInstructions.Sent(conn, sessionInstructions)
		cliproxyexecutor.MarkUpstreamAttempt(ctx)
		if errSendRetry := writeCodexWebsocketMessage(sess, conn, wsReqBody); errSendRetry != nil {
			errSendRetry = mapCodexWebsocketWriteError(sess, conn, errSendRetry)
			sess.dropUpstreamConn(e.Identifier(), conn, "send_error", errSendRetry, transportDropMode)
			helps.RecordAPIWebsocketError(ctx, e.cfg, "send_retry", errSendRetry)
			return resp, errSendRetry
		}
	}

	if !downstreamWebsocket {
		stripWebsocketUpgradeResponseHeaders(upstreamHeaders)
	}
	if optimizeMultiAgentV2 || multiAgentV2Conflict {
		sess.setMultiAgentV2Optimized(conn, optimizeMultiAgentV2 && !multiAgentV2Conflict)
	}

	replayableRead := downstreamWebsocket || hasPreviousResponse
	outputItemsByIndex := make(map[int64][]byte)
	var outputItemsFallback [][]byte
	sawOutputDelta := false
	for {
		payload, errRead := e.readTurnPayload(ctx, sess, conn, readCh, replayableRead, &sessionInstructions)
		if errRead != nil {
			return resp, errRead
		}
		if len(payload) == 0 {
			continue
		}
		observeCodexTokenEvent(reporter, payload)
		helps.AppendCodexAPIWebsocketResponse(ctx, e.cfg, payload)
		helps.EmitWebSocketResponseEvent(ctx, opts, auth, e.Identifier(), req.Model, payload)
		payload = helps.RestoreCodexMultiAgentV2Response(payload, restoreMultiAgentV2)

		if failure, ok := parseCodexWebsocketTerminalFailure(payload, e.modelLevelCooling()); ok {
			turnErr, reason, mode := failure.resolveTurn(ctx, payload, wsDropNotifyDownstream)
			sess.dropUpstreamConn(e.Identifier(), conn, reason, turnErr, mode)
			if errClearReplay := failure.clearInvalidReasoningReplay(ctx, replayScope); errClearReplay != nil {
				return resp, errClearReplay
			}
			helps.RecordAPIWebsocketError(ctx, e.cfg, failure.reason, turnErr)
			reporter.PublishFailure(ctx, turnErr)
			return resp, turnErr
		}

		sessionReceipt.Observe(payload)
		payload = normalizeCodexWebsocketCompletion(payload)
		eventType := ojson.GetBytesNoCopy(payload, "type").String()
		sawOutputDelta = sawOutputDelta || helps.HasMeaningfulCodexOutputDelta(payload)
		switch eventType {
		case "response.output_item.done":
			collectCodexOutputItemDone(payload, outputItemsByIndex, &outputItemsFallback)
		case "response.completed", "response.done", "response.incomplete":
			if helps.IsCodexEmptyStreamFailure(responseFormat, payload, len(outputItemsByIndex)+len(outputItemsFallback), sawOutputDelta) {
				sess.dropUpstreamConn(e.Identifier(), conn, "terminal_empty_incomplete", nil, transportDropMode)
				streamErr := newCodexEmptyIncompleteStreamError()
				helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
				reporter.PublishFailure(ctx, streamErr)
				return resp, streamErr
			}
			sess.rememberEffort(payload, effortUpdate)
			payload = patchCodexCompletedOutput(payload, outputItemsByIndex, outputItemsFallback)
			if eventType != "response.incomplete" {
				cacheCodexReasoningReplayFromCompleted(replayScope, payload)
			}
			if detail, ok := helps.ParseCodexUsageWithOutputItems(payload, outputItemsByIndex, outputItemsFallback); ok {
				reporter.Publish(ctx, detail)
			} else {
				reporter.EnsurePublished(ctx)
			}
			publishCodexImageToolUsageWithOutputItems(ctx, reporter, body, payload, outputItemsByIndex, outputItemsFallback)
			var param any
			out := sdktranslator.TranslateNonStream(ctx, to, responseFormat, req.Model, originalPayload, body, payload, &param)
			if responseFormat == sdktranslator.FormatOpenAIResponse {
				out = helps.EnsureResponsesUsageDetails(out)
			}
			resp = cliproxyexecutor.Response{Payload: out, Incomplete: eventType == "response.incomplete", Headers: upstreamHeaders}
			return resp, nil
		}
	}
}
