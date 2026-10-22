package executor

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	log "github.com/sirupsen/logrus"
)

func (e *CodexWebsocketsExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	authID := ""
	if auth != nil {
		authID = auth.ID
	}
	log.Debugf("Executing Codex Websockets stream request with auth ID: %s, model: %s", authID, req.Model)
	ctx = e.withCodexExtraUserAgents(ctx)
	ctx = helps.EnsureSessionContext(ctx, opts, req.Payload)
	ctx = helps.WithCodexCommentaryPolicy(ctx, e.cfg)
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: http.StatusBadRequest, msg: "streaming not supported for /responses/compact"}
	}

	baseModel := thinking.ParseSuffix(req.Model).ModelName
	isCompat, errExpand := e.expandCodexResponsesCompaction(ctx, auth, &req, &opts, baseModel)
	if errExpand != nil {
		return nil, compactionExpandError(errExpand)
	}
	if e.shouldCompactCompatResponsesTrigger(isCompat, req, opts) {
		executionSessionID := executionSessionIDFromOptions(opts)
		var sess *codexWebsocketSession
		if executionSessionID != "" {
			sess = e.getOrCreateSession(executionSessionID)
			sess.reqMu.Lock()
			defer sess.reqMu.Unlock()
		}
		res, errCompact := e.CodexExecutor.executeCodexResponsesCompactionStream(ctx, auth, req, opts)
		if errCompact == nil && sess != nil {
			sess.connMu.Lock()
			existingConn := sess.conn
			sess.connMu.Unlock()
			if existingConn != nil {
				sess.dropUpstreamConn(e.Identifier(), existingConn, "local_compaction", nil, wsDropQuiet)
			}
		}
		return res, errCompact
	}

	reporter := helps.NewExecutorUsageReporter(ctx, e, baseModel, auth)
	reportWebsocketFailure := true
	defer func() {
		if reportWebsocketFailure {
			reporter.TrackFailure(ctx, &err)
		}
	}()

	sess, releaseTurn := e.acquireRequestSession(opts)
	downstreamWebsocket := cliproxyexecutor.DownstreamWebsocket(ctx)
	streamDropMode := wsDropNotifyDownstream
	if downstreamWebsocket {
		// The handler delivers the terminal frame on the existing socket.
		streamDropMode = wsDropQuiet
	}

	prepared, err := e.buildCodexWebsocketStream(ctx, auth, req, opts, sess, baseModel, isCompat)
	if err != nil {
		releaseTurn(err)
		return nil, err
	}
	if prepared.upstreamModel != "" && prepared.upstreamModel != baseModel {
		reporter.SetUpstreamModel(prepared.upstreamModel)
	}
	from := prepared.from
	responseFormat := prepared.responseFormat
	to := prepared.to
	preserveNativeOutput := prepared.preserveNativeOutput
	originalPayload := prepared.originalPayload
	clientBody := prepared.clientBody
	wsURL := prepared.wsURL
	wsHeaders := prepared.wsHeaders
	useSIWC := prepared.useSIWC
	replayScope := prepared.replayScope
	optimizeMultiAgentV2 := prepared.optimizeMultiAgentV2
	multiAgentV2Conflict := prepared.multiAgentV2Conflict
	reporter.SetCodexWebsocketMetadata(clientBody)

	var authLabel, authType, authValue string
	if auth != nil {
		authLabel = auth.Label
		authType, authValue = auth.AccountInfo()
	}

	wsReqBody := frameCodexWebsocketRequestBody(clientBody)
	hasPreviousResponse := codexWebsocketRequestNeedsTranscriptReplayOnReset(wsReqBody)
	wsReqLog := helps.UpstreamRequestLog{
		URL:       wsURL,
		Method:    "WEBSOCKET",
		Headers:   wsHeaders.Clone(),
		Body:      prepared.sessionInstructions.LogBody(wsReqBody),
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
	requiresConnection := cliproxyexecutor.RequiredUpstreamWebsocket(ctx) || prepared.sessionInstructions.ConnectionBound()
	if requiresConnection {
		conn, closer = existingWebsocketSessionConn(sess, authID, wsURL, executionProxyURL(ctx, sess.effectiveConfig(authID, e.cfg), auth), useSIWC)
		if conn == nil {
			errMissing := codexMissingRequiredWebsocketError(prepared.sessionInstructions)
			releaseTurn(errMissing)
			return nil, errMissing
		}
	} else {
		dialCtx = cliproxyexecutor.WithUpstreamAttemptTracker(ctx)
		conn, closer, respHS, upstreamCreated, errDial = e.ensureUpstreamConn(dialCtx, auth, sess, authID, wsURL, wsHeaders, useSIWC)
	}
	if errDial != nil {
		bodyErr := recordWebsocketDialFailure(ctx, e.cfg, wsReqLog, respHS, errDial)
		releaseTurn(errDial)
		if canFallbackToCodexHTTP(respHS, opts.ExecutionLifecycle, downstreamWebsocket) {
			reportWebsocketFailure = false
			return e.executeExpandedHTTPStream(ctx, auth, req, opts, baseModel, isCompat)
		}
		return nil, e.codexWebsocketDialError(ctx, dialCtx, reporter, wsURL, respHS, bodyErr, errDial)
	}
	if errConn := prepared.sessionInstructions.OnConnection(conn); errConn != nil {
		releaseTurn(errConn)
		return nil, errConn
	}
	if errBind := sess.bindExecutionLifecycle(opts.ExecutionLifecycle, conn, closer); errBind != nil {
		releaseTurn(errBind)
		return nil, errBind
	}
	recordAPIWebsocketHandshake(ctx, e.cfg, respHS)
	reporter.StartResponseTTFT()
	if downstreamWebsocket && !sess.ephemeral && upstreamCreated && hasPreviousResponse {
		errReplay := &cliproxyexecutor.WebsocketTranscriptReplayError{Reason: "upstream_recreated"}
		helps.RecordAPIWebsocketError(ctx, e.cfg, "replay_required", errReplay)
		releaseTurn(errReplay)
		return nil, errReplay
	}

	upstreamHeaders := sess.takeHandshakeHeaders(conn)
	readCh := sess.activateCodex(conn)
	restoreMultiAgentV2 := !multiAgentV2Conflict && (optimizeMultiAgentV2 || sess.isMultiAgentV2Optimized(conn))

	effortUpdate := sess.inheritEffort(reporter, clientBody)
	prepared.sessionReceipt = sess.sessionInstructions.Sent(conn, prepared.sessionInstructions)
	cliproxyexecutor.MarkUpstreamAttempt(ctx)
	reporter.Upstream.ObserveWebsocket(wsURL)
	if errSend := writeCodexWebsocketRequest(ctx, sess, conn, closer, wsReqBody); errSend != nil {
		errSend = mapCodexWebsocketWriteError(sess, conn, errSend)
		helps.RecordAPIWebsocketError(ctx, e.cfg, "send", errSend)
		if sess.ephemeral {
			sess.dropUpstreamConn(e.Identifier(), conn, "send_error", errSend, wsDropNotifyDownstream)
			sess.clearActive(conn, readCh)
			sess.close("codex", "send_error")
			return nil, errSend
		}
		if !shouldRetryCodexWebsocketSend(errSend) {
			mode := wsDropNotifyDownstream
			if requiresConnection {
				mode = wsDropQuiet
			}
			sess.dropUpstreamConn(e.Identifier(), conn, "send_error", errSend, mode)
			sess.clearActive(conn, readCh)
			releaseTurn(errSend)
			return nil, errSend
		}
		sess.dropUpstreamConn(e.Identifier(), conn, "send_error", errSend, wsDropForRecovery)
		sess.clearActive(conn, readCh)
		if requiresConnection {
			errMissing := codexMissingRequiredWebsocketError(prepared.sessionInstructions)
			releaseTurn(errMissing)
			return nil, errMissing
		}
		if hasPreviousResponse {
			errReplay := &cliproxyexecutor.WebsocketTranscriptReplayError{Reason: "send_error", Cause: errSend}
			helps.RecordAPIWebsocketError(ctx, e.cfg, "replay_required", errReplay)
			releaseTurn(errReplay)
			return nil, errReplay
		}

		// Retry a standalone request once on a fresh connection.
		connRetry, closerRetry, respHSRetry, _, errDialRetry := e.ensureUpstreamConn(ctx, auth, sess, authID, wsURL, wsHeaders, useSIWC)
		if errDialRetry != nil {
			bodyErrRetry := recordWebsocketDialRetryFailure(ctx, e.cfg, wsReqLog, respHSRetry, errDialRetry)
			if respHSRetry != nil && respHSRetry.StatusCode > 0 {
				errDialRetry = newCodexStatusErrWithHeadersAndCooling(respHSRetry.StatusCode, respHSRetry.Header, bodyErrRetry, e.modelLevelCooling())
			}
			releaseTurn(errDialRetry)
			return nil, errDialRetry
		}
		conn = connRetry
		closer = closerRetry
		if errBind := sess.bindExecutionLifecycle(opts.ExecutionLifecycle, conn, closer); errBind != nil {
			releaseTurn(errBind)
			return nil, errBind
		}
		upstreamHeaders = sess.takeHandshakeHeaders(conn)
		readCh = sess.activateCodex(conn)
		restoreMultiAgentV2 = !multiAgentV2Conflict && (optimizeMultiAgentV2 || sess.isMultiAgentV2Optimized(conn))
		helps.RecordAPIWebsocketRequest(ctx, e.cfg, wsReqLog)
		recordAPIWebsocketHandshake(ctx, e.cfg, respHSRetry)
		reporter.StartResponseTTFT()
		prepared.sessionReceipt = sess.sessionInstructions.Sent(conn, prepared.sessionInstructions)
		cliproxyexecutor.MarkUpstreamAttempt(ctx)
		if errSendRetry := writeCodexWebsocketMessage(sess, conn, wsReqBody); errSendRetry != nil {
			errSendRetry = mapCodexWebsocketWriteError(sess, conn, errSendRetry)
			helps.RecordAPIWebsocketError(ctx, e.cfg, "send_retry", errSendRetry)
			sess.dropUpstreamConn(e.Identifier(), conn, "send_error", errSendRetry, streamDropMode)
			sess.clearActive(conn, readCh)
			releaseTurn(errSendRetry)
			return nil, errSendRetry
		}
	}

	if !downstreamWebsocket {
		stripWebsocketUpgradeResponseHeaders(upstreamHeaders)
	}
	if optimizeMultiAgentV2 || multiAgentV2Conflict {
		sess.setMultiAgentV2Optimized(conn, optimizeMultiAgentV2 && !multiAgentV2Conflict)
	}

	if input := cliproxyexecutor.WebsocketInputFromContext(ctx); input != nil && e.cfg != nil && (e.cfg.Codex.ResponseSteering || e.cfg.CodexResponseSteering) {
		return e.streamCodexDuplex(ctx, auth, req, opts, sess, conn, readCh, input, prepared, reporter, effortUpdate, upstreamHeaders, releaseTurn), nil
	}

	buffering := e.cfg != nil && e.cfg.Codex.StreamBootstrapBuffering
	var bootstrapTimeout time.Duration
	var bootstrapStart time.Time
	if buffering {
		bootstrapTimeout = e.cfg.Codex.StreamBootstrapTimeoutDuration()
		bootstrapStart = nowCodexBootstrap()
	}

	claudeInputTokens := helps.NewClaudeInputTokenState(from, to, responseFormat, originalPayload)
	var param any
	outputItemsByIndex := make(map[int64][]byte)
	var outputItemsFallback [][]byte
	publishTerminalFailure := func(payload []byte, terminalErr error) {
		if detail, ok := helps.ParseCodexUsageWithOutputItems(payload, outputItemsByIndex, outputItemsFallback); ok {
			reporter.PublishFailureWithDetail(ctx, detail, terminalErr)
		} else {
			reporter.PublishFailure(ctx, terminalErr)
		}
		publishCodexImageToolUsageWithOutputItems(ctx, reporter, clientBody, payload, outputItemsByIndex, outputItemsFallback)
	}

	// Bootstrap and live delivery share one path for output, usage and translation.
	translateEvent := func(eventType string, payload []byte) (chunks [][]byte, terminal bool) {
		switch eventType {
		case "response.output_item.done":
			collectCodexOutputItemDone(payload, outputItemsByIndex, &outputItemsFallback)
		case "response.completed", "response.done", "response.incomplete":
			terminal = true
			sess.rememberEffort(payload, effortUpdate)
			payload = normalizeCodexWebsocketCompletion(payload)
			if !preserveNativeOutput {
				payload = patchCodexCompletedOutput(payload, outputItemsByIndex, outputItemsFallback)
			}
			if eventType == "response.completed" || eventType == "response.done" {
				cacheCodexReasoningReplayFromCompleted(replayScope, payload)
			}
			if detail, ok := helps.ParseCodexUsageWithOutputItems(payload, outputItemsByIndex, outputItemsFallback); ok {
				reporter.Publish(ctx, detail)
			} else {
				reporter.EnsurePublished(ctx)
			}
			publishCodexImageToolUsageWithOutputItems(ctx, reporter, clientBody, payload, outputItemsByIndex, outputItemsFallback)
		}
		if downstreamWebsocket {
			return [][]byte{helps.EnsureResponsesUsageDetails(payload)}, terminal
		}
		line := encodeCodexWebsocketAsSSE(payload)
		chunks = helps.TranslateStreamWithClaudeInputTokens(ctx, to, responseFormat, req.Model, originalPayload, clientBody, line, &param, claudeInputTokens)
		return chunks, terminal
	}

	replayableRead := downstreamWebsocket || hasPreviousResponse
	var bufferedChunks [][]byte
	// bufferedFrames counts every websocket message read during bootstrap, including the ones the
	// loop skips, so a peer that only sends frames the loop ignores cannot keep the window open.
	bufferedFrames := 0
	bufferedBytes := 0
	var initialChunks [][]byte
	immediateTerminal := false
	immediateIncomplete := false
	// Deliver a terminal failure after the buffered handshake once failover is ruled out.
	var bootstrapTerminalChunk *cliproxyexecutor.StreamChunk
	sawOutputDelta := false

	if buffering {
		for {
			payload, errRead := e.readTurnPayload(ctx, sess, conn, readCh, replayableRead, &prepared.sessionInstructions)
			if errRead != nil {
				sess.clearActive(conn, readCh)
				releaseTurn(errRead)
				if sess.ephemeral {
					sess.close("codex", "read_error")
				}
				return nil, errRead
			}
			// Empty text frames also consume the budget. Process the frame that
			// closes the window so its output or terminal event reaches the caller.
			bufferedFrames++
			timeSinceStart := nowCodexBootstrap().Sub(bootstrapStart)
			withinTimeBudget := bootstrapTimeout <= 0 || timeSinceStart < bootstrapTimeout
			windowOpen := bufferedFrames <= codexBootstrapMaxBufferedFrames && withinTimeBudget
			if !windowOpen {
				exhausted := "frame budget"
				if !withinTimeBudget {
					exhausted = "time budget"
				}
				helps.LogWithRequestID(ctx).Debugf("codex websockets executor: bootstrap %s exhausted after %d messages read / %v; this message will be released", exhausted, bufferedFrames, timeSinceStart)
			}
			if len(payload) == 0 {
				if !windowOpen {
					break
				}
				continue
			}
			observeCodexTokenEvent(reporter, payload)
			helps.AppendCodexAPIWebsocketResponse(ctx, e.cfg, payload)
			helps.EmitWebSocketResponseEvent(ctx, opts, auth, e.Identifier(), req.Model, payload)
			payload = helps.RestoreCodexMultiAgentV2Response(payload, restoreMultiAgentV2)

			sawOutputDelta = sawOutputDelta || helps.HasMeaningfulCodexOutputDelta(payload)
			if helps.IsCodexEmptyStreamFailure(responseFormat, payload, len(outputItemsByIndex)+len(outputItemsFallback), sawOutputDelta) {
				streamErr := newCodexEmptyIncompleteStreamError()
				helps.RecordAPIWebsocketError(ctx, e.cfg, "upstream_error", streamErr)
				publishTerminalFailure(payload, streamErr)
				sess.dropUpstreamConn(e.Identifier(), conn, "terminal_empty_incomplete", streamErr, streamDropMode)
				sess.clearActive(conn, readCh)
				releaseTurn(streamErr)
				bootstrapTerminalChunk = &cliproxyexecutor.StreamChunk{Err: streamErr}
				break
			}

			if failure, ok := parseCodexWebsocketTerminalFailure(payload, e.modelLevelCooling()); ok {
				// A bootstrap retry keeps the client connected across credentials.
				limit := clienterror.ClassifyCodexLimit(failure.body)
				quotaFailover := limit == clienterror.CodexUsageLimit || limit == clienterror.CodexAccountQuota
				canFailover := withinTimeBudget && (quotaFailover || isCodexOverloadBootstrapFailure(failure.body))
				defaultMode := streamDropMode
				if canFailover {
					defaultMode = wsDropQuiet
				}
				turnErr, reason, mode := failure.resolveTurn(ctx, payload, defaultMode)
				sess.dropUpstreamConn(e.Identifier(), conn, reason, turnErr, mode)
				sess.clearActive(conn, readCh)
				releaseTurn(turnErr)
				if errClearReplay := failure.clearInvalidReasoningReplay(ctx, replayScope); errClearReplay != nil {
					if sess.ephemeral {
						sess.close("codex", "replay_clear_error")
					}
					helps.RecordAPIWebsocketError(ctx, e.cfg, "replay_clear_error", errClearReplay)
					reporter.PublishFailure(ctx, errClearReplay)
					return nil, errClearReplay
				}
				helps.RecordAPIWebsocketError(ctx, e.cfg, "upstream_error", turnErr)
				publishTerminalFailure(payload, turnErr)
				if canFailover && mode == wsDropQuiet {
					if sess.ephemeral {
						sess.close("codex", "bootstrap_failover")
					}
					// Fail the attempt before the downstream headers are committed so the
					// conductor can transparently retry on another credential.
					helps.LogWithRequestID(ctx).Debugf("codex websockets executor: bootstrap rejection after %d messages read, failing over", bufferedFrames)
					return nil, codexBootstrapFailoverError(failure.upstreamErr)
				}
				if downstreamWebsocket {
					bootstrapTerminalChunk = &cliproxyexecutor.StreamChunk{
						Payload:   helps.EnsureResponsesUsageDetails(payload),
						ResultErr: turnErr,
					}
				} else {
					bootstrapTerminalChunk = &cliproxyexecutor.StreamChunk{Err: failure.upstreamErr}
				}
				break
			}

			prepared.sessionReceipt.Observe(payload)
			eventType := ojson.GetBytesNoCopy(payload, "type").String()
			currentChunks, terminal := translateEvent(eventType, payload)
			if windowOpen && isCodexBootstrapBufferableEvent(eventType, payload) {
				frameBytes := len(payload)
				for i := range currentChunks {
					frameBytes += len(currentChunks[i])
				}
				if bufferedBytes+frameBytes <= codexBootstrapMaxBufferedBytes {
					bufferedBytes += frameBytes
					bufferedChunks = append(bufferedChunks, currentChunks...)
					continue
				}
				helps.LogWithRequestID(ctx).Debugf("codex websockets executor: bootstrap byte limit reached after %d messages / %d bytes, releasing stream without overload probing", bufferedFrames, bufferedBytes)
			}

			initialChunks = currentChunks
			immediateTerminal = terminal
			immediateIncomplete = eventType == "response.incomplete"
			break
		}
	}

	chanCapacity := len(bufferedChunks) + len(initialChunks)
	if bootstrapTerminalChunk != nil || (immediateIncomplete && len(initialChunks) == 0) {
		chanCapacity++
	}
	out := make(chan cliproxyexecutor.StreamChunk, chanCapacity)
	for _, chunk := range bufferedChunks {
		out <- cliproxyexecutor.StreamChunk{Payload: chunk}
	}
	for _, chunk := range initialChunks {
		out <- cliproxyexecutor.StreamChunk{Payload: chunk, Incomplete: immediateIncomplete}
	}
	if immediateIncomplete && len(initialChunks) == 0 {
		out <- cliproxyexecutor.StreamChunk{Incomplete: true}
	}
	if bootstrapTerminalChunk != nil {
		if sess.ephemeral {
			sess.close("codex", "bootstrap_terminal_error")
		}
		out <- *bootstrapTerminalChunk
		close(out)
		return &cliproxyexecutor.StreamResult{Headers: upstreamHeaders, Chunks: out}, nil
	}
	if immediateTerminal {
		sess.clearActive(conn, readCh)
		releaseTurn(nil)
		if sess.ephemeral {
			sess.close("codex", "completed")
		}
		close(out)
		return &cliproxyexecutor.StreamResult{Headers: upstreamHeaders, Chunks: out}, nil
	}

	go func() {
		terminateReason := "completed"
		var resultErr error

		defer close(out)
		defer func() {
			sess.clearActive(conn, readCh)
			releaseTurn(resultErr)
			if sess.ephemeral {
				sess.close("codex", terminateReason)
			}
		}()

		send := func(chunk cliproxyexecutor.StreamChunk) bool {
			select {
			case out <- chunk:
				return true
			case <-ctx.Done():
				return false
			}
		}

		for {
			payload, errRead := e.readTurnPayload(ctx, sess, conn, readCh, replayableRead, &prepared.sessionInstructions)
			if errRead != nil {
				resultErr = errRead
				if ctx.Err() == nil {
					terminateReason = "read_error"
					reporter.PublishFailure(ctx, errRead)
				} else {
					terminateReason = "context_done"
				}
				_ = send(cliproxyexecutor.StreamChunk{Err: errRead})
				return
			}
			if len(payload) == 0 {
				continue
			}
			observeCodexTokenEvent(reporter, payload)
			helps.AppendCodexAPIWebsocketResponse(ctx, e.cfg, payload)
			helps.EmitWebSocketResponseEvent(ctx, opts, auth, e.Identifier(), req.Model, payload)
			payload = helps.RestoreCodexMultiAgentV2Response(payload, restoreMultiAgentV2)

			if failure, ok := parseCodexWebsocketTerminalFailure(payload, e.modelLevelCooling()); ok {
				turnErr, reason, mode := failure.resolveTurn(ctx, payload, streamDropMode)
				resultErr = turnErr
				terminateReason = failure.reason
				// Deliver the error before disconnecting so cancellation preserves cooldown accounting.
				defer sess.dropUpstreamConn(e.Identifier(), conn, reason, turnErr, mode)
				if errClearReplay := failure.clearInvalidReasoningReplay(ctx, replayScope); errClearReplay != nil {
					helps.RecordAPIWebsocketError(ctx, e.cfg, "replay_clear_error", errClearReplay)
					reporter.PublishFailure(ctx, errClearReplay)
					_ = send(cliproxyexecutor.StreamChunk{Err: errClearReplay})
					return
				}
				helps.RecordAPIWebsocketError(ctx, e.cfg, failure.reason, turnErr)
				publishTerminalFailure(payload, turnErr)
				if downstreamWebsocket {
					_ = send(cliproxyexecutor.StreamChunk{Payload: helps.EnsureResponsesUsageDetails(payload), ResultErr: turnErr})
					return
				}
				_ = send(cliproxyexecutor.StreamChunk{Err: failure.upstreamErr})
				return
			}

			prepared.sessionReceipt.Observe(payload)
			eventType := ojson.GetBytesNoCopy(payload, "type").String()
			sawOutputDelta = sawOutputDelta || helps.HasMeaningfulCodexOutputDelta(payload)
			if helps.IsCodexEmptyStreamFailure(responseFormat, payload, len(outputItemsByIndex)+len(outputItemsFallback), sawOutputDelta) {
				streamErr := newCodexEmptyIncompleteStreamError()
				helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
				publishTerminalFailure(payload, streamErr)
				defer sess.dropUpstreamConn(e.Identifier(), conn, "terminal_empty_incomplete", streamErr, streamDropMode)
				_ = send(cliproxyexecutor.StreamChunk{Err: streamErr})
				terminateReason = "terminal_empty_incomplete"
				return
			}
			chunks, terminal := translateEvent(eventType, payload)
			isIncomplete := eventType == "response.incomplete"
			for i := range chunks {
				if !send(cliproxyexecutor.StreamChunk{Payload: chunks[i], Incomplete: isIncomplete}) {
					terminateReason = "context_done"
					if !terminal {
						sess.dropUpstreamConn(e.Identifier(), conn, terminateReason, ctx.Err(), wsDropQuiet)
					}
					return
				}
			}
			if isIncomplete && len(chunks) == 0 {
				if !send(cliproxyexecutor.StreamChunk{Incomplete: true}) {
					terminateReason = "context_done"
					return
				}
			}
			if terminal {
				return
			}
		}
	}()

	return &cliproxyexecutor.StreamResult{Headers: upstreamHeaders, Chunks: out}, nil
}

// codexWebsocketPrepared contains the request pipeline output shared by the
// ordinary per-response stream and subsequent creates on a duplex connection.
type codexWebsocketPrepared struct {
	from                 sdktranslator.Format
	responseFormat       sdktranslator.Format
	to                   sdktranslator.Format
	preserveNativeOutput bool
	originalPayload      []byte
	clientBody           []byte
	upstreamModel        string
	wsURL                string
	wsHeaders            http.Header
	useSIWC              bool
	replayScope          codexReasoningReplayScope
	optimizeMultiAgentV2 bool
	multiAgentV2Conflict bool
	sessionInstructions  helps.CodexInstructionTurn
	sessionReceipt       helps.CodexInstructionReceipt

	// Immutable pre-payload JSON value for duplex inheritance; never rebuild from clientBody.
	// An empty Go string means absent, not an explicitly empty JSON string.
	unconfiguredInstructions string
}

// Duplex follow-ups arrive with fresh input. The first turn expands capsules before session selection.
func (e *CodexWebsocketsExecutor) prepareCodexWebsocketStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, sess *codexWebsocketSession) (*codexWebsocketPrepared, error) {
	baseModel := thinking.ParseSuffix(req.Model).ModelName
	isCompat, errExpand := e.expandCodexResponsesCompaction(ctx, auth, &req, &opts, baseModel)
	if errExpand != nil {
		return nil, compactionExpandError(errExpand)
	}
	return e.buildCodexWebsocketStream(ctx, auth, req, opts, sess, baseModel, isCompat)
}

func (e *CodexWebsocketsExecutor) buildCodexWebsocketStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, sess *codexWebsocketSession, baseModel string, isCompat bool) (*codexWebsocketPrepared, error) {
	if errPrev := rejectSyntheticCompactionPreviousResponseID(ctx, req.Payload); errPrev != nil {
		return nil, errPrev
	}
	apiKey, baseURL := codexCredsForRequest(ctx, auth, opts.Headers)
	if errSIWC := ensureCodexSIWCCredentialsForRequest(ctx, auth, apiKey, opts.Headers); errSIWC != nil {
		return nil, errSIWC
	}
	useSIWC := codexUseSIWCForRequest(ctx, auth, opts.Headers)
	if baseURL == "" {
		if useSIWC {
			baseURL = defaultOpenAISIWCBaseURL
		} else {
			baseURL = "https://chatgpt.com/backend-api/codex"
		}
	}
	var err error
	from := opts.SourceFormat
	responseFormat := cliproxyexecutor.ResponseFormatOrSource(opts)
	preserveNativeOutput := helps.IsNativeCodexRequest(req.Payload, opts)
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
	originalTranslated, doc, inputItems, updatesChanged, err := translateCodexRequestPairDocWithUpdateIntentContext(ctx, from, to, targetModel, translateOriginalPayload, req.Payload, true, isCompat)
	if err != nil {
		return nil, err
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
		return nil, err
	}

	var originalDoc *ojson.Doc
	if useDocForOriginalTools {
		originalDoc = doc
	}
	ctx = helps.WithPayloadFinalizer(ctx, helps.NewPayloadFinalizerWithOriginalDoc(e.cfg, "codex-websockets", baseModel, to.String(), "", originalTranslated, originalDoc, req, opts, auth))
	helps.SetStringIfDifferentDoc(doc, "model", baseModel)
	if !cliproxyexecutor.DownstreamWebsocket(ctx) && codexHTTPToWebsocketsEnabled(auth) {
		normalizeCodexHTTPOptionsDoc(doc, true)
	}
	// Do not let a built-in empty default become caller-provided on the next turn.
	hadUnconfiguredInstructions := doc.Get("instructions").Exists()
	responsesLite := normalizeCodexResponsesLiteRequestDoc(doc, opts.Headers)
	inputItems = ensureWebSearchToolForHistoryDoc(doc, inputItems, responsesLite)
	if !useSIWC {
		if !responsesLite {
			normalizeCodexInstructionsDoc(doc, preserveNativeOutput)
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
		return nil, errReplay
	}
	if replayChanged {
		inputItems = nil
	}
	replayScope.persistent = persistent
	inputItems, _ = sanitizeOpenAIResponsesReasoningEncryptedContentWithCompatModelAndBaseURLItemsDocWithItems(ctx, "codex websockets executor", doc, inputItems, isCompat, targetModel, baseURL)

	httpURL := strings.TrimSuffix(baseURL, "/") + "/responses"
	wsURL, err := buildCodexResponsesWebsocketURL(httpURL)
	if err != nil {
		return nil, err
	}

	wsHeaders, errPromptCache := applyCodexPromptCacheHeadersWithContextDoc(ctx, from, req, doc, opts.Headers)
	if errPromptCache != nil {
		return nil, errPromptCache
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
	// Retain explicit clearing intent before SIWC removes empty instructions.
	// The outbound body still follows SIWC cleanup; only inheritance keeps the value.
	var unconfiguredInstructions string
	if hadUnconfiguredInstructions {
		unconfiguredInstructions = strings.Clone(doc.Get("instructions").Raw)
	}
	if useSIWC {
		applyCodexSIWCWebsocketBodyRulesDoc(doc, inputItems, req)
	}
	sessionInstructions, errSession := e.prepareSessionPayload(ctx, doc, auth, req, opts, sess, wsURL, useSIWC)
	if errSession != nil {
		return nil, errSession
	}
	if err = persistent.Apply(ctx, doc, req, opts, false); err != nil {
		return nil, err
	}
	helps.FinalizePayloadDoc(ctx, doc)
	body := doc.Bytes()
	if errMarker := helps.ValidateCodexSessionInstructionMarker(body, from); errMarker != nil {
		return nil, errMarker
	}
	if errFinal := sessionInstructions.CheckFinal(body); errFinal != nil {
		return nil, errFinal
	}
	upstreamModel := strings.TrimSpace(doc.Get("model").String())
	wsHeaders = applyCodexWebsocketHeaders(ctx, wsHeaders, auth, apiKey, e.cfg, preserveNativeOutput, opts.Headers)
	applyCodexRoutingHint(ctx, wsHeaders, auth, upstreamModel, body, opts.Headers)
	clientHeaders := util.ResolveClientHeaders((&http.Request{}).WithContext(ctx), opts.Headers)
	finalizeCodexWebsocketHeaders(ctx, wsHeaders, auth, useSIWC, body, upstreamModel, clientHeaders)
	if errValidate := helps.ValidateCodexHostedImageGenerationDoc(ojson.NewDoc(body), wsHeaders, e.cfg, !useSIWC && !codexAuthUsesAPIKey(auth)); errValidate != nil {
		return nil, errValidate
	}

	return &codexWebsocketPrepared{
		from:                 from,
		responseFormat:       responseFormat,
		to:                   to,
		preserveNativeOutput: preserveNativeOutput,
		originalPayload:      originalPayload,
		clientBody:           body,
		upstreamModel:        upstreamModel,
		wsURL:                wsURL,
		wsHeaders:            wsHeaders,
		useSIWC:              useSIWC,
		replayScope:          replayScope,
		optimizeMultiAgentV2: optimizeMultiAgentV2,
		multiAgentV2Conflict: multiAgentV2Conflict,
		sessionInstructions:  sessionInstructions,

		unconfiguredInstructions: unconfiguredInstructions,
	}, nil
}
