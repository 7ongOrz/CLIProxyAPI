package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

type statusErrWithHeaders struct {
	statusErr
	headers http.Header
}

func codexMissingRequiredWebsocketError(turn helps.CodexInstructionTurn) error {
	if err := turn.OnConnection(nil); err != nil {
		return err
	}
	return cliproxyexecutor.NewUpstreamWebsocketReplayRequiredError()
}

func (e statusErrWithHeaders) Headers() http.Header {
	if e.headers == nil {
		return nil
	}
	return e.headers.Clone()
}

func parseCodexWebsocketError(payload []byte) (error, bool) {
	return parseCodexWebsocketErrorWithCooling(payload, false)
}

func codexWebsocketErrorStatusWithHeaders(payload []byte, headers http.Header) int {
	if status := clienterror.CodexErrorStatus(payload); status > 0 {
		return status
	}
	switch clienterror.ClassifyCodexWebsocketError(string(payload)) {
	case clienterror.CodexWebsocketConnectionLimitReached:
		return http.StatusTooManyRequests
	case clienterror.CodexPreviousResponseNotFound:
		return http.StatusBadRequest
	}
	if len(headers) == 0 {
		return 0
	}
	body, ok := codexTerminalFailureBody(payload)
	if !ok {
		return 0
	}
	if status := clienterror.CodexFailureStatus(body); status > 0 {
		return status
	}
	if code, _, classified := codexStatusErrorClassification(http.StatusBadRequest, body); classified {
		if code == "auth_unavailable" {
			return http.StatusUnauthorized
		}
		return http.StatusBadRequest
	}
	errorType := strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(body, "error.type").String()))
	errorCode := strings.ToLower(strings.TrimSpace(ojson.GetBytesNoCopy(body, "error.code").String()))
	if errorType == "service_unavailable_error" || errorCode == "server_is_overloaded" {
		return http.StatusServiceUnavailable
	}
	return http.StatusBadGateway
}

func parseCodexWebsocketErrorWithCooling(payload []byte, modelLevelCooling bool) (cliproxyexecutor.StatusError, bool) {
	if len(payload) == 0 {
		return nil, false
	}
	if helps.CodexResponseEventType(payload) != "error" {
		return nil, false
	}
	headers := clienterror.CodexWebsocketErrorHeaders(payload)
	status := codexWebsocketErrorStatusWithHeaders(payload, headers)
	if status <= 0 {
		return nil, false
	}

	out := buildCodexWebsocketErrorPayload(payload, status)
	headers.Del("X-Error-Json")
	limit, credentialScoped := codexQuotaErrorScope(out, modelLevelCooling)
	errCode := status
	if limit.IsQuotaOrCooldown() {
		errCode = http.StatusTooManyRequests
	}
	statusError := statusErr{
		code:               errCode,
		msg:                string(out),
		credentialScoped:   credentialScoped,
		transientRateLimit: limit == clienterror.CodexTransientCapacity && errCode == http.StatusTooManyRequests,
	}
	// Hint precedence: the quota body reset wins, then the connection-limit
	// immediate-retry contract, then the generic Retry-After header.
	if retryAfter := parseCodexRetryAfter(errCode, out, time.Now()); retryAfter != nil {
		statusError.retryAfter = retryAfter
	} else if clienterror.ClassifyCodexWebsocketError(string(payload)) == clienterror.CodexWebsocketConnectionLimitReached {
		retryAfter := time.Duration(0)
		statusError.retryAfter = &retryAfter
	} else if shouldParseCodexRetryAfterHeader(errCode) {
		if retryAfter := parseRetryAfterHeader(headers, time.Now()); retryAfter != nil {
			statusError.retryAfter = retryAfter
		}
	}
	return statusErrWithHeaders{
		statusErr: statusError,
		headers:   headers,
	}, true
}

func parseCodexResponseIncomplete(payload []byte) (statusErr, bool) {
	if len(payload) == 0 || strings.TrimSpace(ojson.GetBytesNoCopy(payload, "type").String()) != "response.incomplete" {
		return statusErr{}, false
	}
	reason := strings.TrimSpace(ojson.GetBytesNoCopy(payload, "response.incomplete_details.reason").String())
	if reason == "interrupted" {
		return statusErr{}, false
	}
	if reason == "" {
		reason = "unknown"
	}
	doc := ojson.NewDocString(`{"error":{"type":"invalid_request_error","code":"response_incomplete"}}`)
	_ = doc.Set("error.message", fmt.Sprintf("Incomplete response returned, reason: %s", reason))
	return newCodexStatusErr(http.StatusBadRequest, doc.Bytes()), true
}

// Keep the upstream error and its body together. Only single-turn consumers
// can request transcript replay, while duplex consumers use the upstream error.
type codexWebsocketTerminalFailure struct {
	upstreamErr cliproxyexecutor.StatusError
	body        []byte
	reason      string
}

func parseCodexWebsocketTerminalFailure(payload []byte, modelLevelCooling bool) (codexWebsocketTerminalFailure, bool) {
	if wsErr, ok := parseCodexWebsocketErrorWithCooling(payload, modelLevelCooling); ok {
		return codexWebsocketTerminalFailure{
			upstreamErr: wsErr,
			body:        []byte(wsErr.Error()),
			reason:      "upstream_error",
		}, true
	}
	streamErr, body, ok := codexTerminalFailureErrWithCooling(payload, modelLevelCooling)
	if !ok {
		return codexWebsocketTerminalFailure{}, false
	}
	reason := "terminal_failure"
	if helps.CodexResponseEventType(payload) == "response.failed" {
		reason = "response_failed"
	}
	return codexWebsocketTerminalFailure{upstreamErr: streamErr, body: body, reason: reason}, true
}

func (f codexWebsocketTerminalFailure) clearInvalidReasoningReplay(ctx context.Context, scope codexReasoningReplayScope) error {
	return clearCodexReasoningReplayOnInvalidSignature(ctx, scope, f.upstreamErr.StatusCode(), f.body)
}

// Replaying a turn retains its lifecycle. Other failures release it, with
// the caller choosing when to deliver the error and detach the connection.
func (f codexWebsocketTerminalFailure) resolveTurn(ctx context.Context, payload []byte, defaultMode websocketDropMode) (turnErr error, reason string, mode websocketDropMode) {
	status := f.upstreamErr.StatusCode()
	code := clienterror.ClassifyCodexWebsocketError(string(payload))
	missingResponse := code == clienterror.CodexPreviousResponseNotFound && status == http.StatusBadRequest
	if cliproxyexecutor.DownstreamWebsocket(ctx) && (missingResponse || code == clienterror.CodexWebsocketConnectionLimitReached) {
		replay := &cliproxyexecutor.WebsocketTranscriptReplayError{Reason: string(code), Cause: f.upstreamErr}
		return replay, "transcript_replay", wsDropForRecovery
	}
	if defaultMode == wsDropQuiet {
		return f.upstreamErr, f.reason, wsDropQuiet
	}
	switch status {
	case http.StatusUnauthorized:
		return f.upstreamErr, "upstream_unauthorized", wsDropQuiet
	case http.StatusPaymentRequired:
		return f.upstreamErr, "upstream_payment_required", wsDropQuiet
	case http.StatusForbidden:
		return f.upstreamErr, "upstream_forbidden", wsDropQuiet
	case http.StatusTooManyRequests:
		return f.upstreamErr, "upstream_rate_limited", wsDropQuiet
	}
	if code == clienterror.CodexPreviousResponseNotFound {
		return f.upstreamErr, string(code), wsDropQuiet
	}
	return f.upstreamErr, f.reason, wsDropNotifyDownstream
}

func codexWebsocketRequestNeedsTranscriptReplayOnReset(payload []byte) bool {
	return strings.TrimSpace(ojson.GetBytesNoCopy(payload, "previous_response_id").String()) != ""
}

// A canceled single-turn request can still produce frames upstream. Retire its
// socket before the next turn can register a reader for those frames.
func (e *CodexWebsocketsExecutor) readTurnPayload(ctx context.Context, sess *codexWebsocketSession, conn *websocket.Conn, readCh chan codexWebsocketRead, replayable bool, turn *helps.CodexInstructionTurn) ([]byte, error) {
	var payload []byte
	errRead := ctx.Err()
	if errRead == nil {
		payload, errRead = sess.readPayload(ctx, conn, readCh)
	}
	if errRead == nil {
		return payload, nil
	}
	if errCtx := ctx.Err(); errCtx != nil {
		sess.dropUpstreamConn(e.Identifier(), conn, "context_done", errCtx, wsDropQuiet)
		return nil, errCtx
	}

	// The upstream reader already detached the failed socket.
	stage := "read"
	var reset codexWebsocketUpstreamResetError
	if errors.As(errRead, &reset) {
		stage = "read_reset"
		switch {
		case turn.ConnectionBound():
			errRead = turn.ConnectionLost(errRead)
		case replayable:
			errRead = &cliproxyexecutor.WebsocketTranscriptReplayError{Reason: "read_error", Cause: errRead}
		}
	} else {
		errRead = mapCodexWebsocketReadError(errRead)
	}
	helps.RecordAPIWebsocketError(ctx, e.cfg, stage, errRead)
	return nil, errRead
}

func buildCodexWebsocketErrorPayload(payload []byte, status int) []byte {
	doc, _ := clienterror.CodexErrorBody(payload, status)
	if doc == nil {
		doc = ojson.NewDocString(`{"error":{"type":"server_error"}}`)
	}
	if strings.TrimSpace(doc.Get("error.message").String()) == "" {
		_ = doc.Set("error.message", http.StatusText(status))
	}
	_ = doc.Set("type", "error")
	_ = doc.Set("status", status)
	if seq := ojson.GetBytesNoCopy(payload, "sequence_number"); seq.Exists() {
		_ = doc.Set("sequence_number", seq.Int())
	}
	if body := ojson.GetBytesNoCopy(payload, "body"); body.Exists() {
		_ = doc.SetRaw("body", body.Raw)
	}
	clienterror.RemoveCodexIdentityHeaders(doc)
	return doc.Bytes()
}

func shouldParseCodexRetryAfterHeader(statusCode int) bool {
	switch statusCode {
	case http.StatusTooManyRequests,
		http.StatusRequestTimeout,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
		520, 521, 522, 523, 524, 525, 526:
		return true
	default:
		return false
	}
}

func normalizeCodexWebsocketCompletion(payload []byte) []byte {
	if strings.TrimSpace(ojson.GetBytesNoCopy(payload, "type").String()) == "response.done" {
		doc := ojson.NewDoc(payload)
		if err := doc.Set("type", "response.completed"); err == nil {
			return doc.Bytes()
		}
	}
	return payload
}

func encodeCodexWebsocketAsSSE(payload []byte) []byte {
	if len(payload) == 0 {
		return nil
	}
	line := make([]byte, 0, len("data: ")+len(payload))
	line = append(line, []byte("data: ")...)
	line = append(line, payload...)
	return line
}

func websocketUpgradeRequestLog(info helps.UpstreamRequestLog) helps.UpstreamRequestLog {
	upgradeInfo := info
	upgradeInfo.URL = helps.WebsocketUpgradeRequestURL(info.URL)
	upgradeInfo.Method = http.MethodGet
	upgradeInfo.Body = nil
	upgradeInfo.Headers = info.Headers.Clone()
	if upgradeInfo.Headers == nil {
		upgradeInfo.Headers = make(http.Header)
	}
	if strings.TrimSpace(upgradeInfo.Headers.Get("Connection")) == "" {
		upgradeInfo.Headers.Set("Connection", "Upgrade")
	}
	if strings.TrimSpace(upgradeInfo.Headers.Get("Upgrade")) == "" {
		upgradeInfo.Headers.Set("Upgrade", "websocket")
	}
	return upgradeInfo
}

func recordAPIWebsocketHandshake(ctx context.Context, cfg *config.Config, resp *http.Response) {
	if resp == nil {
		return
	}
	helps.RecordAPIWebsocketHandshake(ctx, cfg, resp.StatusCode, resp.Header.Clone())
	closeHTTPResponseBody(resp, "codex websockets executor: close handshake response body error")
}

func recordWebsocketUpgradeRejection(ctx context.Context, cfg *config.Config, wsReqLog helps.UpstreamRequestLog, resp *http.Response) []byte {
	if resp == nil {
		return nil
	}
	var body []byte
	var errRead error
	if resp.Body != nil {
		body, errRead = io.ReadAll(resp.Body)
		closeHTTPResponseBody(resp, "codex websockets executor: close handshake response body error")
	}
	helps.RecordAPIWebsocketUpgradeRejection(ctx, cfg, websocketUpgradeRequestLog(wsReqLog), resp.StatusCode, resp.Header.Clone(), body)
	if errRead != nil {
		helps.RecordAPIResponseError(ctx, cfg, errRead)
	}
	return body
}

// Downstream WebSocket and lifecycle-bound requests delegate transport changes to the caller.
func canFallbackToCodexHTTP(resp *http.Response, lifecycle cliproxyexecutor.ExecutionLifecycle, downstreamWebsocket bool) bool {
	return lifecycle == nil && !downstreamWebsocket && shouldFallbackCodexHTTPOnDialFailure(resp)
}

func (e *CodexWebsocketsExecutor) codexWebsocketDialError(ctx, dialCtx context.Context, reporter *helps.UsageReporter, wsURL string, resp *http.Response, body []byte, errDial error) error {
	if cliproxyexecutor.UpstreamAttempted(dialCtx) {
		cliproxyexecutor.MarkUpstreamAttempt(ctx)
		reporter.Upstream.ObserveWebsocket(wsURL)
	}
	if resp == nil || resp.StatusCode <= 0 {
		return errDial
	}
	if resp.StatusCode == http.StatusUpgradeRequired {
		return statusErr{code: resp.StatusCode, msg: string(body)}
	}
	return newCodexStatusErrWithHeadersAndCooling(resp.StatusCode, resp.Header, body, e.modelLevelCooling())
}

func recordWebsocketDialFailure(ctx context.Context, cfg *config.Config, wsReqLog helps.UpstreamRequestLog, resp *http.Response, errDial error) []byte {
	bodyErr := recordWebsocketUpgradeRejection(ctx, cfg, wsReqLog, resp)
	helps.RecordAPIWebsocketError(ctx, cfg, "dial", errDial)
	return bodyErr
}

func recordWebsocketDialRetryFailure(ctx context.Context, cfg *config.Config, wsReqLog helps.UpstreamRequestLog, resp *http.Response, errDial error) []byte {
	if resp != nil {
		bodyErr := recordWebsocketUpgradeRejection(ctx, cfg, wsReqLog, resp)
		helps.RecordAPIWebsocketError(ctx, cfg, "dial_retry", errDial)
		return bodyErr
	}
	if cfg != nil && !cfg.CommercialMode && !cfg.RequestLog {
		helps.RecordAPIRequest(ctx, cfg, websocketUpgradeRequestLog(wsReqLog))
	}
	helps.RecordAPIWebsocketError(ctx, cfg, "dial_retry", errDial)
	return nil
}

func closeHTTPResponseBody(resp *http.Response, logPrefix string) {
	if resp == nil || resp.Body == nil {
		return
	}
	if errClose := resp.Body.Close(); errClose != nil {
		log.Errorf("%s: %v", logPrefix, errClose)
	}
}
