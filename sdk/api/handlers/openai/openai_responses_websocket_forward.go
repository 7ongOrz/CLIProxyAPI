package openai

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

type responsesWebsocketForwardOptions struct {
	duplexStream                      func() bool
	preserveCompletionOutput          func() bool
	toolCacheTurn                     *responsesWebsocketToolCacheTurn
	suppressError                     func(*interfaces.ErrorMessage) bool
	allowTranscriptReplayBeforeOutput bool
	allowHTTPFallbackBeforeOutput     bool
	completedResponse                 func(string)
	localInterrupt                    *responsesLocalInterrupt
	clientDisconnected                func() bool
	reconcileError                    func(error) error
}

func (h *OpenAIResponsesAPIHandler) forwardResponsesWebsocket(
	c *gin.Context,
	writer *responsesWebsocketWriter,
	cancel handlers.APIHandlerCancelFunc,
	data <-chan []byte,
	errs <-chan *interfaces.ErrorMessage,
	upstreamHeaders http.Header,
	wsTimelineLog websocketTimelineAppender,
	sessionID string,
	options ...responsesWebsocketForwardOptions,
) ([]byte, *interfaces.ErrorMessage, bool, error) {
	var opts responsesWebsocketForwardOptions
	if len(options) > 0 {
		opts = options[0]
	}
	allowTranscriptReplayBeforeOutput := opts.allowTranscriptReplayBeforeOutput
	codexClient := isCodexResponsesClientRequest(c)
	responseStarted := false
	downstreamOutputSent := false
	protocolMetadataHandled := false
	completedOutput := []byte("[]")
	outputItems := responsesWebsocketOutput{codexClient: codexClient}
	var pendingProtocolPayloads [][]byte

	if opts.localInterrupt != nil {
		defer opts.localInterrupt.end()
	}
	localInterrupts := opts.localInterrupt.interruptsChan()

	writePayload := func(payload []byte) error {
		markAPIResponseTimestamp(c)
		if errWrite := writeResponsesWebsocketPayload(writer, wsTimelineLog, payload, time.Now()); errWrite != nil {
			log.Warnf(
				"responses websocket: downstream_out write failed id=%s event=%s error=%v",
				sessionID,
				websocketPayloadEventType(payload),
				errWrite,
			)
			return errWrite
		}
		return nil
	}
	flushMetadataBeforePayload := func(nextPayload []byte) error {
		if codexClient && !protocolMetadataHandled && (len(pendingProtocolPayloads) > 0 || len(nextPayload) > 0) {
			protocolMetadataHandled = true
			if metadataPayload := responsesWebsocketTurnStateMetadataPayload(upstreamHeaders, pendingProtocolPayloads, nextPayload); len(metadataPayload) > 0 {
				if errWrite := writePayload(metadataPayload); errWrite != nil {
					return errWrite
				}
				downstreamOutputSent = true
			}
		}
		for _, payload := range pendingProtocolPayloads {
			if errWrite := writePayload(payload); errWrite != nil {
				return errWrite
			}
		}
		if len(pendingProtocolPayloads) > 0 {
			pendingProtocolPayloads = nil
			downstreamOutputSent = true
		}
		return nil
	}

	handleError := func(errMsg *interfaces.ErrorMessage, terminalPayload []byte) ([]byte, *interfaces.ErrorMessage, bool, error) {
		if errMsg != nil {
			if opts.allowHTTPFallbackBeforeOutput && !downstreamOutputSent && shouldRetryResponsesWebsocketHTTPFallback(errMsg) {
				cancel(errMsg.Error)
				return completedOutput, errMsg, true, nil
			}
			if allowTranscriptReplayBeforeOutput && !downstreamOutputSent && shouldRetryResponsesWebsocketTranscriptReplay(errMsg) {
				cancel(errMsg.Error)
				return completedOutput, errMsg, true, nil
			}
			if !downstreamOutputSent && opts.suppressError != nil && opts.suppressError(errMsg) {
				cancel(errMsg.Error)
				return completedOutput, errMsg, false, nil
			}
			if responsesWebsocketErrorRequiresInternalReplay(errMsg) {
				errMsg = responsesWebsocketTerminalReplayFailure(errMsg)
			}
			if h != nil {
				h.LoggingAPIResponseError(context.WithValue(context.Background(), "gin", c), errMsg)
			}
			if cliproxyexecutor.IsUpstreamWebsocketTurnError(errMsg.Error) {
				if errFlush := flushMetadataBeforePayload(terminalPayload); errFlush != nil {
					cancel(errFlush)
					return completedOutput, errMsg, false, errFlush
				}
				markAPIResponseTimestamp(c)
				_, errWrite := writeResponsesWebsocketError(writer, wsTimelineLog, errMsg)
				cancel(errMsg.Error)
				return completedOutput, errMsg, false, errWrite
			}
			if matched, errClose := writer.closeForUpstreamError(errMsg.Error); matched {
				cancel(errMsg.Error)
				if errClose != nil {
					return completedOutput, errMsg, false, errClose
				}
				return completedOutput, errMsg, false, websocket.ErrCloseSent
			}
			if shouldRelayResponsesWebsocketError(terminalPayload, downstreamOutputSent) || shouldExposeResponsesUpstreamError(errMsg) {
				if errFlush := flushMetadataBeforePayload(terminalPayload); errFlush != nil {
					cancel(errFlush)
					return completedOutput, errMsg, false, errFlush
				}
				markAPIResponseTimestamp(c)
				errorPayload, closed, errTerminate := writeResponsesWebsocketTerminalError(writer, wsTimelineLog, errMsg, terminalPayload)
				if closed && len(errorPayload) > 0 {
					logResponsesWebsocketDownstreamError(sessionID, errorPayload)
				}
				cancel(errMsg.Error)
				return completedOutput, errMsg, false, errTerminate
			}
			markAPIResponseTimestamp(c)
			_, errClose := writer.closeSilently(errMsg.Error, wsTimelineLog)
			cancel(errMsg.Error)
			if errClose != nil {
				return completedOutput, errMsg, false, errClose
			}
			return completedOutput, errMsg, false, websocket.ErrCloseSent
		}
		cancel(nil)
		return completedOutput, errMsg, false, nil
	}

	handleContextDone := func() ([]byte, *interfaces.ErrorMessage, bool, error) {
		cause := context.Cause(c.Request.Context())
		if opts.clientDisconnected != nil && opts.clientDisconnected() {
			cancel(context.Canceled)
		} else {
			cancel(cause)
		}
		return completedOutput, nil, false, cause
	}

	for {
		select {
		case responseID := <-localInterrupts:
			return completeResponsesWebsocketLocalInterrupt(writer, wsTimelineLog, cancel, responseID, outputItems)
		default:
		}
		select {
		case responseID := <-localInterrupts:
			return completeResponsesWebsocketLocalInterrupt(writer, wsTimelineLog, cancel, responseID, outputItems)
		case <-c.Request.Context().Done():
			return handleContextDone()
		case errMsg, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			return handleError(errMsg, nil)
		case chunk, ok := <-data:
			if !ok {
				// Producers queue their final error before closing data. A select can
				// observe either first, so preserve the error and its replay decision.
				if pendingErrMsg, hasPending := handlers.PendingStreamError(errs); hasPending {
					return handleError(pendingErrMsg, nil)
				}
				if opts.duplexStream != nil && opts.duplexStream() {
					_, errClose := writer.closeWithoutError()
					cancel(nil)
					if errClose != nil {
						return completedOutput, nil, false, errClose
					}
					return completedOutput, nil, false, websocket.ErrCloseSent
				}
				if c.Request.Context().Err() != nil {
					return handleContextDone()
				}
				// Single-response streams return as soon as the terminal frame is written.
				return handleError(&interfaces.ErrorMessage{
					StatusCode: http.StatusRequestTimeout,
					Error:      errors.New("stream closed before response.completed"),
				}, nil)
			}

			payloads := websocketJSONPayloadsFromChunk(chunk)
			for i := range payloads {
				eventType := helps.CodexResponseEventType(payloads[i])
				if eventType == wsEventTypeError && strings.TrimSpace(ojson.GetBytesNoCopy(payloads[i], "type").String()) == "" {
					doc := ojson.NewDoc(payloads[i])
					_ = doc.Set("type", eventType)
					payloads[i] = doc.Bytes()
				}
				if eventType == "response.subscription_usage" ||
					(eventType == "response.metadata" && !codexClient) {
					continue
				}
				isDuplex := opts.duplexStream != nil && opts.duplexStream()
				cacheTurn := opts.toolCacheTurn
				if isDuplex {
					cacheTurn = nil
				}
				if eventType == "response.created" {
					opts.localInterrupt.begin(strings.Clone(ojson.GetBytesNoCopy(payloads[i], "response.id").String()))
					responseStarted = true
					outputItems = responsesWebsocketOutput{codexClient: codexClient}
				}
				interrupted := eventType == wsEventTypeIncomplete && ojson.GetBytesNoCopy(payloads[i], "response.incomplete_details.reason").String() == "interrupted"
				if eventType == "response.output_item.done" {
					outputItems.addDone(payloads[i], cacheTurn)
				}
				finished := isResponsesWebsocketCompletionEvent(eventType)
				if finished {
					var statePayload []byte
					statePayload, completedOutput = outputItems.complete(payloads[i], cacheTurn)
					if opts.preserveCompletionOutput == nil || !opts.preserveCompletionOutput() {
						payloads[i] = statePayload
					}
					if opts.completedResponse != nil {
						opts.completedResponse(strings.Clone(ojson.GetBytesNoCopy(statePayload, "response.id").String()))
					}
				} else if interrupted {
					// A discarded partial item can still appear in response.output.
					completedOutput = marshalResponsesWebsocketItems(outputItems.items())
				}
				var payloadErrMsg *interfaces.ErrorMessage
				duplexActive := responseStarted && isDuplex
				if eventType == wsEventTypeError || eventType == wsEventTypeFailed {
					errMsg := responsesWebsocketErrorMessageFromPayload(payloads[i])
					// Local turn rejections leave the duplex socket open. The executor
					// ends the stream after delivering an upstream credential failure.
					if duplexActive && !isResponsesWebsocketQuotaOrCooldownError(errMsg.Error) {
						if h != nil {
							h.LoggingAPIResponseError(context.WithValue(context.Background(), "gin", c), errMsg)
						}
						if normalized, errNorm := normalizeResponsesWebsocketErrorPayload(payloads[i], errMsg); errNorm == nil {
							payloads[i] = normalized
						}
					} else {
						payloadErrMsg = errMsg
					}
				} else if eventType == wsEventTypeIncomplete && !interrupted && !duplexActive {
					payloadErrMsg = responsesWebsocketIncompleteErrorMessageFromPayload(payloads[i])
				}
				if payloadErrMsg != nil && eventType != wsEventTypeIncomplete {
					// Only in-band errors bypass the manager's pool-wide Retry-After decision.
					if opts.reconcileError != nil {
						payloadErrMsg.Error = opts.reconcileError(payloadErrMsg.Error)
					}
					return handleError(payloadErrMsg, payloads[i])
				}
				establishesReplayBoundary := true
				var buffer bool
				switch eventType {
				case "codex.rate_limits":
					establishesReplayBoundary = false
					buffer = len(pendingProtocolPayloads) > 0
				case "codex.response.metadata":
					establishesReplayBoundary = false
					buffer = true
				case "response.metadata":
					_, buffer = responsesWebsocketTurnStateMetadata(payloads[i])
				}
				if allowTranscriptReplayBeforeOutput && !downstreamOutputSent && buffer {
					pendingProtocolPayloads = append(pendingProtocolPayloads, payloads[i])
					continue
				}
				if establishesReplayBoundary {
					if errFlush := flushMetadataBeforePayload(payloads[i]); errFlush != nil {
						cancel(errFlush)
						return completedOutput, nil, false, errFlush
					}
				}
				if errWrite := writePayload(payloads[i]); errWrite != nil {
					cancel(errWrite)
					return completedOutput, nil, false, errWrite
				}
				if payloadErrMsg != nil {
					cancel(payloadErrMsg.Error)
					return completedOutput, payloadErrMsg, false, nil
				}
				if establishesReplayBoundary {
					downstreamOutputSent = true
				}
				if !isDuplex && (finished || interrupted) {
					cancel(nil)
					return completedOutput, nil, false, nil
				}
			}
		}
	}
}

func completeResponsesWebsocketLocalInterrupt(
	writer *responsesWebsocketWriter,
	wsTimelineLog websocketTimelineAppender,
	cancel handlers.APIHandlerCancelFunc,
	responseID string,
	outputItems responsesWebsocketOutput,
) ([]byte, *interfaces.ErrorMessage, bool, error) {
	output := marshalResponsesWebsocketItems(outputItems.items())
	incompleteDoc := ojson.NewDoc([]byte(`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"interrupted"}}}`))
	if errSet := incompleteDoc.Set("response.id", responseID); errSet != nil {
		cancel(errSet)
		return output, nil, false, errSet
	}
	if errSet := incompleteDoc.SetRawBytes("response.output", output); errSet != nil {
		cancel(errSet)
		return output, nil, false, errSet
	}
	cancel(context.Canceled)
	if errWrite := writeResponsesWebsocketPayload(writer, wsTimelineLog, incompleteDoc.Bytes(), time.Now()); errWrite != nil {
		return output, nil, false, errWrite
	}
	return output, nil, false, nil
}

func responsesWebsocketTurnStateMetadataPayload(headers http.Header, pendingPayloads [][]byte, nextPayload []byte) []byte {
	turnState := strings.TrimSpace(headers.Get(wsTurnStateHeader))
	if turnState == "" {
		return nil
	}
	// Codex latches the first state it receives, starting with the handshake.
	var firstState string
	for _, pending := range pendingPayloads {
		firstState, _ = responsesWebsocketTurnStateMetadata(pending)
		if firstState != "" {
			break
		}
	}
	if firstState == "" {
		firstState, _ = responsesWebsocketTurnStateMetadata(nextPayload)
	}
	if firstState == turnState {
		return nil
	}
	payload, _ := json.Marshal(map[string]any{
		"type": "response.metadata",
		"headers": map[string]string{
			wsTurnStateHeader: turnState,
		},
	})
	return payload
}

// Codex reads the first header value. Only a frame carrying just that state
// can wait for replay without hiding other metadata from the client.
func responsesWebsocketTurnStateMetadata(payload []byte) (state string, stateOnly bool) {
	event := util.ParseGJSONBytesNoCopy(payload)
	if strings.TrimSpace(event.Get("type").String()) != "response.metadata" {
		return "", false
	}
	headers := event.Get("headers").Map()
	for name, value := range headers {
		if strings.EqualFold(name, wsTurnStateHeader) {
			for value.IsArray() {
				value = value.Get("0")
			}
			state = strings.TrimSpace(value.Str)
			return state, state != "" && len(headers) == 1 && len(event.Map()) == 2
		}
	}
	return "", false
}

func responsesWebsocketErrorStatus(errMsg *interfaces.ErrorMessage) int {
	if errMsg == nil {
		return 0
	}
	if errMsg.StatusCode > 0 {
		return errMsg.StatusCode
	}
	return clienterror.HTTPStatusFromError(errMsg.Error)
}

// shouldExposeResponsesUpstreamError reports whether a terminal upstream error
// must reach the downstream client.
//
// Request-shape failures, permanent auth or TOS-suspension failures, terminal
// 429 quota or model-cooldown failures, and terminal upstream overload failures
// (service_unavailable_error / server_is_overloaded, where credential failover
// has already exhausted all eligible candidates) are exposed so the client can
// surface the final error and honour retry-after instead of reconnecting in a
// loop. Other transient credential and transport failures stay silent so the
// client reconnects with a full context resend.
func shouldExposeResponsesUpstreamError(errMsg *interfaces.ErrorMessage) bool {
	if errMsg == nil {
		return false
	}
	if coreauth.IsTerminalAuthError(errMsg.Error) ||
		coreauth.IsExplicitSchedulerRejection(errMsg.Error) ||
		isResponsesWebsocketTOSViolationError(errMsg) {
		return true
	}
	status := responsesWebsocketErrorStatus(errMsg)
	if status == http.StatusTooManyRequests ||
		isResponsesWebsocketQuotaOrCooldownError(errMsg.Error) ||
		isResponsesWebsocketOverloadError(errMsg) {
		return true
	}
	// Once credential selection ends, Codex needs the provider's final
	// rejection to report a missing model or a workspace policy decision.
	switch status {
	case http.StatusForbidden:
		if code, _ := clienterror.CodexAccessRejection([]byte(responsesWebsocketErrorBody(errMsg.Error)), nil); code != "" {
			return true
		}
	case http.StatusBadRequest, http.StatusNotFound:
		code, _ := clienterror.CodexErrorCodeAndType([]byte(responsesWebsocketErrorBody(errMsg.Error)))
		if code == "model_not_found" {
			return true
		}
	}
	return clienterror.IsRequestFault(status, errMsg.Error)
}

func isResponsesWebsocketTOSViolationError(errMsg *interfaces.ErrorMessage) bool {
	if errMsg == nil || errMsg.Error == nil {
		return false
	}
	if coreauth.IsTOSViolationError(errMsg.Error) {
		return true
	}
	if responsesWebsocketErrorStatus(errMsg) != http.StatusForbidden {
		return false
	}
	type tosViolationMarker interface {
		IsTerminalTOSViolation() bool
	}
	var marker tosViolationMarker
	if errors.As(errMsg.Error, &marker) && marker != nil && marker.IsTerminalTOSViolation() {
		return true
	}
	type errorCoder interface {
		ErrorCode() string
	}
	var ec errorCoder
	if errors.As(errMsg.Error, &ec) && ec != nil && strings.EqualFold(strings.TrimSpace(ec.ErrorCode()), "tos_violation") {
		return true
	}
	body := responsesWebsocketErrorBody(errMsg.Error)
	if body == "" {
		return false
	}
	if matched, _, _ := coreauth.ParseStructuredTOSViolationBody([]byte(body)); matched {
		return true
	}
	if ojson.Valid(body) {
		for _, path := range []string{"error.code", "code", "response.error.code", "body.error.code"} {
			if strings.EqualFold(strings.TrimSpace(ojson.Get(body, path).String()), "tos_violation") {
				return true
			}
		}
	}
	return false
}

func responsesWebsocketErrorBody(err error) string {
	if err == nil {
		return ""
	}
	body := strings.TrimSpace(err.Error())
	type responseBodyProvider interface {
		ResponseBody() []byte
	}
	var responseBody responseBodyProvider
	if errors.As(err, &responseBody) && responseBody != nil && len(responseBody.ResponseBody()) > 0 {
		body = strings.TrimSpace(string(responseBody.ResponseBody()))
	}
	return body
}

func isResponsesWebsocketOverloadJSONBody(body string) bool {
	if body == "" || !ojson.Valid(body) {
		return false
	}
	code, kind := clienterror.CodexErrorCodeAndType([]byte(body))
	switch code {
	case "server_is_overloaded", "policy_capacity_unavailable", "slow_down":
		return true
	}
	return kind == "service_unavailable_error"
}

const responsesWebsocketCanonicalOverloadMessage = "Our servers are currently overloaded. Please try again later."

const responsesWebsocketCanonicalOverloadBody = `{"error":{"message":"Our servers are currently overloaded. Please try again later.","type":"service_unavailable_error","code":"server_is_overloaded"}}`

func isResponsesWebsocketAllCoolingOverloadError(err error) bool {
	if err == nil || !coreauth.HasTrustedRetryDeadline(err) {
		return false
	}
	var authErr *coreauth.Error
	if !errors.As(err, &authErr) || authErr == nil ||
		!strings.EqualFold(strings.TrimSpace(authErr.Code), "auth_unavailable") {
		return false
	}
	for cur := errors.Unwrap(err); cur != nil; cur = errors.Unwrap(cur) {
		if candidate := responsesWebsocketErrorBody(cur); isResponsesWebsocketOverloadJSONBody(candidate) {
			return true
		}
		var innerAuthErr *coreauth.Error
		if errors.As(cur, &innerAuthErr) && innerAuthErr != nil {
			if msg := strings.TrimSpace(innerAuthErr.Message); isResponsesWebsocketOverloadJSONBody(msg) {
				return true
			}
		}
	}
	return false
}

func isResponsesWebsocketOverloadError(errMsg *interfaces.ErrorMessage) bool {
	if errMsg == nil || errMsg.Error == nil {
		return false
	}
	if isResponsesWebsocketOverloadJSONBody(responsesWebsocketErrorBody(errMsg.Error)) {
		return true
	}
	return isResponsesWebsocketAllCoolingOverloadError(errMsg.Error)
}

func responsesWebsocketOverloadCloseReason(errMsg *interfaces.ErrorMessage, payload []byte) string {
	if errMsg != nil && isResponsesWebsocketAllCoolingOverloadError(errMsg.Error) {
		return responsesWebsocketCanonicalOverloadMessage
	}
	if len(payload) > 0 && ojson.ValidBytes(payload) {
		if msg := strings.TrimSpace(ojson.GetBytesNoCopy(payload, "error.message").String()); msg != "" {
			return msg
		}
	}
	if errMsg != nil && errMsg.Error != nil {
		body := responsesWebsocketErrorBody(errMsg.Error)
		if body != "" && ojson.Valid(body) {
			for _, path := range []string{"error.message", "response.error.message", "body.error.message", "message"} {
				if msg := strings.TrimSpace(ojson.Get(body, path).String()); msg != "" {
					return msg
				}
			}
		}
	}
	return "server is overloaded"
}

func isResponsesWebsocketQuotaOrCooldownError(err error) bool {
	if err == nil {
		return false
	}
	type modelCooldownMarker interface {
		IsModelCooldown() bool
	}
	var mcm modelCooldownMarker
	if errors.As(err, &mcm) && mcm != nil && mcm.IsModelCooldown() {
		return true
	}
	var authErr *coreauth.Error
	if errors.As(err, &authErr) && authErr != nil && strings.EqualFold(strings.TrimSpace(authErr.Code), "model_cooldown") {
		return true
	}
	body := []byte(responsesWebsocketErrorBody(err))
	switch clienterror.ClassifyCodexLimit(body) {
	case clienterror.CodexAccountQuota, clienterror.CodexUsageLimit:
		return true
	}
	code, kind := clienterror.CodexErrorCodeAndType(body)
	return kind == "model_cooldown" || code == "model_cooldown"
}

func writeResponsesWebsocketTerminalError(
	writer *responsesWebsocketWriter,
	wsTimelineLog websocketTimelineAppender,
	errMsg *interfaces.ErrorMessage,
	payload []byte,
) ([]byte, bool, error) {
	isOverload := isResponsesWebsocketOverloadError(errMsg)
	if len(payload) == 0 {
		var errBuild error
		payload, errBuild = buildResponsesWebsocketErrorPayload(errMsg)
		if errBuild != nil {
			var closed bool
			if isOverload {
				closed, _ = writer.closeWithCloseFrame(websocket.CloseTryAgainLater, responsesWebsocketOverloadCloseReason(errMsg, nil))
			} else {
				closed, _ = writer.closeWithoutError()
			}
			return nil, closed, errBuild
		}
	} else if normalizedPayload, errNorm := normalizeResponsesWebsocketErrorPayload(payload, errMsg); errNorm == nil {
		payload = normalizedPayload
	}

	var wrote bool
	var errClose error
	if isOverload {
		wrote, errClose = writer.closeWithPayloadAndCloseFrame(payload, websocket.CloseTryAgainLater, responsesWebsocketOverloadCloseReason(errMsg, payload))
	} else {
		wrote, errClose = writer.closeWithPayload(payload)
	}
	if wrote && wsTimelineLog != nil {
		wsTimelineLog.Append("response", payload, time.Now())
	}
	if errClose != nil {
		return payload, wrote, errClose
	}
	return payload, wrote, websocket.ErrCloseSent
}

func shouldReplayResponsesWebsocketPinnedAuthFailure(errMsg *interfaces.ErrorMessage) bool {
	switch responsesWebsocketErrorStatus(errMsg) {
	case http.StatusUnauthorized, http.StatusTooManyRequests:
		return true
	default:
		return false
	}
}

func shouldReleaseResponsesWebsocketPinnedAuth(errMsg *interfaces.ErrorMessage) bool {
	if errMsg == nil || cliproxyexecutor.IsUpstreamWebsocketTurnError(errMsg.Error) {
		return false
	}
	var terminalReplay responsesWebsocketTerminalReplayError
	if errMsg.Error != nil && errors.As(errMsg.Error, &terminalReplay) {
		return false
	}
	switch responsesWebsocketErrorStatus(errMsg) {
	case http.StatusUnauthorized,
		http.StatusPaymentRequired,
		http.StatusForbidden,
		http.StatusTooManyRequests,
		http.StatusRequestTimeout,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
	}
	if errMsg.Error != nil {
		if clienterror.ClassifyCodexWebsocketError(errMsg.Error.Error()) == clienterror.CodexPreviousResponseNotFound {
			return true
		}
		msg := strings.ToLower(errMsg.Error.Error())
		switch {
		case strings.Contains(msg, "stream closed before response.completed"),
			strings.Contains(msg, "ws_failed"),
			strings.Contains(msg, "upstream stream closed before first payload"),
			strings.Contains(msg, "empty_stream"):
			return true
		}
	}
	return false
}

func shouldRetryResponsesWebsocketTranscriptReplay(errMsg *interfaces.ErrorMessage) bool {
	if errMsg == nil || errMsg.Error == nil {
		return false
	}
	if responsesWebsocketErrorRequiresInternalReplay(errMsg) {
		return true
	}
	switch clienterror.ClassifyCodexWebsocketError(errMsg.Error.Error()) {
	case clienterror.CodexWebsocketConnectionLimitReached:
		return true
	case clienterror.CodexPreviousResponseNotFound:
		status := responsesWebsocketErrorStatus(errMsg)
		return status == 0 || status == http.StatusBadRequest
	default:
		return false
	}
}

func shouldRetryResponsesWebsocketHTTPFallback(errMsg *interfaces.ErrorMessage) bool {
	return responsesWebsocketErrorStatus(errMsg) == http.StatusUpgradeRequired &&
		!responsesWebsocketErrorRequiresInternalReplay(errMsg)
}

func responsesWebsocketErrorRequiresInternalReplay(errMsg *interfaces.ErrorMessage) bool {
	if errMsg == nil || errMsg.Error == nil {
		return false
	}
	var terminalReplay responsesWebsocketTerminalReplayError
	if errors.As(errMsg.Error, &terminalReplay) {
		return false
	}
	return cliproxyexecutor.IsUpstreamWebsocketReplayRequired(errMsg.Error)
}

type responsesWebsocketTerminalReplayError struct {
	cause error
}

func (e responsesWebsocketTerminalReplayError) Error() string {
	return "upstream websocket reset before response completion"
}

func (e responsesWebsocketTerminalReplayError) Unwrap() error {
	return e.cause
}

func responsesWebsocketTerminalReplayFailure(errMsg *interfaces.ErrorMessage) *interfaces.ErrorMessage {
	var cause error
	var addon http.Header
	if errMsg != nil {
		cause = errMsg.Error
		addon = errMsg.Addon
	}
	return &interfaces.ErrorMessage{
		StatusCode: http.StatusBadGateway,
		Error:      responsesWebsocketTerminalReplayError{cause: cause},
		Addon:      addon,
	}
}

type responsesWebsocketOutput struct {
	codexClient bool
	indexed     map[int64]json.RawMessage
	done        []json.RawMessage
}

func (o *responsesWebsocketOutput) addDone(payload []byte, cacheTurn *responsesWebsocketToolCacheTurn) {
	item := ojson.GetBytesNoCopy(payload, "item")
	if !item.IsObject() {
		return
	}
	call := responsesWebsocketInputItemFromResult(item)
	if call.isCompleteToolCall() {
		cacheTurn.recordCall(call)
	} else if call.isNamedToolCall() {
		return
	}
	// Codex builds its incremental base in event order, including parallel tools.
	index := ojson.GetBytesNoCopy(payload, "output_index")
	if o.codexClient || !index.Exists() {
		o.done = append(o.done, json.RawMessage(item.Raw))
		return
	}
	if o.indexed == nil {
		o.indexed = make(map[int64]json.RawMessage)
	}
	o.indexed[index.Int()] = json.RawMessage(item.Raw)
}

func (o responsesWebsocketOutput) items() []json.RawMessage {
	if len(o.indexed) == 0 {
		return o.done
	}
	items := make([]json.RawMessage, 0, len(o.indexed)+len(o.done))
	for _, index := range slices.Sorted(maps.Keys(o.indexed)) {
		items = append(items, o.indexed[index])
	}
	return append(items, o.done...)
}

// Codex builds continuations from output_item.done in delivery order. Other
// clients use the final snapshot, which may contain a different set of items.
func (o responsesWebsocketOutput) complete(payload []byte, cacheTurn *responsesWebsocketToolCacheTurn) (frame, replay []byte) {
	items := o.items()
	output := ojson.GetBytesNoCopy(payload, "response.output")
	if len(items) > 0 {
		if !output.IsArray() || len(output.Array()) == 0 {
			replay = marshalResponsesWebsocketItems(items)
			return withResponsesWebsocketOutput(payload, replay), replay
		}
		if corrected, changed := reconcileResponsesWebsocketCompletionToolCalls(output, items); changed {
			payload = withResponsesWebsocketOutput(payload, corrected)
			output = ojson.GetBytesNoCopy(payload, "response.output")
		}
	}
	if o.codexClient || !output.IsArray() {
		return payload, marshalResponsesWebsocketItems(items)
	}
	cacheTurn.recordSnapshot(output)
	return payload, []byte(output.Raw)
}

func marshalResponsesWebsocketItems(items []json.RawMessage) []byte {
	if len(items) == 0 {
		return []byte("[]")
	}
	data, err := json.Marshal(items)
	if err != nil {
		return []byte("[]")
	}
	return data
}

func withResponsesWebsocketOutput(payload, restored []byte) []byte {
	doc := ojson.NewDoc(payload)
	if errSet := doc.SetRawBytes("response.output", restored); errSet != nil {
		return payload
	}
	return doc.Bytes()
}

func reconcileResponsesWebsocketCompletionToolCalls(output ojson.Result, done []json.RawMessage) ([]byte, bool) {
	collectedToolCalls := make(map[websocketToolKey]json.RawMessage)
	for _, raw := range done {
		call := responsesWebsocketInputItemFromResult(util.ParseGJSONBytesNoCopy(raw))
		if call.isNamedToolCall() {
			collectedToolCalls[call.tool] = raw
		}
	}
	if len(collectedToolCalls) == 0 {
		return nil, false
	}

	items := output.Array()
	reconciled := make([]json.RawMessage, 0, len(items))
	changed := false
	for _, item := range items {
		raw := json.RawMessage(item.Raw)
		call := responsesWebsocketInputItemFromResult(item)
		if call.isNamedToolCall() {
			collected := collectedToolCalls[call.tool]
			// A completed snapshot can label a custom tool as a function
			// with missing arguments (#4447). An intact call keeps its kind.
			if collected == nil && call.itemType == "function_call" && item.Get("arguments").Type == ojson.Null {
				collected = collectedToolCalls[websocketToolKey{"custom_tool_call_output", call.tool.callID}]
			}
			if collected != nil && !bytes.Equal(raw, collected) {
				raw = collected
				changed = true
			}
		}
		reconciled = append(reconciled, raw)
	}
	if !changed {
		return nil, false
	}

	marshaledOutput, errMarshal := json.Marshal(reconciled)
	if errMarshal != nil {
		return nil, false
	}
	return marshaledOutput, true
}

func (item responsesWebsocketInputItem) isNamedToolCall() bool {
	return item.itemType == "function_call" || item.itemType == "custom_tool_call"
}

func (item responsesWebsocketInputItem) isCompleteToolCall() bool {
	if item.tool.callID == "" {
		return false
	}
	switch item.itemType {
	case "function_call":
		return strings.TrimSpace(ojson.Get(item.raw, "name").Str) != "" && ojson.Get(item.raw, "arguments").Type == ojson.String
	case "custom_tool_call":
		return strings.TrimSpace(ojson.Get(item.raw, "name").Str) != "" && ojson.Get(item.raw, "input").Type == ojson.String
	case "local_shell_call":
		return ojson.Get(item.raw, "action").IsObject()
	case "tool_search_call":
		return ojson.Get(item.raw, "arguments").Exists()
	default:
		return false
	}
}

func websocketJSONPayloadsFromChunk(chunk []byte) [][]byte {
	payloads := make([][]byte, 0, 2)
	lines := bytes.Split(chunk, []byte("\n"))
	for i := range lines {
		line := bytes.TrimSpace(lines[i])
		if len(line) == 0 || bytes.HasPrefix(line, []byte("event:")) {
			continue
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			line = bytes.TrimSpace(line[len("data:"):])
		}
		if len(line) == 0 || bytes.Equal(line, []byte(wsDoneMarker)) {
			continue
		}
		if json.Valid(line) {
			payloads = append(payloads, bytes.Clone(line))
		}
	}

	if len(payloads) > 0 {
		return payloads
	}

	trimmed := bytes.TrimSpace(chunk)
	if bytes.HasPrefix(trimmed, []byte("data:")) {
		trimmed = bytes.TrimSpace(trimmed[len("data:"):])
	}
	if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte(wsDoneMarker)) && json.Valid(trimmed) {
		payloads = append(payloads, bytes.Clone(trimmed))
	}
	return payloads
}

func buildResponsesWebsocketErrorPayload(errMsg *interfaces.ErrorMessage) ([]byte, error) {
	status := http.StatusInternalServerError
	errText := http.StatusText(status)
	if errMsg != nil {
		if code := responsesWebsocketErrorStatus(errMsg); code > 0 {
			status = code
			errText = http.StatusText(status)
		}
		if !coreauth.HasExplicitSchedulerHTTPStatus(errMsg.Error) && isResponsesWebsocketQuotaOrCooldownError(errMsg.Error) && (status <= 0 || status >= http.StatusInternalServerError) {
			status = http.StatusTooManyRequests
			errText = http.StatusText(status)
		}
		if errMsg.Error != nil && strings.TrimSpace(errMsg.Error.Error()) != "" {
			errText = errMsg.Error.Error()
		}
	}

	var errCause error
	if errMsg != nil {
		errCause = errMsg.Error
	}
	body := handlers.BuildErrorResponseBodyWithError(status, errText, errCause)
	if isResponsesWebsocketAllCoolingOverloadError(errCause) {
		// Return a canonical sanitized overload error object rather than copying
		// a raw historical error payload captured from another caller's request.
		body = []byte(responsesWebsocketCanonicalOverloadBody)
	}
	payloadDoc := ojson.NewDoc([]byte(`{}`))
	if errSet := payloadDoc.Set("type", wsEventTypeError); errSet != nil {
		return nil, errSet
	}
	if errSet := payloadDoc.Set("status", status); errSet != nil {
		return nil, errSet
	}

	trustedDeadline := false
	var safeHeaders http.Header
	if errMsg != nil {
		headersDoc := ojson.NewDoc([]byte(`{}`))
		hasHeaders := false
		seenHeaders := make(map[string]struct{})
		trustedDeadline = coreauth.HasTrustedRetryDeadline(errMsg.Error)
		safeHeaders = coreauth.SafeResponseHeaders(errMsg.Error)
		addHeader := func(key, value string, skipTrustedRetryAfter bool) error {
			key = strings.TrimSpace(key)
			value = strings.TrimSpace(value)
			if key == "" || value == "" {
				return nil
			}
			canonical := http.CanonicalHeaderKey(key)
			if skipTrustedRetryAfter && trustedDeadline && isResponsesWebsocketRetryAfterHeader(canonical) {
				return nil
			}
			if _, exists := seenHeaders[canonical]; exists {
				return nil
			}
			headerPath := strings.ReplaceAll(strings.ReplaceAll(key, `\\`, `\\\\`), ".", `\\.`)
			if errSet := headersDoc.Set(headerPath, value); errSet != nil {
				return errSet
			}
			seenHeaders[canonical] = struct{}{}
			hasHeaders = true
			return nil
		}
		for key, values := range safeHeaders {
			if len(values) == 0 {
				continue
			}
			if errSet := addHeader(key, values[0], false); errSet != nil {
				return nil, errSet
			}
		}
		for key, values := range errMsg.Addon {
			if len(values) == 0 {
				continue
			}
			if errSet := addHeader(key, values[0], true); errSet != nil {
				return nil, errSet
			}
		}
		if !trustedDeadline {
			bodyHeaders := clienterror.CodexWebsocketErrorHeaders(body)
			for _, name := range []string{"retry-after", "retry-after-ms"} {
				if errSet := addHeader(name, bodyHeaders.Get(name), true); errSet != nil {
					return nil, errSet
				}
			}
		}
		if hasHeaders {
			if errSet := payloadDoc.SetRawBytes("headers", headersDoc.Bytes()); errSet != nil {
				return nil, errSet
			}
		}
	}

	isTOS := isResponsesWebsocketTOSViolationError(errMsg)
	hasErrorField := false
	var errObjBytes []byte
	if len(body) > 0 && json.Valid(body) {
		if extracted, ok := extractResponsesWebsocketErrorObject(body, status); ok {
			errObjBytes = extracted
			if isTOS {
				errObjBytes = []byte(util.RedactCredentialSecrets(string(errObjBytes)))
			}
			if errSet := payloadDoc.SetRawBytes("error", errObjBytes); errSet != nil {
				return nil, errSet
			}
			if trustedDeadline {
				if errReconcile := reconcileResponsesWebsocketErrorRetryAfterDoc(payloadDoc, "error.headers", safeHeaders); errReconcile != nil {
					return nil, errReconcile
				}
			}
			if errNorm := normalizeResponsesWebsocketErrorDoc(payloadDoc, "error", status); errNorm != nil {
				return nil, errNorm
			}
			hasErrorField = true
		}
	}

	if !hasErrorField {
		if errSet := payloadDoc.Set("error.type", "server_error"); errSet != nil {
			return nil, errSet
		}
		if errSet := payloadDoc.Set("error.message", errText); errSet != nil {
			return nil, errSet
		}
	}

	if isTOS {
		if errTOS := applyResponsesWebsocketTOSViolationDoc(payloadDoc, "error", errCause, body, errObjBytes, errText); errTOS != nil {
			return nil, errTOS
		}
	}

	var turnErr *cliproxyexecutor.UpstreamWebsocketTurnError
	if errMsg != nil && errors.As(errMsg.Error, &turnErr) && turnErr.EventID != "" {
		if errSet := payloadDoc.Set("error.event_id", turnErr.EventID); errSet != nil {
			return nil, errSet
		}
	}
	return payloadDoc.Bytes(), nil
}

func isResponsesWebsocketRetryAfterHeader(canonical string) bool {
	return canonical == "Retry-After" || canonical == "Retry-After-Ms"
}

func responsesWebsocketHeaderValue(headers http.Header, canonicalTarget string) string {
	if len(headers) == 0 {
		return ""
	}
	if val := strings.TrimSpace(headers.Get(canonicalTarget)); val != "" {
		return val
	}
	for key, values := range headers {
		if len(values) == 0 || http.CanonicalHeaderKey(strings.TrimSpace(key)) != canonicalTarget {
			continue
		}
		if val := strings.TrimSpace(values[0]); val != "" {
			return val
		}
	}
	return ""
}

// Replace existing retry hints at path with the selected backoff for this turn.
func reconcileResponsesWebsocketErrorRetryAfterDoc(payloadDoc *ojson.Doc, path string, headers http.Header) error {
	headersNode := payloadDoc.Get(path)
	if !headersNode.IsObject() {
		return nil
	}
	var staleKeys []string
	remaining := 0
	headersNode.ForEach(func(key, _ ojson.Result) bool {
		name := key.String()
		if isResponsesWebsocketRetryAfterHeader(http.CanonicalHeaderKey(strings.TrimSpace(name))) {
			staleKeys = append(staleKeys, name)
		} else {
			remaining++
		}
		return true
	})
	if len(staleKeys) == 0 {
		return nil
	}

	retryAfter := responsesWebsocketHeaderValue(headers, "Retry-After")
	retryAfterMs := responsesWebsocketHeaderValue(headers, "Retry-After-Ms")
	if remaining == 0 && retryAfter == "" && retryAfterMs == "" {
		return payloadDoc.Delete(path)
	}

	for _, name := range staleKeys {
		escaped := strings.ReplaceAll(strings.ReplaceAll(name, `\`, `\\`), ".", `\.`)
		if errDel := payloadDoc.Delete(path + "." + escaped); errDel != nil {
			return errDel
		}
	}
	if retryAfter != "" {
		if errSet := payloadDoc.Set(path+".retry-after", retryAfter); errSet != nil {
			return errSet
		}
	}
	if retryAfterMs != "" {
		if errSet := payloadDoc.Set(path+".retry-after-ms", retryAfterMs); errSet != nil {
			return errSet
		}
	}
	return nil
}

func applyResponsesWebsocketTOSViolationDoc(payloadDoc *ojson.Doc, errorPath string, errCause error, rawBody []byte, errObjRaw []byte, fallbackMsg string) error {
	if errSet := payloadDoc.Set(errorPath+".code", "tos_violation"); errSet != nil {
		return errSet
	}
	errType := ""
	msg := ""
	existingAppeal := ""
	if len(errObjRaw) > 0 {
		var fieldsBuf [3]ojson.Result
		fields := ojson.GetManyBytesNoCopy(fieldsBuf[:0], errObjRaw, "type", "message", "appeal_url")
		errType = strings.Clone(strings.TrimSpace(fields[0].String()))
		msg = strings.Clone(strings.TrimSpace(fields[1].String()))
		existingAppeal = strings.Clone(strings.TrimSpace(fields[2].String()))
	}
	if errType == "" || errType == "server_error" {
		if errSet := payloadDoc.Set(errorPath+".type", "permission_error"); errSet != nil {
			return errSet
		}
	}
	if errSet := payloadDoc.Set(errorPath+".retryable", false); errSet != nil {
		return errSet
	}

	appealURL, _ := coreauth.TOSAppealMetadata(errCause)
	if appealURL == "" && len(rawBody) > 0 {
		_, appealURL, _ = coreauth.ParseStructuredTOSViolationBody(rawBody)
	}
	if appealURL == "" && len(errObjRaw) > 0 {
		_, appealURL, _ = coreauth.ParseStructuredTOSViolationBody(errObjRaw)
	}
	if appealURL == "" {
		appealURL = existingAppeal
	}
	appealURL = strings.TrimSpace(util.RedactCredentialSecrets(appealURL))
	if appealURL != "" && appealURL != existingAppeal {
		if errSet := payloadDoc.Set(errorPath+".appeal_url", appealURL); errSet != nil {
			return errSet
		}
	}

	if msg == "" {
		msg = strings.TrimSpace(fallbackMsg)
		if msg == "" || ojson.Valid(msg) {
			msg = "account suspended for TOS_VIOLATION"
		}
	}
	msg = strings.TrimSpace(util.RedactCredentialSecrets(msg))
	if appealURL != "" && !strings.Contains(msg, appealURL) {
		msg = msg + " (appeal: " + appealURL + ")"
	}
	if errSet := payloadDoc.Set(errorPath+".message", msg); errSet != nil {
		return errSet
	}
	return nil
}

// extractResponsesWebsocketErrorObject extracts an error JSON object from an
// upstream error body, unwrapping response.error envelopes and Google-style
// single-element arrays when needed.
func extractResponsesWebsocketErrorObject(body []byte, status int) ([]byte, bool) {
	if status == http.StatusForbidden {
		if detail := ojson.GetBytesNoCopy(body, "detail"); detail.Get("code").Str != "" {
			return []byte(detail.Raw), true
		}
	}
	errorNode := ojson.GetBytesNoCopy(body, "error")
	if errorNode.Exists() {
		if errorNode.IsObject() {
			return []byte(errorNode.Raw), true
		}
		return nil, false
	}
	for _, path := range []string{"response.error", "body.error"} {
		if nested := ojson.GetBytesNoCopy(body, path); nested.IsObject() {
			return []byte(nested.Raw), true
		}
	}
	root := util.ParseGJSONBytesNoCopy(body)
	if root.IsObject() {
		return body, true
	}
	if root.IsArray() && len(root.Array()) == 1 {
		firstError := ojson.GetBytesNoCopy(body, "0.error")
		if firstError.Exists() && firstError.IsObject() {
			return []byte(firstError.Raw), true
		}
		firstRespError := ojson.GetBytesNoCopy(body, "0.response.error")
		if firstRespError.Exists() && firstRespError.IsObject() {
			return []byte(firstRespError.Raw), true
		}
	}
	return nil, false
}

// Codex reads the plan error from error.type on a 429 and accepts a string
// or null for error.code. Normalize both relayed and locally built frames here.
func normalizeResponsesWebsocketErrorDoc(doc *ojson.Doc, path string, status int) error {
	if status == http.StatusForbidden {
		clienterror.RemoveCodexIdentityHeaders(doc)
	}
	node := doc.Get(path)
	code := node.Get("code")
	switch code.Type {
	case ojson.Null:
		return nil
	case ojson.String:
		// Map the executor's context error to the code Codex uses for compaction.
		if code.Str == "context_too_large" && (status == 0 || status == http.StatusBadRequest) {
			return doc.Set(path+".code", "context_length_exceeded")
		}
		if path == "error" && status == http.StatusTooManyRequests && node.Get("type").String() == "" {
			switch code.Str {
			case "usage_not_included", "usage_limit_reached":
				return doc.Set("error.type", code.Str)
			}
		}
		return nil
	}
	if name := node.Get("status"); name.Type == ojson.String && strings.TrimSpace(name.Str) != "" {
		return doc.Set(path+".code", strings.TrimSpace(name.Str))
	}
	if code.Type == ojson.Number || code.Type == ojson.True || code.Type == ojson.False {
		return doc.Set(path+".code", code.Raw)
	}
	return doc.Delete(path + ".code")
}

// Codex decodes these provider errors by code alone. Adding an HTTP status
// selects a different decoder and can change the client's retry decision.
func codexHandlesStatuslessError(code string) bool {
	switch code {
	case "usage_not_included", "insufficient_quota", "credit_balance_exhausted",
		"api_key_spend_limit_exceeded", "project_spend_limit_exceeded", "organization_spend_limit_exceeded",
		"invalid_prompt", "context_length_exceeded", "budget_reached", "model_not_found",
		"invalid_access_program", "unsupported_access_program", "access_program_not_enabled",
		"inference_hook_denied", "bio_policy", "cyber_policy", "misalignment_policy_violation", "content_policy_violation",
		"audio_too_large", "audio_too_short", "invalid_audio", "invalid_audio_data", "invalid_audio_format", "missing_audio_sample_rate",
		"server_is_overloaded", "policy_capacity_unavailable", "flex_unavailable":
		return true
	default:
		return false
	}
}

// A provider rejection can precede response.created. Once output starts,
// every terminal frame belongs to the visible turn.
func shouldRelayResponsesWebsocketError(payload []byte, outputSent bool) bool {
	if len(payload) == 0 {
		return false
	}
	if outputSent {
		return true
	}
	code, _ := clienterror.CodexErrorCodeAndType(payload)
	return codexHandlesStatuslessError(code) && clienterror.CodexErrorStatus(payload) == 0
}

func responsesWebsocketEventStatus(node ojson.Result, inferred int) int {
	code := node.Get("code").String()
	if codexHandlesStatuslessError(code) {
		return 0
	}
	if code == "slow_down" || node.Get("type").String() == "service_unavailable_error" {
		return http.StatusServiceUnavailable
	}
	switch inferred {
	case http.StatusBadRequest, http.StatusTooManyRequests:
		return inferred
	default:
		return 0
	}
}

func normalizeResponsesWebsocketErrorPayload(payload []byte, errMsg *interfaces.ErrorMessage) ([]byte, error) {
	if len(payload) == 0 || !json.Valid(payload) {
		return payload, nil
	}
	payloadDoc := ojson.NewDoc(payload)
	eventType := payloadDoc.Get("type").String()
	status := clienterror.CodexErrorStatus(payload)
	errorPath := "error"
	switch {
	case eventType == wsEventTypeFailed:
		// Codex reads failed responses from the original response envelope.
		errorPath = "response.error"
	case status == http.StatusForbidden:
		if payloadDoc.Get("detail.code").Str != "" {
			errorPath = "detail"
		} else if code, fromHeader := clienterror.CodexAccessRejection(payload, nil); fromHeader {
			_ = payloadDoc.Set("error.code", code)
		}
	}
	errorNode := payloadDoc.Get(errorPath)
	isTOS := isResponsesWebsocketTOSViolationError(errMsg)
	accountQuota := clienterror.ClassifyCodexLimit(payload) == clienterror.CodexAccountQuota
	var promoted *ojson.Doc
	if !errorNode.IsObject() {
		promoted = clienterror.CodexErrorBody(payload)
		if promoted == nil && (isTOS || accountQuota) {
			return buildResponsesWebsocketErrorPayload(errMsg)
		}
	}
	if promoted != nil {
		// Preserve event metadata and remove the fields moved into the error object.
		var moved []string
		switch {
		case payloadDoc.Get("body.error").Exists():
			moved = []string{"body"}
		case eventType == wsEventTypeError && payloadDoc.Get("response.error").Exists():
			moved = []string{"response"}
		case eventType == wsEventTypeFailed:
			moved = []string{"error"}
		case errorNode.Type == ojson.Null:
			moved = []string{"code", "message", "error_type", "param", "resets_at", "resets_in_seconds"}
		}
		for _, key := range moved {
			if errDel := payloadDoc.Delete(key); errDel != nil {
				return nil, errDel
			}
		}
		errorNode = promoted.Get("error")
	}

	rawErr := []byte(errorNode.Raw)
	if isTOS {
		rawErr = []byte(util.RedactCredentialSecrets(string(rawErr)))
	}
	if promoted != nil || isTOS {
		if errSet := payloadDoc.SetRawBytes(errorPath, rawErr); errSet != nil {
			return nil, errSet
		}
	}
	if accountQuota {
		status = http.StatusTooManyRequests
	} else if eventType == wsEventTypeError && status == 0 {
		status = responsesWebsocketEventStatus(errorNode, responsesWebsocketErrorStatus(errMsg))
	}
	// Codex decodes status and status_code as aliases for one numeric field.
	if accountQuota || (eventType == wsEventTypeError && status > 0) {
		key := "status"
		if payloadDoc.Get("status_code").Exists() && !payloadDoc.Get("status").Exists() {
			key = "status_code"
		} else if errDel := payloadDoc.Delete("status_code"); errDel != nil {
			return nil, errDel
		}
		if errSet := payloadDoc.Set(key, status); errSet != nil {
			return nil, errSet
		}
	}
	if errNorm := normalizeResponsesWebsocketErrorDoc(payloadDoc, errorPath, status); errNorm != nil {
		return nil, errNorm
	}
	var cause error
	if errMsg != nil {
		cause = errMsg.Error
	}
	if isTOS {
		if errTOS := applyResponsesWebsocketTOSViolationDoc(payloadDoc, errorPath, cause, payload, rawErr, ""); errTOS != nil {
			return nil, errTOS
		}
	}
	// Moving a wrapped error to the top level also moves its retry hints.
	// A pool-wide deadline takes precedence over all per-credential hints.
	trustedDeadline := coreauth.HasTrustedRetryDeadline(cause)
	if trustedDeadline || promoted != nil {
		var retryHeaders http.Header
		if trustedDeadline {
			retryHeaders = coreauth.SafeResponseHeaders(cause)
		} else {
			retryHeaders = clienterror.CodexWebsocketErrorHeaders(payload)
		}
		if errReconcile := reconcileResponsesWebsocketErrorRetryAfterDoc(payloadDoc, "headers", nil); errReconcile != nil {
			return nil, errReconcile
		}
		for _, path := range []string{"error.headers", "response.error.headers"} {
			if errReconcile := reconcileResponsesWebsocketErrorRetryAfterDoc(payloadDoc, path, retryHeaders); errReconcile != nil {
				return nil, errReconcile
			}
		}
		for _, canonical := range []string{"Retry-After", "Retry-After-Ms"} {
			if value := responsesWebsocketHeaderValue(retryHeaders, canonical); value != "" {
				path := "headers." + canonical
				if errorPath == "response.error" {
					path = errorPath + ".headers." + strings.ToLower(canonical)
				}
				if errSet := payloadDoc.Set(path, value); errSet != nil {
					return nil, errSet
				}
			}
		}
	}
	return payloadDoc.Bytes(), nil
}

func writeResponsesWebsocketError(writer *responsesWebsocketWriter, wsTimelineLog websocketTimelineAppender, errMsg *interfaces.ErrorMessage) ([]byte, error) {
	payload, errBuild := buildResponsesWebsocketErrorPayload(errMsg)
	if errBuild != nil {
		return nil, errBuild
	}
	return payload, writeResponsesWebsocketPayload(writer, wsTimelineLog, payload, time.Now())
}
