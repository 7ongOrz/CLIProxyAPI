package executor

import (
	"context"
	"sync/atomic"
)

type downstreamWebsocketContextKey struct{}
type requiredUpstreamTransportKey struct{}
type upstreamAttemptTrackerContextKey struct{}
type localWebsocketTurnTrackerContextKey struct{}
type duplexWebsocketTerminalErrorTrackerContextKey struct{}
type continuityWaitObserverContextKey struct{}

const (
	upstreamHTTP      = "http"
	upstreamWebsocket = "websocket"
)

// ContinuityWaitObserver notifies a downstream transport when a real continuity wait starts and ends.
type ContinuityWaitObserver interface {
	OnContinuityWaitStart()
	OnContinuityWaitEnd()
}

type upstreamAttemptTracker struct {
	attempted atomic.Bool
	model     atomic.Pointer[string]
}

type localWebsocketTurnTracker struct {
	executed atomic.Bool
}

type duplexWebsocketTerminalErrorTracker struct {
	sentSeq     atomic.Uint64
	terminalSeq atomic.Uint64
}

// WithDownstreamWebsocket marks the current request as coming from a downstream websocket connection.
func WithDownstreamWebsocket(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, downstreamWebsocketContextKey{}, true)
}

// DownstreamWebsocket reports whether the current request originates from a downstream websocket connection.
func DownstreamWebsocket(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	raw := ctx.Value(downstreamWebsocketContextKey{})
	enabled, ok := raw.(bool)
	return ok && enabled
}

// WithoutWebsocketTransport returns a child context detached from outer downstream
// websocket transport state and per-turn attempt/local-turn trackers while preserving
// cancellation, auth, tracing, and usage values.
func WithoutWebsocketTransport(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = context.WithValue(ctx, downstreamWebsocketContextKey{}, false)
	ctx = context.WithValue(ctx, requiredUpstreamTransportKey{}, nil)
	ctx = context.WithValue(ctx, websocketInputKey{}, nil)
	ctx = context.WithValue(ctx, localWebsocketTurnTrackerContextKey{}, nil)
	ctx = context.WithValue(ctx, duplexWebsocketTerminalErrorTrackerContextKey{}, nil)
	ctx = context.WithValue(ctx, upstreamAttemptTrackerContextKey{}, nil)
	ctx = context.WithValue(ctx, continuityWaitObserverContextKey{}, nil)
	return ctx
}

// WithRequiredUpstreamWebsocket marks a request whose incremental context is valid only on the current upstream websocket.
func WithRequiredUpstreamWebsocket(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, requiredUpstreamTransportKey{}, upstreamWebsocket)
}

// RequiredUpstreamWebsocket reports whether falling back to an HTTP upstream would lose request context.
func RequiredUpstreamWebsocket(ctx context.Context) bool {
	return ctx != nil && ctx.Value(requiredUpstreamTransportKey{}) == upstreamWebsocket
}

// WithRequiredUpstreamHTTP pins a websocket fallback turn to HTTP across executor selection.
func WithRequiredUpstreamHTTP(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, requiredUpstreamTransportKey{}, upstreamHTTP)
}

// RequiredUpstreamHTTP reports whether the handler already selected HTTP for this turn.
func RequiredUpstreamHTTP(ctx context.Context) bool {
	return ctx != nil && ctx.Value(requiredUpstreamTransportKey{}) == upstreamHTTP
}

// WithUpstreamAttemptTracker installs a fresh tracker for one provider execution attempt.
func WithUpstreamAttemptTracker(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, upstreamAttemptTrackerContextKey{}, &upstreamAttemptTracker{})
}

// MarkUpstreamAttempt records that the provider execution reached an upstream transport boundary.
func MarkUpstreamAttempt(ctx context.Context) {
	if ctx == nil {
		return
	}
	tracker, ok := ctx.Value(upstreamAttemptTrackerContextKey{}).(*upstreamAttemptTracker)
	if !ok || tracker == nil {
		return
	}
	tracker.attempted.Store(true)
}

// UpstreamAttempted reports whether the tracked provider execution reached an upstream transport boundary.
func UpstreamAttempted(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	tracker, ok := ctx.Value(upstreamAttemptTrackerContextKey{}).(*upstreamAttemptTracker)
	return ok && tracker != nil && tracker.attempted.Load()
}

// SetUpstreamAttemptModel records a provider-selected model for this attempt.
func SetUpstreamAttemptModel(ctx context.Context, model string) {
	if ctx != nil {
		if tracker, ok := ctx.Value(upstreamAttemptTrackerContextKey{}).(*upstreamAttemptTracker); ok && tracker != nil {
			tracker.model.Store(&model)
		}
	}
}

// UpstreamAttemptModel reports the provider-selected model, if any.
func UpstreamAttemptModel(ctx context.Context) string {
	if ctx != nil {
		if tracker, ok := ctx.Value(upstreamAttemptTrackerContextKey{}).(*upstreamAttemptTracker); ok && tracker != nil {
			if model := tracker.model.Load(); model != nil {
				return *model
			}
		}
	}
	return ""
}

// WithLocalWebsocketTurnTracker installs a tracker that records when a downstream
// websocket turn was fulfilled locally over HTTP rather than establishing or
// owning an upstream websocket response.
func WithLocalWebsocketTurnTracker(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, localWebsocketTurnTrackerContextKey{}, &localWebsocketTurnTracker{})
}

// MarkLocalWebsocketTurn records that the current downstream websocket turn was
// answered locally without creating an upstream websocket response.
func MarkLocalWebsocketTurn(ctx context.Context) {
	if ctx == nil {
		return
	}
	tracker, ok := ctx.Value(localWebsocketTurnTrackerContextKey{}).(*localWebsocketTurnTracker)
	if !ok || tracker == nil {
		return
	}
	tracker.executed.Store(true)
}

// ResetLocalWebsocketTurn clears the local websocket turn marker before a new auth attempt.
func ResetLocalWebsocketTurn(ctx context.Context) {
	if ctx == nil {
		return
	}
	tracker, ok := ctx.Value(localWebsocketTurnTrackerContextKey{}).(*localWebsocketTurnTracker)
	if !ok || tracker == nil {
		return
	}
	tracker.executed.Store(false)
}

// LocalWebsocketTurnExecuted reports whether the current downstream websocket turn
// was fulfilled locally rather than on an upstream websocket.
func LocalWebsocketTurnExecuted(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	tracker, ok := ctx.Value(localWebsocketTurnTrackerContextKey{}).(*localWebsocketTurnTracker)
	return ok && tracker != nil && tracker.executed.Load()
}

// WithDuplexWebsocketTerminalErrorTracker tracks the exact terminal error
// frame so an earlier local rejection stays in-band.
func WithDuplexWebsocketTerminalErrorTracker(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, duplexWebsocketTerminalErrorTrackerContextKey{}, &duplexWebsocketTerminalErrorTracker{})
}

// RecordDuplexWebsocketDataChunk numbers chunks before delivery. A terminal
// error is either accounted for on this chunk or paired with a following Err.
func RecordDuplexWebsocketDataChunk(ctx context.Context, terminalError bool) {
	if ctx == nil {
		return
	}
	tracker, ok := ctx.Value(duplexWebsocketTerminalErrorTrackerContextKey{}).(*duplexWebsocketTerminalErrorTracker)
	if !ok || tracker == nil {
		return
	}
	seq := tracker.sentSeq.Add(1)
	if terminalError {
		tracker.terminalSeq.Store(seq)
	}
}

// ResetDuplexWebsocketTerminalErrorTracker resets the per-chunk sequence
// counters before a new auth attempt.
func ResetDuplexWebsocketTerminalErrorTracker(ctx context.Context) {
	if ctx == nil {
		return
	}
	tracker, ok := ctx.Value(duplexWebsocketTerminalErrorTrackerContextKey{}).(*duplexWebsocketTerminalErrorTracker)
	if !ok || tracker == nil {
		return
	}
	tracker.sentSeq.Store(0)
	tracker.terminalSeq.Store(0)
}

// IsDuplexWebsocketTerminalErrorChunk identifies the terminal error by its 1-based sequence number.
func IsDuplexWebsocketTerminalErrorChunk(ctx context.Context, chunkSeq uint64) bool {
	if ctx == nil || chunkSeq == 0 {
		return false
	}
	tracker, ok := ctx.Value(duplexWebsocketTerminalErrorTrackerContextKey{}).(*duplexWebsocketTerminalErrorTracker)
	return ok && tracker != nil && tracker.terminalSeq.Load() == chunkSeq
}

// WithContinuityWaitObserver attaches an observer notified only while a real continuity wait is active.
func WithContinuityWaitObserver(ctx context.Context, observer ContinuityWaitObserver) context.Context {
	if observer == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, continuityWaitObserverContextKey{}, observer)
}

// NotifyContinuityWaitStart notifies any attached observer that a real continuity wait has started.
func NotifyContinuityWaitStart(ctx context.Context) {
	if ctx == nil {
		return
	}
	if observer, ok := ctx.Value(continuityWaitObserverContextKey{}).(ContinuityWaitObserver); ok && observer != nil {
		observer.OnContinuityWaitStart()
	}
}

// NotifyContinuityWaitEnd notifies any attached observer that a continuity wait has ended.
func NotifyContinuityWaitEnd(ctx context.Context) {
	if ctx == nil {
		return
	}
	if observer, ok := ctx.Value(continuityWaitObserverContextKey{}).(ContinuityWaitObserver); ok && observer != nil {
		observer.OnContinuityWaitEnd()
	}
}
