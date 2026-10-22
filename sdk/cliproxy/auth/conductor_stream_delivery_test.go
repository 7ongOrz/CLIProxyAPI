package auth

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

type deliveryReconcileResultHook struct {
	NoopHook
	results chan Result
}

func (h *deliveryReconcileResultHook) OnResult(_ context.Context, result Result) {
	select {
	case h.results <- result:
	default:
	}
}

func TestWrapStreamResultFragmentedTerminalChunkReconcilesOnEarlyCancel(t *testing.T) {
	hook := &deliveryReconcileResultHook{results: make(chan Result, 4)}
	manager := NewManager(nil, nil, hook)
	auth := &Auth{ID: "auth-fragmented-terminal", Provider: "plugin-provider", Status: StatusActive}

	deliveryCtx, finishDelivery := coreusage.WithStreamDelivery(context.Background())
	ctx, cancel := context.WithCancel(deliveryCtx)
	defer cancel()

	remaining := make(chan cliproxyexecutor.StreamChunk, 3)
	remaining <- cliproxyexecutor.StreamChunk{
		Payload: []byte("event: response.completed\ndata: {\"type\":\"response."),
	}
	remaining <- cliproxyexecutor.StreamChunk{
		Payload: []byte("completed\",\"response\":{\"id\":\"resp_frag_1\",\"status\":\"completed\"}}\n\n"),
	}
	// Keep remaining open after the fragmented terminal chunks to simulate upstream
	// teardown lag while downstream completes early.

	res := manager.wrapStreamResultWithCancel(
		ctx,
		ctx,
		auth,
		"plugin-provider",
		"test-model",
		"test-model",
		nil,
		nil,
		remaining,
		OAuthModelAliasResult{},
		true,
		cliproxyexecutor.Options{Stream: true},
		1,
		nil,
	)

	for range 2 {
		select {
		case chunk, ok := <-res.Chunks:
			if !ok || len(chunk.Payload) == 0 {
				t.Fatalf("unexpected chunk = (%+v, ok=%v)", chunk, ok)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out reading fragmented terminal chunks")
		}
	}

	// Downstream reassembled response.completed, delivered it, and cancels early.
	finishDelivery(nil)
	cancel()

	for range res.Chunks {
	}

	select {
	case recorded := <-hook.results:
		if !recorded.Success || !recorded.CompletedResponse || recorded.AuthID != auth.ID {
			t.Fatalf("recorded result = %+v, want Success=true CompletedResponse=true AuthID=%q", recorded, auth.ID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for recordExecutionResult after fragmented terminal chunk")
	}
}

func TestStreamCompletionTrackerFragments(t *testing.T) {
	t.Run("split_with_trailing_newline", func(t *testing.T) {
		var tracker streamCompletionTracker
		comp, incomp := tracker.Observe([]byte("dat"))
		if comp || incomp {
			t.Fatalf("fragment 1 = (%v, %v), want (false, false)", comp, incomp)
		}
		comp, incomp = tracker.Observe([]byte("a: {\"type\":\"response."))
		if comp || incomp {
			t.Fatalf("fragment 2 = (%v, %v), want (false, false)", comp, incomp)
		}
		comp, incomp = tracker.Observe([]byte("completed\",\"response\":{\"status\":\"completed\"}}\n\n"))
		if !comp || incomp {
			t.Fatalf("fragment 3 = (%v, %v), want (true, false)", comp, incomp)
		}
	})

	t.Run("split_without_trailing_newline", func(t *testing.T) {
		var tracker streamCompletionTracker
		comp, incomp := tracker.Observe([]byte("data: {\"type\":\"response."))
		if comp || incomp {
			t.Fatalf("fragment 1 = (%v, %v), want (false, false)", comp, incomp)
		}
		comp, incomp = tracker.Observe([]byte("completed\",\"response\":{\"status\":\"completed\"}}"))
		if !comp || incomp {
			t.Fatalf("fragment 2 = (%v, %v), want (true, false)", comp, incomp)
		}
	})

	t.Run("split_incomplete_terminal", func(t *testing.T) {
		var tracker streamCompletionTracker
		comp, incomp := tracker.Observe([]byte("data: {\"type\":\"response.in"))
		if comp || incomp {
			t.Fatalf("fragment 1 = (%v, %v), want (false, false)", comp, incomp)
		}
		comp, incomp = tracker.Observe([]byte("complete\",\"response\":{\"status\":\"incomplete\"}}\n"))
		if comp || !incomp {
			t.Fatalf("fragment 2 = (%v, %v), want (false, true)", comp, incomp)
		}
	})
}

func TestWrapStreamResultIncompleteTerminalReconcilesOnEarlyCancel(t *testing.T) {
	hook := &deliveryReconcileResultHook{results: make(chan Result, 4)}
	manager := NewManager(nil, nil, hook)
	auth := &Auth{ID: "auth-incomplete-terminal", Provider: "plugin-provider", Status: StatusActive}

	deliveryCtx, finishDelivery := coreusage.WithStreamDelivery(context.Background())
	ctx, cancel := context.WithCancel(deliveryCtx)
	defer cancel()

	remaining := make(chan cliproxyexecutor.StreamChunk, 2)
	remaining <- cliproxyexecutor.StreamChunk{
		Payload: []byte("event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"resp_inc_1\",\"status\":\"incomplete\"}}\n\n"),
	}

	res := manager.wrapStreamResultWithCancel(
		ctx,
		ctx,
		auth,
		"plugin-provider",
		"test-model",
		"test-model",
		nil,
		nil,
		remaining,
		OAuthModelAliasResult{},
		true,
		cliproxyexecutor.Options{Stream: true},
		1,
		nil,
	)

	select {
	case chunk, ok := <-res.Chunks:
		if !ok || len(chunk.Payload) == 0 {
			t.Fatalf("unexpected chunk = (%+v, ok=%v)", chunk, ok)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out reading response.incomplete chunk")
	}

	// Downstream delivered response.incomplete and acknowledged delivery with nil
	// before the upstream stream reached EOF.
	finishDelivery(nil)
	cancel()

	for range res.Chunks {
	}

	select {
	case recorded := <-hook.results:
		if !recorded.Success || recorded.CompletedResponse || recorded.AuthID != auth.ID {
			t.Fatalf("recorded result = %+v, want Success=true CompletedResponse=false AuthID=%q", recorded, auth.ID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for recordExecutionResult after delivered response.incomplete")
	}
}

func TestExecuteStreamDeliversBufferedTerminalAfterAttemptEnds(t *testing.T) {
	for _, resultError := range []bool{false, true} {
		t.Run(fmt.Sprintf("result_error=%t", resultError), func(t *testing.T) {
			deliveryCtx, cancelDelivery := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelDelivery()
			attemptCtx, cancelAttempt := context.WithCancel(WithFreshRequestContinuitySession(deliveryCtx))
			defer cancelAttempt()
			terminalErr := customStatusError{code: http.StatusBadGateway, msg: "upstream failed"}
			created := `{"type":"response.created"}`
			failed := `{"type":"response.failed","response":{"error":{"message":"upstream failed"}}}`
			executor := &customStreamMockExecutor{
				identifier: "codex",
				streamFn: func(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
					chunks := make(chan cliproxyexecutor.StreamChunk, 2)
					chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(created)}
					terminal := cliproxyexecutor.StreamChunk{Err: terminalErr}
					if resultError {
						terminal = cliproxyexecutor.StreamChunk{Payload: []byte(failed), ResultErr: terminalErr}
					}
					chunks <- terminal
					close(chunks)
					cancelAttempt()
					return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
				},
			}
			manager := NewManager(nil, nil, nil)
			auth := &Auth{ID: "ended-attempt", Provider: "codex"}
			result, errStream := manager.executeStreamWithModelPool(attemptCtx, deliveryCtx, executor, auth, "codex",
				cliproxyexecutor.Request{Model: "model-a"}, cliproxyexecutor.Options{Stream: true},
				"model-a", "", []string{"model-a"}, false, OAuthModelAliasResult{}, nil, false, false)
			if errStream != nil {
				t.Fatalf("ExecuteStream: %v", errStream)
			}
			var chunks []cliproxyexecutor.StreamChunk
			for chunk := range result.Chunks {
				chunks = append(chunks, chunk)
			}
			if len(chunks) != 2 || string(chunks[0].Payload) != created {
				t.Fatalf("chunks = %+v, want handshake followed by terminal", chunks)
			}
			if provider := continuitySessionFromContext(attemptCtx).getLastStreamProvider(); provider != "codex" {
				t.Fatalf("last stream provider = %q, want codex", provider)
			}
			terminal := chunks[1]
			if resultError {
				if string(terminal.Payload) != failed || terminal.ResultStatusCode != http.StatusBadGateway || terminal.ResultErr != nil {
					t.Fatalf("terminal = %+v, want original payload with accounted status 502", terminal)
				}
			} else if terminal.Err != terminalErr {
				t.Fatalf("terminal error = %v, want %v", terminal.Err, terminalErr)
			}
		})
	}
}

func TestExecuteStreamOlderSuccessPreservesNewerCooldown(t *testing.T) {
	withQuotaCooldownEnabled(t)
	for _, resultError := range []bool{false, true} {
		t.Run(fmt.Sprintf("result_error=%t", resultError), func(t *testing.T) {
			deliveryCtx, cancelDelivery := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelDelivery()
			manager := NewManager(nil, nil, nil)
			auth, errRegister := manager.Register(WithSkipPersist(deliveryCtx), &Auth{
				ID: "stream-cooldown-order", Provider: "codex", Status: StatusActive,
			})
			if errRegister != nil {
				t.Fatal(errRegister)
			}
			retryAfter := time.Hour
			quotaErr := customStatusError{
				code: http.StatusTooManyRequests, msg: "model rate limit exceeded", retryAfter: &retryAfter,
			}
			startStream := func(fail bool) *cliproxyexecutor.StreamResult {
				t.Helper()
				attemptCtx, cancelAttempt := context.WithCancel(deliveryCtx)
				t.Cleanup(cancelAttempt)
				executor := &customStreamMockExecutor{
					identifier: "codex",
					streamFn: func(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
						chunks := make(chan cliproxyexecutor.StreamChunk, 2)
						chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`{"type":"response.created"}`)}
						if fail {
							terminal := cliproxyexecutor.StreamChunk{Err: quotaErr}
							if resultError {
								terminal = cliproxyexecutor.StreamChunk{
									Payload: []byte(`{"type":"response.failed"}`), ResultErr: quotaErr,
								}
							}
							chunks <- terminal
						}
						close(chunks)
						cancelAttempt()
						return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
					},
				}
				result, errStream := manager.executeStreamWithModelPool(attemptCtx, deliveryCtx, executor, auth, "codex",
					cliproxyexecutor.Request{Model: "model-a"}, cliproxyexecutor.Options{Stream: true},
					"model-a", "", []string{"model-a"}, false, OAuthModelAliasResult{}, nil, false, false)
				if errStream != nil {
					t.Fatalf("ExecuteStream: %v", errStream)
				}
				return result
			}

			// Delivery of the first stream stays blocked until the newer failure is recorded.
			older := startStream(false)
			newer := startStream(true)
			for range newer.Chunks {
			}
			before, _ := manager.GetByID(auth.ID)
			state := before.ModelStates["model-a"]
			if state == nil || !state.Unavailable || !state.NextRetryAfter.After(time.Now()) {
				t.Fatalf("expected active cooldown after the newer failure, got %+v", state)
			}
			for range older.Chunks {
			}
			after, _ := manager.GetByID(auth.ID)
			retained := after.ModelStates["model-a"]
			if retained == nil || !retained.Unavailable || !retained.NextRetryAfter.Equal(state.NextRetryAfter) {
				t.Fatalf("expected the newer cooldown to survive the older success, got %+v", retained)
			}
			if after.Success != 1 || after.Failed != 1 {
				t.Fatalf("outcomes = %d successes, %d failures; want one each", after.Success, after.Failed)
			}
		})
	}
}
