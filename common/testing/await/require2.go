package await

import (
	"context"
	"testing"
	"time"

	"go.temporal.io/server/common/testing/testcontext"
)

// Require2 polls condition until it returns without assertion failures, or
// until ctx is canceled or the configured total timeout expires.
//
// All knobs are optional - the common case is `await.Require2(ctx, t, fn)`.
// Use [WithTimeout], [WithInterval], [WithAttemptTimeout], [WithMessagef].
func Require2(ctx context.Context, tb testing.TB, condition func(*T), opts ...Option) {
	tb.Helper()
	cfg := newConfig(opts)
	run2(ctx, tb, condition, cfg, "Require2", requireMisuseHint, true)
}

// RequireTrue2 polls condition until it returns true. See [Require2] for options.
// Use only for simple local predicates; for assertions use [Require2].
func RequireTrue2(tb testing.TB, condition func() bool, opts ...Option) {
	tb.Helper()
	cfg := newConfig(opts)
	run2(testcontext.New(tb), tb, func(t *T) {
		if !condition() {
			t.Fail()
		}
	}, cfg, "RequireTrue2", requireTrueMisuseHint, false)
}

// run2 is the option-aware variant of [run]. Differences from run():
//   - Per-attempt context honors cfg.attemptTimeout when > 0.
//   - Attempt-timeout expiry is NOT a test failure; it just ends the attempt
//     and the loop proceeds to the next poll.
//   - cfg.timeoutMsg replaces the positional timeoutMsg string.
func run2(
	parentCtx context.Context,
	tb testing.TB,
	condition func(*T),
	cfg config,
	funcName string,
	misuseHint string,
	cancellable bool,
) {
	tb.Helper()

	if tb.Failed() {
		tb.Logf("%s: skipping (test already failed)", funcName)
		return
	}
	if parentCtx == nil {
		tb.Fatalf("%s: nil context", funcName)
		return
	}

	deadline := time.Now().Add(cfg.totalTimeout)
	if parentDeadline, ok := parentCtx.Deadline(); ok && parentDeadline.Before(deadline) {
		deadline = parentDeadline
	}
	if d, ok := tb.(interface{ Deadline() (time.Time, bool) }); ok {
		if td, hasD := d.Deadline(); hasD && td.Before(deadline) {
			deadline = td
		}
	}

	effectiveTimeout := max(0, time.Until(deadline))
	awaitCtx, awaitCancel := context.WithDeadline(parentCtx, deadline)
	defer awaitCancel()

	var failures []attemptFailure
	polls := 0

	for {
		if err := awaitCtx.Err(); err != nil && !deadlineReached(deadline) {
			reportAttemptErrors(tb, failures)
			tb.Fatalf("%s: context canceled before condition was satisfied: %v", funcName, err)
			return
		}

		polls++

		// Per-attempt context: bounded by attemptTimeout if set, else
		// only by the overall awaitCtx. runAttempt's soft-deadlock backstop
		// still cancels if the goroutine hangs.
		var (
			attemptCtx    context.Context
			attemptCancel context.CancelFunc
		)
		if cfg.attemptTimeout > 0 {
			attemptCtx, attemptCancel = context.WithTimeout(awaitCtx, cfg.attemptTimeout)
		} else {
			attemptCtx, attemptCancel = context.WithCancel(awaitCtx)
		}

		t := &T{tb: tb, ctx: attemptCtx}
		res := runAttempt(t, condition, attemptCancel, funcName, cancellable)
		attemptCancel()
		if res.panicVal != nil {
			panic(res.panicVal)
		}
		if res.deadlocked {
			reportAttemptErrors(tb, failures)
			if cancellable {
				tb.Fatalf("%s: condition still running %v past context cancellation — does it honor t.Context()? (%d polls)",
					funcName, hardDeadlockTimeout(), polls)
			} else {
				tb.Fatalf("%s: condition still running %v past deadline (%d polls)",
					funcName, hardDeadlockTimeout(), polls)
			}
			return
		}

		// Attempt-timeout expiry: attemptCtx is done but awaitCtx is not.
		// Record nothing special - the attempt's recorded errors (if any)
		// already describe what went wrong; otherwise we just retry.
		attemptHitOwnTimeout := cfg.attemptTimeout > 0 &&
			attemptCtx.Err() != nil && awaitCtx.Err() == nil

		if len(t.errors) > 0 {
			failures = append(failures, attemptFailure{attempt: polls, errors: t.errors})
		}

		if tb.Failed() {
			tb.Fatalf("%s: the test was marked failed directly — %s", funcName, misuseHint)
			return
		}

		if err := awaitCtx.Err(); err != nil && !deadlineReached(deadline) {
			reportAttemptErrors(tb, failures)
			tb.Fatalf("%s: context canceled before condition was satisfied: %v", funcName, err)
			return
		}

		if deadlineReached(deadline) {
			reportTimeout(tb, failures, funcName, cfg.timeoutMsg, effectiveTimeout, polls)
			return
		}

		// Success path: attempt completed cleanly AND didn't hit its own cap.
		if !res.stopped && !t.Failed() && !attemptHitOwnTimeout {
			return
		}

		sleep(awaitCtx, deadline, cfg.pollInterval)
	}
}
