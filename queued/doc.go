// Package queued owns a machine's current state and runs each call to Fire as
// a serialized, run-to-completion cascade.
//
// A transition effect can append work to its current Run. To share one
// Machine across orders, bind Enqueue to the owning Runtime for each command.
//
//	type Command struct {
//	    Enqueue func(context.Context, Event, *Command) error
//	}
//
//	// Inside a transition effect
//	return cmd.Enqueue(ctx, notify, cmd)
//
//	// At the call site
//	cmd := &Command{Enqueue: run.Enqueue}
//	next, err := run.Fire(ctx, submit, cmd)
//
// Follow-ups run in FIFO order before the next external root. A different
// Runtime returns [ErrWrongRuntime]. Cancelling the root stops subsequent
// follow-ups even when their own contexts are detached. A completed or
// aborted Run no longer accepts events.
//
// Never call Runtime.Fire synchronously from a callback. Such a call would
// wait for the very Run that made it. Fire reports [ErrReentrant] when the
// callback keeps the supplied context. Replacing it can deadlock. Synchronous
// calls to another queued Runtime are also rejected to avoid wait cycles.
//
// Runtime publishes a destination only after the selected transition's Do
// returns nil. That makes State the last committed state; it does not make
// arbitrary effects transactional. A Do that returns an error or panics may
// already have changed data or external systems.
//
// Keep state in Runtime. A second authoritative state field in the data passed
// to Fire can disagree with it, especially on errors and panics.
//
// Runtime has finite outstanding-root and cumulative Run-event limits; use
// [NewWithLimits] to configure them, or [NewWithOptions] to combine custom
// limits with observers. A canceled root that has not started is removed and
// returns promptly. LastPanic preserves one bounded originating stack while
// Fire continues to re-panic the original value in its caller's goroutine.
//
// [NewWithObservers] attaches immutable observers to the Runtime. Every
// non-self committed item emits an exit and entry before the next follow-up
// begins. All Steps in one Run share the Run identifier of its first non-empty
// Step; a self-transition root can therefore be silent while a changing
// follow-up establishes that identifier. Observer delivery is synchronous;
// panic and runtime.Goexit failures retain their stacks and return as
// post-commit errors matching statemachine.ErrObserverFailed. If a later
// callback calls runtime.Goexit, Fire joins ErrExecutionStopped with all
// observation failures from earlier committed Steps. Its context
// preserves cancellation and values, rejects Runtime.Fire as reentrant, and
// deliberately refuses Enqueue so observation cannot extend the Run.
package queued
