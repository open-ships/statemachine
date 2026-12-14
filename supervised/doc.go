// Package supervised provides strict, bounded, fault-latching execution for a
// flat state-machine definition.
//
// A Machine is immutable and shared. A Supervisor owns one committed state and
// must be started through reconciliation before it accepts an Attempt.
// An external transition follows this order.
//
//  1. Every global Precondition passes.
//  2. Guards select the first applicable transition.
//  3. Every transition Precondition and global Invariant passes.
//  4. The configured Journal saves an in-doubt Snapshot before the Issue action runs.
//  5. A later Verify call establishes application-defined physical completion.
//  6. Invariants and Postconditions pass.
//  7. The logical destination commits and Revision increments.
//
// Preconditions, Invariants, verification, and Postconditions are mandatory
// checks. Their errors latch the first Fault and never route to another row.
// A Guard error declines only its own row and allows the next candidate.
//
// A transition with nil Issue and Verify is purely logical. After step 3 it
// runs Postconditions and commits during Supervisor.Issue. External transitions
// require both callbacks. A nil Issue error establishes only that the callback
// completed. Verify must use fresh evidence of physical completion.
//
// Every public operation returns both its detailed Result and an ordinary error
// so errcheck-class tools can detect discarded failures. Attempt identity is
// (ExecutionID, IncarnationID, Sequence). Every restore has a fresh incarnation.
//
// Each Operation checks its stored deadline before admitting callbacks and
// under the decision lock before success, including refusal and recovery.
// Reaching the deadline prevents commit even if the timer has yet to fire.
// Timers cancel blocked waits. Caller cancellation has a separate identity.
// A failed recovery preserves the original Fault. Go cannot forcibly stop
// application code. A callback that ignores its context may continue
// mutating external systems. Status.CallbackRunning remains true while it
// runs. Recover is rejected until the prior Operation call and
// every callback it started have stopped. Verification admission checks its
// stored monotonic deadline synchronously even when the timer is delayed.
// Both expiry paths retain the original Change and known Issue completion,
// expose ReportingRunning through publication, and exclude recovery until
// publication and any detached sink callbacks finish.
//
// NewWithOptions supplies deterministic Clock, durable Journal, and Recorder
// seams. A Machine that declares external Issue actions requires a Journal by
// default. Options.Unjournaled explicitly waives that requirement for tests and
// non-hazardous work. The Journal receives an in-doubt Snapshot before Issue
// and attempts a closure after startup, accepted refusals, commits, fresh
// faults, and recovery. A failed closure can leave a clean or in-doubt saved
// Snapshot. Application reconciliation is always required. Adapter ownership
// lasts until the actual callback ends, even after a caller timeout. A busy
// sink fails delivery immediately and no automatic retry occurs. Journal
// health clears only after a successful save covers the affected decision.
//
// Preparation records intent before dispatch. If the live Supervisor never
// authorized dispatch it refuses Adopt. After a crash, a saved preparation
// represents possible dispatch and restores Faulted for reconciliation.
// Pending identity survives restoration even when the Clock started at
// the zero time. Restore rejects fault metadata on a purportedly clean
// Snapshot. Applications remain responsible for Snapshot freshness.
//
// Lifecycle Records are identified by (ExecutionID, IncarnationID, Seq), assigned
// atomically with the state decision each describes, bounded in memory by
// Limits.MaxRecords, and retained across Recover. Recorder and Journal
// failures are visible in Status and never rewrite a completed outcome.
//
// A latched Fault is resolved by Recover, which validates and retains the
// committed state, or by Adjudicate, which records an explicit Decision to
// retain the state, adopt the in-doubt Change's destination on controller
// evidence, or override to a declared minimum-risk state.
//
// This package is not a safety-rated controller and must not be the sole path
// for emergency stop, safe torque off, guarding, collision protection, or
// human-presence separation. Those functions require an independent,
// hazard-analyzed safety layer. Safety scope and integration obligations:
// https://github.com/open-ships/statemachine/blob/main/SAFETY.md
package supervised
