package supervised

import (
	"context"
	"errors"
	"math"
	"runtime/debug"
	"time"
)

type issueProgress uint8

const (
	issueNone issueProgress = iota
	issuePreparing
	issueDispatched
	issueCompleted // Verify starts with a known successful Issue.
)

type activeOperation[S, E comparable] struct {
	id        uint64
	change    Change[S, E]
	phase     Phase
	ctx       context.Context
	cancel    context.CancelFunc
	startedAt time.Time
	timeout   *operationTimeoutError
	issue     issueProgress
	issuedAt  time.Time
	deadline  time.Time
	callbacks int
	returned  bool
	revoked   bool
	// abandoned marks that invoke stopped waiting before the callback's
	// outcome was published. Only an abandoned outcome may later be recorded
	// as a secondary cause; an outcome invoke consumed is the primary cause
	// of whatever the caller decided, never a second record.
	abandoned bool
}

func (s *Supervisor[S, E, T]) busyLocked() bool {
	return s.operation != nil || s.recorderGate.busy || s.journalGate.busy || s.reporting != 0
}

func (s *Supervisor[S, E, T]) beginOperationLocked(
	parent context.Context, change Change[S, E], phase Phase, base *Result[S, E],
) *activeOperation[S, E] {
	startedAt := s.clock.Now()
	ctx, cancel := context.WithCancelCause(parent)
	timeout := &operationTimeoutError{cause: context.DeadlineExceeded}
	timer := s.clock.AfterFunc(s.limits.OperationTimeout, func() { cancel(timeout) })
	s.nextOperation++
	op := &activeOperation[S, E]{
		id: s.nextOperation, change: change, phase: phase, ctx: ctx, timeout: timeout,
		startedAt: startedAt, deadline: startedAt.Add(s.limits.OperationTimeout),
		cancel: func() {
			if timer != nil {
				timer.Stop()
			}
			cancel(context.Canceled)
		},
	}
	if base.IssueCompleted {
		op.issue = issueCompleted
	}
	s.mode = ModeExecuting
	s.operation = op
	base.StartedAt, base.Operation, base.owner = startedAt, op.id, op
	return op
}

// Only the private cancellation cause for this Operation identifies its timer.
// A parent's cancellation cause can itself contain a timeout or implement
// arbitrary Is and Unwrap methods.
func (op *activeOperation[S, E]) contextError(ctx context.Context) error {
	err := ctx.Err()
	if err != nil && op != nil && context.Cause(ctx) == op.timeout {
		return op.timeout
	}
	return err
}

// The timer wakes a blocked waiter. Elapsed time also limits admission and
// decisions even when notification is delayed.
func (op *activeOperation[S, E]) budgetError(now time.Time) error {
	if err := op.contextError(op.ctx); err != nil {
		return err
	}
	if !now.Before(op.deadline) {
		return op.timeout
	}
	return nil
}

func (s *Supervisor[S, E, T]) ownsLocked(op *activeOperation[S, E]) bool {
	return op != nil && s.operation == op && !op.revoked && s.mode == ModeExecuting
}

func (s *Supervisor[S, E, T]) admissionErrorLocked(op *activeOperation[S, E], now time.Time) error {
	if !s.ownsLocked(op) {
		if s.fault != nil {
			return s.fault.snapshot()
		}
		return ErrBusy
	}
	return op.budgetError(now)
}

func (s *Supervisor[S, E, T]) operationReturned(op *activeOperation[S, E]) {
	s.mu.Lock()
	op.returned = true
	s.releaseIfDoneLocked(op)
	s.mu.Unlock()
}

func (s *Supervisor[S, E, T]) callbackReturnedLocked(op *activeOperation[S, E]) {
	if op != nil {
		op.callbacks--
		s.releaseIfDoneLocked(op)
	}
}

func (s *Supervisor[S, E, T]) releaseIfDoneLocked(op *activeOperation[S, E]) {
	if s.operation == op && op.returned && op.callbacks == 0 {
		s.operation = nil
	}
}

// finishOperation admits the decision under the same lock as its publication.
// All successful completions, including a guard refusal and recovery without a
// state change, cross this boundary. Only an external Issue supplies awaiting.
func (s *Supervisor[S, E, T]) finishOperation(
	base Result[S, E], change Change[S, E], phase Phase, awaiting *compiledTransition[S, E, T],
) Result[S, E] {
	op := base.owner
	s.mu.Lock()
	now := s.clock.Now()
	if err := s.admissionErrorLocked(op, now); err != nil {
		return s.failLocked(base, change, phase, err, phase == PhaseStart)
	}
	commit := phase == PhaseCommit || base.Adjudication == AdjudicateAdopt || base.Adjudication == AdjudicateOverride
	if commit && s.revision == math.MaxUint64 {
		return s.failLocked(base, change, phase, ErrCounterExhausted, false)
	}

	cancel := op.cancel
	op.cancel = nil
	if awaiting != nil {
		s.pending = &pendingChange[S, E, T]{
			change: change, transition: *awaiting, issuedAt: op.issuedAt,
			deadline: now.Add(s.limits.VerificationTimeout), timerVersion: op.id,
		}
		s.mode = ModeAwaitingVerification
		s.timer = s.clock.AfterFunc(s.limits.VerificationTimeout, func() {
			s.verificationExpired(change.ID, op.id)
		})
	} else {
		if commit {
			s.state = change.To
			s.revision++
			base.Committed = true
		}
		s.pending = nil
		s.fault = nil
		s.mode = ModeReady
	}
	base.Phase = phase
	base.Revision = s.revision
	base.stamp = s.stampAtLocked(now)
	base.stamp.durable = awaiting == nil
	s.mu.Unlock()
	cancel()
	return base
}

type callbackOutcome struct {
	err       error
	completed bool
	declined  bool
}

// Only an ordinary Guard error may decline a candidate. A failed mandatory
// callback retains its violation even if the deadline is also observable.
func (outcome callbackOutcome) checked(phase Phase, interrupted error) callbackOutcome {
	if outcome.err == nil {
		outcome.err = interrupted
		return outcome
	}
	if outcome.completed {
		switch phase {
		case PhaseGuard:
			outcome.declined = interrupted == nil
		case PhaseIssue:
			// An action error is not a failed mandatory check.
		default:
			outcome.err = &ViolationError{Phase: phase, Reason: outcome.err}
		}
	}
	if interrupted != nil && interrupted != outcome.err {
		outcome.err = errors.Join(outcome.err, interrupted)
	}
	return outcome
}

func (s *Supervisor[S, E, T]) invoke(
	op *activeOperation[S, E], change Change[S, E], phase Phase, callback func(context.Context) error,
) callbackOutcome {
	s.mu.Lock()
	if err := s.admissionErrorLocked(op, s.clock.Now()); err != nil {
		s.mu.Unlock()
		return callbackOutcome{err: err}
	}
	op.change = change
	op.phase = phase
	op.callbacks++
	s.mu.Unlock()

	done := make(chan callbackOutcome, 1)
	go s.runCallback(op, callback, done)

	var outcome callbackOutcome
	select {
	case outcome = <-done:
	case <-op.ctx.Done():
		// Publication and abandonment are mutually exclusive under mu. Prefer
		// a published result so cancellation cannot erase a completed failure.
		s.mu.Lock()
		select {
		case outcome = <-done:
		default:
			op.abandoned = true
		}
		s.mu.Unlock()
	}
	return outcome.checked(phase, op.budgetError(s.clock.Now()))
}

func (s *Supervisor[S, E, T]) runCallback(
	op *activeOperation[S, E], callback func(context.Context) error, done chan<- callbackOutcome,
) {
	// Scheduling may have consumed the remaining budget. An admission
	// failure is not an application outcome or a late secondary cause.
	s.mu.Lock()
	if err := s.admissionErrorLocked(op, s.clock.Now()); err != nil {
		s.callbackReturnedLocked(op)
		done <- callbackOutcome{err: err}
		s.mu.Unlock()
		return
	}
	if op.phase == PhaseIssue {
		op.issue = issueDispatched
	}
	s.mu.Unlock()

	var outcome callbackOutcome
	defer func() {
		if !outcome.completed {
			if recovered := recover(); recovered != nil {
				outcome.err = &PanicError{Value: recovered, Stack: string(debug.Stack())}
			} else {
				outcome.err = ErrExecutionStopped
			}
		}
		s.publishCallback(op, outcome, done)
	}()
	outcome.err = captureErrorText(callback(op.ctx))
	outcome.completed = true
}

func (s *Supervisor[S, E, T]) publishCallback(
	op *activeOperation[S, E], outcome callbackOutcome, done chan<- callbackOutcome,
) {
	s.mu.Lock()
	if !op.abandoned {
		s.callbackReturnedLocked(op)
		done <- outcome
		s.mu.Unlock()
		return
	}
	if outcome.err != nil {
		late := resultFromChange(op.change)
		late.Operation, late.owner = op.id, op
		late.StartedAt = op.startedAt
		late.Phase = op.phase
		late.Faulted = s.mode == ModeFaulted
		late.IssueCompleted = op.issue == issueCompleted
		late.Verified = late.IssueCompleted && op.phase != PhaseVerify
		late.Uncertain = op.issue == issueDispatched || late.IssueCompleted || op.phase == PhaseStart
		if s.fault != nil {
			late.Uncertain = s.fault.Uncertain
		}
		late.Err = outcome.err
		late.stamp = s.stampLocked()
		s.mu.Unlock()
		s.completeResult(&late)
		s.recordResult(RecordSecondaryCause, late)
		s.mu.Lock()
	}
	s.callbackReturnedLocked(op)
	s.mu.Unlock()
}
