package supervised

import (
	"context"
	"errors"
	"time"
)

// inDoubt tracks a possible dispatch independently of timing and of general
// physical uncertainty. A rejected preparation alone cannot authorize Adopt.
type faultRecord[S, E comparable] struct {
	Fault[S, E]
	inDoubt bool
}

func (f *faultRecord[S, E]) snapshot() *Fault[S, E] {
	if f == nil {
		return nil
	}
	copy := f.Fault
	return &copy
}

// latchResult latches cause as the first Fault if none is latched, stamps
// base with the causal record identity of that decision, and returns the
// fault-shaped Result.
func (s *Supervisor[S, E, T]) latchResult(
	base Result[S, E],
	change Change[S, E],
	phase Phase,
	cause error,
	uncertain bool,
) Result[S, E] {
	s.mu.Lock()
	return s.failLocked(base, change, phase, cause, uncertain)
}

// failLocked finishes a failed Operation and unlocks mu. During reconciliation
// latchLocked retains the original Fault. Return both causes to the caller.
func (s *Supervisor[S, E, T]) failLocked(
	base Result[S, E], change Change[S, E], phase Phase, cause error, uncertain bool,
) Result[S, E] {
	fault, cancel, fresh := s.latchLocked(base.owner, change, phase, cause, uncertain)
	base.stamp = s.stampLocked()
	base.stamp.durable = fresh
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	base = s.faultResult(base, fault)
	if phase == PhaseRecover || phase == PhaseAdjudicate {
		base.Phase = phase
		base.Err = errors.Join(fault, cause)
	}
	return base
}

// latchLocked latches cause as the first Fault. The third result reports
// whether this call created the Fault — the durable truth changed — rather
// than observing one latched earlier.
func (s *Supervisor[S, E, T]) latchLocked(
	op *activeOperation[S, E],
	change Change[S, E],
	phase Phase,
	cause error,
	uncertain bool,
) (*Fault[S, E], context.CancelFunc, bool) {
	if op != nil && !s.ownsLocked(op) {
		return s.fault.snapshot(), nil, false
	}
	fresh := s.fault == nil
	if fresh {
		var issuedAt, verificationDeadline time.Time
		inDoubt := false
		if s.pending != nil && s.pending.change.Identifier() == change.Identifier() {
			inDoubt = true
			issuedAt = s.pending.issuedAt
			verificationDeadline = s.pending.deadline
		} else if s.operation != nil && s.operation.issue == issueDispatched &&
			s.operation.change.Identifier() == change.Identifier() {
			inDoubt = true
			issuedAt = s.operation.issuedAt
		}
		s.fault = &faultRecord[S, E]{inDoubt: inDoubt, Fault: Fault[S, E]{
			Change:               change,
			DefinitionID:         s.machine.id,
			ExecutionID:          s.executionID,
			IncarnationID:        change.IncarnationID,
			Attempt:              change.ID,
			Revision:             s.revision,
			State:                s.state,
			Event:                change.Event,
			TransitionID:         change.TransitionID,
			To:                   change.To,
			Phase:                phase,
			Uncertain:            uncertain || inDoubt,
			IssuedAt:             issuedAt,
			VerificationDeadline: verificationDeadline,
			OccurredAt:           s.clock.Now(),
			CauseText:            safeErrorText(cause),
			Cause:                cause,
		}}
	}
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	s.pending = nil
	var cancel context.CancelFunc
	if s.operation != nil {
		s.operation.revoked = true
		cancel = s.operation.cancel
		s.operation.cancel = nil
	}
	s.mode = ModeFaulted
	return s.fault.snapshot(), cancel, fresh
}

func (s *Supervisor[S, E, T]) faultResult(
	base Result[S, E],
	fault *Fault[S, E],
) Result[S, E] {
	if fault == nil {
		base.Faulted = true
		base.Err = ErrFaulted
		return base
	}
	base.Phase = fault.Phase
	base.Revision = fault.Revision
	base.Faulted = true
	base.Uncertain = fault.Uncertain
	base.Err = fault
	return base
}
