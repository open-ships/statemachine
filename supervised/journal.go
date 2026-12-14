package supervised

import (
	"context"
	"errors"
	"time"
)

// A save acknowledges all decisions covered by its Snapshot. If a failure
// cannot be sequenced, no Record high-water mark can prove it was covered.
type journalHealth struct {
	seq       uint64
	exhausted bool
	message   string
}

func (h *journalHealth) saved(covered uint64) {
	if !h.exhausted && covered >= h.seq {
		h.seq = covered
		h.message = ""
	}
}

func (h *journalHealth) failed(decision recordStamp, message string) {
	if decision.exhausted || (!h.exhausted && decision.seq > h.seq) {
		h.seq, h.exhausted, h.message = decision.seq, decision.exhausted, message
	}
}

func (s *Supervisor[S, E, T]) prepareIssue(
	op *activeOperation[S, E], change Change[S, E],
) error {
	s.mu.Lock()
	now := s.clock.Now()
	if err := s.admissionErrorLocked(op, now); err != nil {
		s.mu.Unlock()
		return err
	}
	op.phase = PhaseIssue
	op.issue = issuePreparing
	op.issuedAt = now
	op.change = change
	s.mu.Unlock()
	if s.journal == nil {
		return nil
	}
	if failure := s.saveJournal(op, true); failure != nil {
		if interrupted := op.budgetError(s.clock.Now()); interrupted != nil && interrupted != failure {
			return errors.Join(ErrJournal, failure, interrupted)
		}
		return errors.Join(ErrJournal, failure)
	}
	return nil
}

// saveJournal captures the Snapshot after acquiring the single writer's gate.
// Preparation runs inside the Operation budget. A closure has its own budget
// after the decision, even when the Operation was cancelled.
func (s *Supervisor[S, E, T]) saveJournal(
	op *activeOperation[S, E], preparing bool,
) error {
	var covered uint64
	failure := s.deliverAdapter(&s.journalGate, op, preparing, func(callCtx context.Context) error {
		s.mu.Lock()
		snapshot := s.snapshotLocked()
		if preparing {
			if err := s.admissionErrorLocked(op, snapshot.RecordedAt); err != nil {
				s.mu.Unlock()
				return err
			}
		}
		covered = snapshot.Records
		s.mu.Unlock()
		return s.journal(callCtx, snapshot)
	})
	if failure != nil {
		return failure
	}
	// Only a completed delivery exposes covered. A timed-out callback can
	// still be running, and its eventual return cannot acknowledge a save.
	s.mu.Lock()
	s.journalHealth.saved(covered)
	s.mu.Unlock()
	return nil
}

// Startup and accepted refusals also advance durable counters. A failed
// closure leaves the outcome intact and a health indication until a successful
// write covers that decision. Older completions cannot erase newer failures.
func (s *Supervisor[S, E, T]) closeJournalAfter(result Result[S, E]) {
	if !result.stamp.durable || s.journal == nil {
		return
	}
	failure := s.saveJournal(result.owner, false)
	if failure == nil {
		return
	}
	message := deliveryErrorText(failure)
	s.mu.Lock()
	s.journalHealth.failed(result.stamp, message)
	base := s.baseResultLocked()
	base.owner = result.owner
	base.Err = errors.Join(ErrJournal, failure)
	base.stamp = s.stampLocked()
	s.mu.Unlock()
	s.completeResult(&base)
	s.recordResult(RecordJournalError, base)
}

func (s *Supervisor[S, E, T]) snapshotLocked() Snapshot[S, E] {
	snapshot := Snapshot[S, E]{
		Version:       SnapshotVersion,
		DefinitionID:  s.machine.id,
		ExecutionID:   s.executionID,
		IncarnationID: s.incarnationID,
		Restarts:      s.restarts,
		State:         s.state,
		Revision:      s.revision,
		Attempt:       s.attempt,
		Records:       s.nextRecord,
		RecordedAt:    s.clock.Now(),
	}
	switch {
	case s.pending != nil:
		snapshot.Pending = pendingSnapshot(s.pending.change, s.pending.issuedAt, s.pending.deadline)
	case s.mode == ModeExecuting && s.operation.issue != issueNone:
		// Durable preparation must describe the intent even before dispatch.
		snapshot.Pending = pendingSnapshot(s.operation.change, s.operation.issuedAt, time.Time{})
	case s.fault != nil && s.fault.inDoubt:
		snapshot.Pending = pendingSnapshot(s.fault.Change, s.fault.IssuedAt, s.fault.VerificationDeadline)
	}
	snapshot.InDoubt = snapshot.Pending != nil
	snapshot.Uncertain = snapshot.InDoubt
	if s.fault != nil {
		snapshot.Faulted = true
		snapshot.Uncertain = s.fault.Uncertain
		snapshot.FaultPhase = s.fault.Phase
		snapshot.FaultCause = s.fault.CauseText
	}
	return snapshot
}

func pendingSnapshot[S, E comparable](change Change[S, E], issuedAt, deadline time.Time) *PendingSnapshot[S, E] {
	return &PendingSnapshot[S, E]{
		Attempt: change.Identifier(), Revision: change.Revision, StartedAt: change.StartedAt,
		From: change.From, Event: change.Event, TransitionID: change.TransitionID, To: change.To,
		IssuedAt: issuedAt, VerificationDeadline: deadline,
	}
}
