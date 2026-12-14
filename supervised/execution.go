package supervised

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/open-ships/statemachine/internal/keycheck"
)

// recordSeqMargin is the headroom kept below the Record sequence ceiling.
// At this threshold admission refuses new operations with ErrCounterExhausted.
// The remaining identities allow in-flight decisions and reporting to finish.
// Further refusals and Trips can consume that headroom, so stamping also
// stops at MaxUint64.
const recordSeqMargin = 16

type pendingChange[S, E comparable, T any] struct {
	change       Change[S, E]
	transition   compiledTransition[S, E, T]
	issuedAt     time.Time
	deadline     time.Time
	timerVersion uint64
}

// Supervisor owns one committed state under a strict Machine. It executes at
// most one admitted Operation at a time, holds at most one Change awaiting verification,
// and latches the first Fault until Recover or Adjudicate reconciles
// application state.
//
// A Supervisor is safe for concurrent use and must not be copied after first
// use. It is not a safety controller: timing out or cancelling a callback does
// not terminate arbitrary Go code or prove that external effects stopped.
type Supervisor[S, E comparable, T any] struct {
	mu            sync.Mutex
	recorderGate  deliveryGate
	journalGate   deliveryGate
	reporting     int
	machine       Machine[S, E, T]
	limits        Limits
	clock         Clock
	mode          Mode
	state         S
	executionID   string
	incarnationID string
	restarts      uint64
	revision      uint64
	attempt       uint64

	pending          *pendingChange[S, E, T]
	fault            *faultRecord[S, E]
	operation        *activeOperation[S, E]
	nextOperation    uint64
	timer            Timer
	recorder         Recorder[S, E]
	recorderTimeout  time.Duration
	journal          Journal[S, E]
	history          recordHistory[S, E]
	nextRecord       uint64
	recorderFailures uint64
	recorderError    string
	journalHealth    journalHealth
}

// Status is an atomic snapshot of one Supervisor's logical execution health.
// CallbackRunning can remain true after a timeout because Go cannot forcibly
// terminate the application callback.
//
// RecorderError retains the most recent Recorder failure. JournalError
// reports a closure failure until a successful save covers that decision.
// RecorderFailures and RecordsDropped count Recorder failures and records
// lost from bounded history since construction.
type Status[S, E comparable] struct {
	Mode             Mode
	Snapshot         Snapshot[S, E]
	Attempt          uint64
	Restarts         uint64
	Pending          *Change[S, E]
	Fault            *Fault[S, E]
	CallbackRunning  bool
	OperationRunning bool
	RecorderRunning  bool
	JournalRunning   bool
	// ReportingRunning covers Trip and verification-expiry publication,
	// including intervals before an adapter callback has started. New work
	// remains blocked until this reporting completes.
	ReportingRunning     bool
	RecordsExhausted     bool
	Operation            uint64
	Active               Change[S, E]
	Phase                Phase
	StartedAt            time.Time
	Deadline             time.Time
	VerificationDeadline time.Time
	RecordsDropped       uint64
	RecorderFailures     uint64
	RecorderError        string
	JournalError         string
}

// countersExhaustedLocked reports whether any lifetime counter is close
// enough to its ceiling that admitting new work could reuse an identity.
// Admission latches ErrCounterExhausted instead; identity reuse is never an
// accepted failure mode.
func (s *Supervisor[S, E, T]) countersExhaustedLocked() bool {
	return s.revision == math.MaxUint64 ||
		s.nextOperation >= math.MaxUint64-1 ||
		s.nextRecord >= math.MaxUint64-recordSeqMargin
}

// Start runs every Reconciler against the initial or restored Snapshot. A
// failure latches a Fault; success moves the Supervisor to Ready.
func (s *Supervisor[S, E, T]) Start(ctx context.Context, data T) (Result[S, E], error) {
	result := s.start(ctx, data)
	return result, result.Err
}

func (s *Supervisor[S, E, T]) start(ctx context.Context, data T) Result[S, E] {
	return s.finalize(RecordStart, s.startDecision(ctx, data))
}

func (s *Supervisor[S, E, T]) startDecision(ctx context.Context, data T) Result[S, E] {
	if ctx == nil {
		return s.statusResult(PhaseStart, ErrNilContext)
	}

	s.mu.Lock()
	base := s.baseResultLocked()
	switch s.mode {
	case ModeStopped:
	case ModeFaulted:
		return s.rejectLocked(base, s.fault.snapshot())
	case ModeExecuting:
		return s.rejectLocked(base, ErrBusy)
	default:
		return s.rejectLocked(base, ErrAlreadyStarted)
	}
	if s.busyLocked() {
		return s.rejectLocked(base, ErrBusy)
	}
	change := s.currentChangeLocked()
	if s.countersExhaustedLocked() {
		s.beginOperationLocked(ctx, change, PhaseStart, &base)
		return s.failLocked(base, change, PhaseStart, ErrCounterExhausted, false)
	}
	op := s.beginOperationLocked(ctx, change, PhaseStart, &base)
	snapshot := s.snapshotLocked()
	s.mu.Unlock()

	for _, reconcile := range s.machine.reconcile {
		outcome := s.invoke(op, change, PhaseStart, func(callCtx context.Context) error {
			return reconcile(callCtx, snapshot, data)
		})
		if outcome.err != nil {
			return s.latchResult(base, change, PhaseStart, outcome.err, true)
		}
	}
	return s.finishOperation(base, change, PhaseStart, nil)
}

// Issue accepts one event, runs non-bypassable Preconditions, selects one
// guarded row, validates Invariants, and invokes its Issue action.
//
// A purely logical row has no Issue or Verify and commits before Issue returns.
// An external row returns IssueCompleted with Committed false and must be
// completed by Verify using the returned Attempt identifier.
func (s *Supervisor[S, E, T]) Issue(ctx context.Context, event E, data T) (Result[S, E], error) {
	result := s.issue(ctx, event, data)
	return result, result.Err
}

func (s *Supervisor[S, E, T]) issue(ctx context.Context, event E, data T) Result[S, E] {
	return s.finalize(RecordIssue, s.issueDecision(ctx, event, data))
}

func (s *Supervisor[S, E, T]) issueDecision(ctx context.Context, event E, data T) Result[S, E] {
	if ctx == nil {
		result := s.statusResult(PhaseNone, ErrNilContext)
		result.Event = event
		return result
	}

	s.mu.Lock()
	base := s.baseResultLocked()
	base.Event = event
	switch s.mode {
	case ModeStopped:
		return s.rejectLocked(base, ErrNotStarted)
	case ModeExecuting:
		return s.rejectLocked(base, ErrBusy)
	case ModeAwaitingVerification:
		return s.rejectLocked(base, ErrAwaitingVerification)
	case ModeFaulted:
		return s.rejectLocked(base, s.fault.snapshot())
	case ModeReady:
	}
	if s.busyLocked() {
		return s.rejectLocked(base, ErrBusy)
	}
	if !keycheck.Value(event) {
		base.Phase = PhaseSelection
		return s.rejectLocked(base, ErrInvalidKey)
	}
	if _, known := s.machine.eventSet[event]; !known {
		base.Phase = PhaseSelection
		return s.rejectLocked(base, ErrUnknownEvent)
	}
	if s.attempt == math.MaxUint64 || s.countersExhaustedLocked() {
		change := s.currentChangeLocked()
		change.Event = event
		s.beginOperationLocked(ctx, change, PhaseSelection, &base)
		return s.failLocked(base, change, PhaseSelection, ErrCounterExhausted, false)
	}
	s.attempt++
	attempt := Attempt[S, E]{
		DefinitionID:  s.machine.id,
		ExecutionID:   s.executionID,
		IncarnationID: s.incarnationID,
		ID:            s.attempt,
		Revision:      s.revision,
		StartedAt:     s.clock.Now(),
		From:          s.state,
		Event:         event,
	}
	change := Change[S, E]{Attempt: attempt, To: s.state}
	base.Change = change
	base.Attempt = attempt.ID
	base.AttemptKey = attempt.Identifier()
	op := s.beginOperationLocked(ctx, change, PhasePrecondition, &base)
	s.mu.Unlock()

	for _, precondition := range s.machine.preconditions {
		outcome := s.invoke(op, change, PhasePrecondition, func(callCtx context.Context) error {
			return precondition(callCtx, attempt, data)
		})
		if outcome.err != nil {
			return s.latchResult(base, change, PhasePrecondition, outcome.err, false)
		}
	}

	var selected compiledTransition[S, E, T]
	var reasons []error
	found := false
	for _, candidate := range s.machine.rows[transitionKey[S, E]{attempt.From, event}] {
		candidateChange := Change[S, E]{
			Attempt:      attempt,
			TransitionID: candidate.id,
			To:           candidate.to,
		}
		if candidate.guard != nil {
			outcome := s.invoke(op, candidateChange, PhaseGuard, func(callCtx context.Context) error {
				return candidate.guard(callCtx, candidateChange, data)
			})
			if outcome.err != nil {
				if !outcome.declined {
					return s.latchResult(base, candidateChange, PhaseGuard, outcome.err, false)
				}
				reasons = append(reasons, outcome.err)
				continue
			}
		}
		selected = candidate
		change = candidateChange
		found = true
		break
	}
	if !found {
		base.Err = &refusal[S, E]{
			from:   attempt.From,
			event:  event,
			unwrap: append([]error{ErrNotPermitted}, reasons...),
		}
		return s.finishOperation(base, change, PhaseSelection, nil)
	}
	base.Change = change
	base.Selected = true
	base.TransitionID = change.TransitionID
	base.To = change.To

	if result, stopped := s.runChecks(base, change, PhasePrecondition, selected.preconditions, data, false); stopped {
		return result
	}
	if result, stopped := s.runChecks(base, change, PhaseInvariant, s.machine.invariants, data, false); stopped {
		return result
	}

	if selected.issue == nil {
		if result, stopped := s.runChecks(base, change, PhasePostcondition, s.machine.postconditions, data, false); stopped {
			return result
		}
		return s.finishOperation(base, change, PhaseCommit, nil)
	}
	if err := s.prepareIssue(op, change); err != nil {
		return s.latchResult(base, change, PhaseIssue, err, false)
	}

	outcome := s.invoke(op, change, PhaseIssue, func(callCtx context.Context) error {
		return selected.issue(callCtx, change, data)
	})
	if outcome.err != nil {
		return s.latchResult(base, change, PhaseIssue, outcome.err, false)
	}
	base.IssueCompleted = true
	return s.finishOperation(base, change, PhaseIssue, &selected)
}

// Verify completes an issued Change using fresh application data. Verify,
// Invariants, and Postconditions must all succeed before logical commit.
// An expired pending Attempt faults without running Verify, retains its
// original Change and known Issue completion, and excludes recovery through
// publication and any outstanding Journal or Recorder callback.
func (s *Supervisor[S, E, T]) Verify(ctx context.Context, attempt AttemptID, data T) (Result[S, E], error) {
	result := s.verify(ctx, attempt, data)
	return result, result.Err
}

func (s *Supervisor[S, E, T]) verify(ctx context.Context, attempt AttemptID, data T) Result[S, E] {
	return s.finalize(RecordVerify, s.verifyDecision(ctx, attempt, data))
}

func (s *Supervisor[S, E, T]) verifyDecision(ctx context.Context, attempt AttemptID, data T) Result[S, E] {
	if ctx == nil {
		return s.statusResult(PhaseVerify, ErrNilContext)
	}

	s.mu.Lock()
	base := s.baseResultLocked()
	switch s.mode {
	case ModeStopped:
		return s.rejectLocked(base, ErrNotStarted)
	case ModeReady:
		return s.rejectLocked(base, ErrNoPending)
	case ModeExecuting:
		return s.rejectLocked(base, ErrBusy)
	case ModeFaulted:
		return s.rejectLocked(base, s.fault.snapshot())
	case ModeAwaitingVerification:
	}
	if s.busyLocked() {
		return s.rejectLocked(base, ErrBusy)
	}
	if s.pending == nil {
		return s.rejectLocked(base, ErrNoPending)
	}
	if s.pending.change.Identifier() != attempt {
		base.Attempt = attempt.Sequence
		base.AttemptKey = attempt
		return s.rejectLocked(base, ErrStaleAttempt)
	}
	if !s.clock.Now().Before(s.pending.deadline) {
		result, cancel := s.expireVerificationLocked()
		s.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return result
	}
	pending := *s.pending
	change := pending.change
	base = resultFromChange(change)
	base.Revision = s.revision
	base.IssueCompleted = true
	if s.countersExhaustedLocked() {
		s.beginOperationLocked(ctx, change, PhaseVerify, &base)
		return s.failLocked(base, change, PhaseVerify, ErrCounterExhausted, true)
	}
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	op := s.beginOperationLocked(ctx, change, PhaseVerify, &base)
	s.mu.Unlock()

	outcome := s.invoke(op, change, PhaseVerify, func(callCtx context.Context) error {
		return pending.transition.verify(callCtx, change, data)
	})
	if outcome.err != nil {
		return s.latchResult(base, change, PhaseVerify, outcome.err, true)
	}
	base.Verified = true
	if result, stopped := s.runChecks(base, change, PhaseInvariant, s.machine.invariants, data, true); stopped {
		return result
	}
	if result, stopped := s.runChecks(base, change, PhasePostcondition, s.machine.postconditions, data, true); stopped {
		return result
	}
	return s.finishOperation(base, change, PhaseCommit, nil)
}

// Trip latches the first external or supervisory reason. It cancels the
// current callback context and prevents logical commit, but cannot terminate a
// callback that ignores cancellation or stop external hardware.
//
// Trip never calls an application's Error method. Ordinary errors.New and
// fmt.Errorf messages retain their text; an uncaptured custom error is rendered
// by type name. The original reason remains available through errors.Is/As.
// This also keeps State/Event String methods off the fault-latching path.
//
// The fault latches before Trip returns, but the return itself can wait for
// a Journal closure and Recorder deliveries. A failed closure can add a
// RecordJournalError delivery, for up to three RecorderTimeout intervals.
// Never place Trip on a path that needs a hard real-time return. Hardware
// inhibition belongs to an independent safety chain.
func (s *Supervisor[S, E, T]) Trip(reason error) Fault[S, E] {
	if reason == nil {
		reason = ErrTripped
	}
	s.mu.Lock()
	change := s.currentChangeLocked()
	phase := PhaseTrip
	if s.mode == ModeExecuting {
		change = s.operation.change
		phase = s.operation.phase
	} else if s.mode == ModeAwaitingVerification && s.pending != nil {
		change = s.pending.change
		phase = PhaseVerify
	}
	// An external Trip conservatively records physical uncertainty even when no
	// Issue is active: the caller may be reporting unexpected plant behavior.
	issued := s.pending != nil
	fault, cancel, fresh := s.latchLocked(nil, change, phase, reason, true)
	copy := *fault
	result := resultFromChange(change)
	result.IssueCompleted = issued
	if s.operation != nil {
		result.Operation = s.operation.id
		result.owner = s.operation
	}
	result.Phase = copy.Phase
	result.Faulted = true
	result.Uncertain = copy.Uncertain
	result.Err = reason
	result.stamp = s.stampLocked()
	result.stamp.durable = fresh
	result.StartedAt = result.stamp.at
	s.reporting++
	s.mu.Unlock()
	defer s.reportingReturned()
	if cancel != nil {
		cancel()
	}
	s.completeResult(&result)
	s.closeJournalAfter(result)
	s.recordResult(RecordTrip, result)
	return copy
}

// Recover runs every Reconciler against the last committed Snapshot and, on
// success, clears the Fault while retaining the committed state. It is
// exactly [Supervisor.Adjudicate] with AdjudicateRetain and no evidence text.
// Recovery is refused while the prior Operation call or any callback it
// started remains live. A failed recovery retains the original first-cause
// Fault.
func (s *Supervisor[S, E, T]) Recover(ctx context.Context, data T) (Result[S, E], error) {
	result := s.recover(ctx, data)
	return result, result.Err
}

func (s *Supervisor[S, E, T]) recover(ctx context.Context, data T) Result[S, E] {
	return s.finalize(RecordRecover, s.adjudicateDecision(ctx, Decision[S]{Outcome: AdjudicateRetain}, data, PhaseRecover))
}

// Adjudicate resolves a latched Fault with an explicit, durable Decision.
//
// AdjudicateRetain keeps the committed state. AdjudicateAdopt commits the
// Destination of the in-doubt external Change, for the case where the
// controller provably completed the work before the fault; it requires a
// Fault that retains in-doubt Change identity. A failed preparation without
// dispatch cannot be adopted. AdjudicateOverride commits an
// explicitly selected declared state, such as a minimum-risk condition
// established outside this execution. Adopt and Override advance Revision.
//
// Every Reconciler runs against the proposed post-adjudication Snapshot and
// must agree that it matches physical and durable truth before the Supervisor
// returns to Ready. The Decision's Evidence is retained verbatim in the
// resulting RecordAdjudicate. Like Recover, Adjudicate is refused while a
// prior callback remains live, and a failed adjudication retains the original
// first-cause Fault.
func (s *Supervisor[S, E, T]) Adjudicate(ctx context.Context, decision Decision[S], data T) (Result[S, E], error) {
	result := s.finalize(RecordAdjudicate, s.adjudicateDecision(ctx, decision, data, PhaseAdjudicate))
	return result, result.Err
}

func (s *Supervisor[S, E, T]) adjudicateDecision(
	ctx context.Context, decision Decision[S], data T, phase Phase,
) Result[S, E] {
	if ctx == nil {
		return s.statusResult(phase, ErrNilContext)
	}

	s.mu.Lock()
	base := s.baseResultLocked()
	base.Evidence = decision.Evidence
	base.Adjudication = decision.Outcome
	if s.mode != ModeFaulted {
		return s.rejectLocked(base, ErrNotFaulted)
	}
	if s.busyLocked() {
		return s.rejectLocked(base, ErrCallbackRunning)
	}
	original := s.fault
	target := s.state
	switch decision.Outcome {
	case AdjudicateRetain:
	case AdjudicateAdopt:
		if !original.inDoubt {
			return s.rejectLocked(base,
				fmt.Errorf("%w: adopt requires an in-doubt external change", ErrInvalidDecision))
		}
		target = original.To
		base.Event = original.Event
		base.TransitionID = original.TransitionID
	case AdjudicateOverride:
		if !keycheck.Value(decision.State) {
			return s.rejectLocked(base, ErrInvalidKey)
		}
		if _, known := s.machine.stateIndex[decision.State]; !known {
			return s.rejectLocked(base,
				fmt.Errorf("%w: override state is undeclared", ErrInvalidDecision))
		}
		target = decision.State
	default:
		return s.rejectLocked(base,
			fmt.Errorf("%w: unknown outcome %v", ErrInvalidDecision, decision.Outcome))
	}
	if s.countersExhaustedLocked() {
		return s.rejectLocked(base, ErrCounterExhausted)
	}
	base.To = target
	change := s.currentChangeLocked()
	change.To = target
	if decision.Outcome == AdjudicateAdopt {
		change = original.Change
		base.Attempt = change.ID
		base.AttemptKey = change.Identifier()
	}
	base.Change = change
	op := s.beginOperationLocked(ctx, change, phase, &base)
	proposed := s.snapshotLocked()
	proposed.State = target
	s.mu.Unlock()

	for _, reconcile := range s.machine.reconcile {
		outcome := s.invoke(op, change, phase, func(callCtx context.Context) error {
			return reconcile(callCtx, proposed, data)
		})
		if outcome.err != nil {
			return s.latchResult(base, change, phase, outcome.err, false)
		}
	}
	return s.finishOperation(base, change, phase, nil)
}

// Snapshot returns the last committed logical state and revision.
func (s *Supervisor[S, E, T]) Snapshot() Snapshot[S, E] {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshotLocked()
}

// Status returns one atomic execution-health snapshot.
func (s *Supervisor[S, E, T]) Status() Status[S, E] {
	s.mu.Lock()
	defer s.mu.Unlock()
	status := Status[S, E]{
		Mode:     s.mode,
		Snapshot: s.snapshotLocked(),
		Attempt:  s.attempt,
		Restarts: s.restarts,
	}
	if s.operation != nil {
		status.CallbackRunning = s.operation.callbacks != 0
		status.OperationRunning = true
		status.Operation = s.operation.id
		status.Active = s.operation.change
		status.Phase = s.operation.phase
		status.StartedAt = s.operation.startedAt
		status.Deadline = s.operation.deadline
	}
	if s.pending != nil {
		pending := s.pending.change
		status.Pending = &pending
		status.VerificationDeadline = s.pending.deadline
	}
	status.RecorderRunning = s.recorderGate.busy
	status.JournalRunning = s.journalGate.busy
	status.ReportingRunning = s.reporting != 0
	status.CallbackRunning = status.CallbackRunning || s.recorderGate.busy || s.journalGate.busy
	status.RecordsExhausted = s.nextRecord == math.MaxUint64
	status.RecordsDropped = s.history.dropped
	status.RecorderFailures = s.recorderFailures
	status.RecorderError = s.recorderError
	status.JournalError = s.journalHealth.message
	if s.fault != nil {
		status.Fault = s.fault.snapshot()
	}
	return status
}

func (s *Supervisor[S, E, T]) verificationExpired(attempt, timerVersion uint64) {
	s.mu.Lock()
	if s.mode != ModeAwaitingVerification || s.pending == nil ||
		s.pending.change.ID != attempt || s.pending.timerVersion != timerVersion {
		s.mu.Unlock()
		return
	}
	now := s.clock.Now()
	if now.Before(s.pending.deadline) {
		remaining := s.pending.deadline.Sub(now)
		s.timer = s.clock.AfterFunc(remaining, func() { s.verificationExpired(attempt, timerVersion) })
		s.mu.Unlock()
		return
	}
	result, cancel := s.expireVerificationLocked()
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.finalize(RecordVerificationExpired, result)
}

// expireVerificationLocked owns the complete publication lifetime regardless
// of whether Verify or a timer detected expiry. The caller holds mu and must
// finalize the result after unlocking. Any existing Operation retains its own
// public-call ownership; expiry only borrows it to account for callbacks.
func (s *Supervisor[S, E, T]) expireVerificationLocked() (Result[S, E], context.CancelFunc) {
	change := s.pending.change
	fault, cancel, fresh := s.latchLocked(nil, change, PhaseVerify, ErrVerificationTimeout, true)
	result := resultFromChange(change)
	result.Phase = PhaseVerify
	result.IssueCompleted = true
	result.Faulted = true
	result.Uncertain = true
	result.Err = fault
	result.stamp = s.stampLocked()
	result.stamp.durable = fresh
	result.StartedAt = result.stamp.at
	s.reporting++
	result.owner = s.operation
	result.reporting = true
	return result, cancel
}

func (s *Supervisor[S, E, T]) currentChangeLocked() Change[S, E] {
	return Change[S, E]{
		Attempt: Attempt[S, E]{
			DefinitionID:  s.machine.id,
			ExecutionID:   s.executionID,
			IncarnationID: s.incarnationID,
			ID:            s.attempt,
			Revision:      s.revision,
			From:          s.state,
		},
		To: s.state,
	}
}

func (s *Supervisor[S, E, T]) baseResultLocked() Result[S, E] {
	return Result[S, E]{
		DefinitionID:  s.machine.id,
		ExecutionID:   s.executionID,
		IncarnationID: s.incarnationID,
		Attempt:       s.attempt,
		AttemptKey:    AttemptID{ExecutionID: s.executionID, IncarnationID: s.incarnationID, Sequence: s.attempt},
		Revision:      s.revision,
		From:          s.state,
		To:            s.state,
	}
}

func (s *Supervisor[S, E, T]) statusResult(phase Phase, err error) Result[S, E] {
	s.mu.Lock()
	result := s.baseResultLocked()
	result.Phase = phase
	return s.rejectLocked(result, err)
}

// rejectLocked records a refusal before admission, preserving any latched
// Fault and its uncertainty. It releases mu without starting an Operation.
func (s *Supervisor[S, E, T]) rejectLocked(result Result[S, E], err error) Result[S, E] {
	result.Err = err
	if s.mode == ModeFaulted {
		result.Faulted = true
		result.Uncertain = s.fault.Uncertain
	}
	result.stamp = s.stampLocked()
	s.mu.Unlock()
	return result
}

func (s *Supervisor[S, E, T]) completeResult(result *Result[S, E]) {
	result.CompletedAt = result.stamp.at
	if !result.stamp.ok {
		result.CompletedAt = s.clock.Now()
	}
	if result.Operation == 0 && result.StartedAt.IsZero() {
		result.StartedAt = result.CompletedAt
	}
}

func resultFromChange[S, E comparable](change Change[S, E]) Result[S, E] {
	return Result[S, E]{
		DefinitionID:  change.DefinitionID,
		ExecutionID:   change.ExecutionID,
		IncarnationID: change.IncarnationID,
		Change:        change,
		Attempt:       change.ID,
		AttemptKey:    change.Identifier(),
		Revision:      change.Revision,
		StartedAt:     change.StartedAt,
		From:          change.From,
		Event:         change.Event,
		TransitionID:  change.TransitionID,
		To:            change.To,
		Selected:      change.TransitionID != "",
	}
}

func (s *Supervisor[S, E, T]) runChecks(
	base Result[S, E],
	change Change[S, E],
	phase Phase,
	checks []Check[S, E, T],
	data T,
	uncertain bool,
) (Result[S, E], bool) {
	for _, check := range checks {
		outcome := s.invoke(base.owner, change, phase, func(callCtx context.Context) error {
			return check(callCtx, change, data)
		})
		if outcome.err == nil {
			continue
		}
		return s.latchResult(base, change, phase, outcome.err, uncertain), true
	}
	return base, false
}
