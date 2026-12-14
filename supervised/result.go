package supervised

import (
	"errors"
	"fmt"
	"time"

	"github.com/open-ships/statemachine"
)

var (
	// ErrNotPermitted is statemachine.ErrNotPermitted.
	ErrNotPermitted = statemachine.ErrNotPermitted

	// ErrInvalidKey reports an unhashable or non-reflexive state or event.
	ErrInvalidKey = statemachine.ErrInvalidKey

	// ErrNilMachine reports a missing or uncompiled strict Machine.
	ErrNilMachine = errors.New("supervised: nil or uncompiled machine")
	// ErrInvalidLimits reports zero or negative execution limits.
	ErrInvalidLimits = errors.New("supervised: limits must be positive and finite")
	// ErrNotStarted reports Issue before successful Start.
	ErrNotStarted = errors.New("supervised: supervisor not started")
	// ErrAlreadyStarted reports Start after successful startup.
	ErrAlreadyStarted = errors.New("supervised: supervisor already started")
	// ErrBusy reports overlap with a callback-bearing operation.
	ErrBusy = errors.New("supervised: operation already in flight")
	// ErrAwaitingVerification reports Issue while a Change awaits Verify.
	ErrAwaitingVerification = errors.New("supervised: awaiting verification")
	// ErrNoPending reports Verify without an issued Change.
	ErrNoPending = errors.New("supervised: no change awaits verification")
	// ErrStaleAttempt reports Verify with the wrong Attempt identifier.
	ErrStaleAttempt = errors.New("supervised: stale attempt")
	// ErrFaulted reports that a Fault is latched.
	ErrFaulted = errors.New("supervised: fault latched")
	// ErrNotFaulted reports Recover without a latched Fault.
	ErrNotFaulted = errors.New("supervised: no fault to recover")
	// ErrCallbackRunning reports recovery while a timed-out callback still runs.
	ErrCallbackRunning = errors.New("supervised: callback still running")
	// ErrOperationTimeout reports expiration of an operation's execution budget.
	ErrOperationTimeout = errors.New("supervised: operation timed out")
	// ErrVerificationTimeout reports an issued Change not verified in time.
	ErrVerificationTimeout = errors.New("supervised: verification timed out")
	// ErrExecutionStopped reports runtime.Goexit from a callback.
	ErrExecutionStopped = errors.New("supervised: callback stopped its goroutine")
	// ErrDefinitionMismatch reports restoration under a different definition ID.
	ErrDefinitionMismatch = errors.New("supervised: snapshot definition mismatch")
	// ErrUnknownState reports restoration at an undeclared state.
	ErrUnknownState = errors.New("supervised: snapshot state is undeclared")
	// ErrUnknownEvent reports an Issue value absent from the compiled Definition.
	ErrUnknownEvent = errors.New("supervised: event is undeclared")
	// ErrCounterExhausted reports an Attempt or Revision counter at MaxUint64.
	ErrCounterExhausted = errors.New("supervised: counter exhausted")
	// ErrInvalidSnapshot reports missing identity or inconsistent durable evidence.
	ErrInvalidSnapshot = errors.New("supervised: invalid snapshot identity or recovery evidence")
	// ErrSnapshotVersion reports a Snapshot whose schema version this module
	// does not understand. Migrate the stored Snapshot before restoring.
	ErrSnapshotVersion = errors.New("supervised: unsupported snapshot version")
	// ErrInvalidDecision reports an Adjudicate call whose Decision is not
	// applicable to the latched Fault: an unknown Outcome, adoption without an
	// in-doubt external Change, or an override to an undeclared state.
	ErrInvalidDecision = errors.New("supervised: adjudication decision is not applicable")
	// ErrRestoredInDoubt reports a restored Snapshot whose prior execution may
	// have issued physical work or retained a Fault.
	ErrRestoredInDoubt = errors.New("supervised: restored execution requires reconciliation")
	// ErrJournalRequired reports safety configuration that requires a durable
	// Journal but did not provide one.
	ErrJournalRequired = errors.New("supervised: durable journal is required")
	// ErrJournal reports failure to durably prepare an external Issue.
	ErrJournal = errors.New("supervised: durable journal failed")
	// ErrDeliveryBusy reports an adapter still delivering an earlier outcome.
	ErrDeliveryBusy = errors.New("supervised: adapter delivery already in flight")
	// ErrTripped is used when Trip receives a nil reason.
	ErrTripped = errors.New("supervised: externally tripped")
	// ErrViolation identifies a mandatory check that returned an error.
	ErrViolation = errors.New("supervised: mandatory check failed")
	// ErrNilContext reports a nil context argument.
	ErrNilContext = errors.New("supervised: nil context")
	// ErrNilWriter reports a nil DOT destination.
	ErrNilWriter = errors.New("supervised: nil writer")
)

// Phase identifies the execution phase represented by a Result or Fault.
type Phase uint8

const (
	PhaseNone Phase = iota
	PhaseStart
	PhasePrecondition
	PhaseSelection
	PhaseGuard
	PhaseInvariant
	PhaseIssue
	PhaseVerify
	PhasePostcondition
	PhaseCommit
	PhaseRecover
	PhaseTrip
	PhaseAdjudicate
)

func (p Phase) String() string {
	switch p {
	case PhaseNone:
		return "none"
	case PhaseStart:
		return "start"
	case PhasePrecondition:
		return "precondition"
	case PhaseSelection:
		return "selection"
	case PhaseGuard:
		return "guard"
	case PhaseInvariant:
		return "invariant"
	case PhaseIssue:
		return "issue"
	case PhaseVerify:
		return "verify"
	case PhasePostcondition:
		return "postcondition"
	case PhaseCommit:
		return "commit"
	case PhaseRecover:
		return "recover"
	case PhaseTrip:
		return "trip"
	case PhaseAdjudicate:
		return "adjudicate"
	default:
		return fmt.Sprintf("Phase(%d)", uint8(p))
	}
}

// Mode identifies a Supervisor's execution mode.
type Mode uint8

const (
	ModeStopped Mode = iota
	ModeReady
	ModeExecuting
	ModeAwaitingVerification
	ModeFaulted
)

func (m Mode) String() string {
	switch m {
	case ModeStopped:
		return "stopped"
	case ModeReady:
		return "ready"
	case ModeExecuting:
		return "executing"
	case ModeAwaitingVerification:
		return "awaiting verification"
	case ModeFaulted:
		return "faulted"
	default:
		return fmt.Sprintf("Mode(%d)", uint8(m))
	}
}

// DefaultMaxRecords is the in-process lifecycle Record retention used when
// Limits.MaxRecords is zero.
const DefaultMaxRecords = 1024

// Limits bounds one callback-bearing operation, the interval between Issue and
// Verify, and in-process lifecycle Record retention. Both timeouts must be
// positive.
//
// MaxRecords bounds the Records history retained in memory: once full, the
// oldest Record is dropped for each new one and Status.RecordsDropped counts
// the loss. Zero means [DefaultMaxRecords]; a negative value is invalid.
// Durable, unbounded history belongs to the Recorder seam, not this buffer.
type Limits struct {
	OperationTimeout    time.Duration
	VerificationTimeout time.Duration
	MaxRecords          int
}

// PendingSnapshot is the durable identity of external work that may have
// reached a controller. It is evidence for reconciliation, never authority to
// replay or commit the Change. IssuedAt records the start of preparation
// and may be zero. Pending identity and InDoubt establish the evidence.
type PendingSnapshot[S, E comparable] struct {
	StartedAt            time.Time
	Attempt              AttemptID
	Revision             uint64
	From                 S
	Event                E
	TransitionID         string
	To                   S
	IssuedAt             time.Time
	VerificationDeadline time.Time
}

// SnapshotVersion is the Snapshot schema version this module reads and
// writes. Restore rejects any other value with [ErrSnapshotVersion], so a
// fielded journal can be migrated explicitly instead of being reinterpreted
// silently.
const SnapshotVersion uint32 = 2

// Snapshot is the durable execution state required to restore a Supervisor. It
// carries non-reusable execution identity and typed in-doubt Change identity;
// it contains no claim about external physical state. Start reconciles a clean
// Snapshot, while an in-doubt or faulted restore requires Recover or
// Adjudicate.
//
// Restarts counts saved restorations and Records is the saved sequence
// high-water mark. Restore increments Restarts, resumes sequencing at Records,
// and creates a fresh random IncarnationID. Record identity is therefore
// (ExecutionID, IncarnationID, Seq), including when the same Snapshot is
// restored repeatedly before newer counters can be saved. Random identities
// establish uniqueness, not ordering, freshness, or exclusive writer authority.
//
// A Snapshot proves nothing about its own freshness: an attacker or a
// misconfigured restore path can present a valid older Snapshot. Rollback
// detection needs an external durable authority — compare Revision, Attempt,
// and Restarts against independently stored high-water marks before trusting
// a restored execution.
type Snapshot[S, E comparable] struct {
	Version       uint32
	DefinitionID  string
	ExecutionID   string
	IncarnationID string
	Restarts      uint64
	State         S
	Revision      uint64
	Attempt       uint64
	Records       uint64
	Pending       *PendingSnapshot[S, E]
	InDoubt       bool
	Faulted       bool
	Uncertain     bool
	FaultPhase    Phase
	FaultCause    string
	RecordedAt    time.Time
}

// Adjudication selects the recovery outcome for a latched Fault. The zero
// value is invalid so an accidental zero Decision can never adjudicate.
type Adjudication uint8

const (
	// AdjudicateRetain keeps the last committed state. Recover is exactly
	// this adjudication with no supporting evidence text.
	AdjudicateRetain Adjudication = iota + 1
	// AdjudicateAdopt commits the Destination of the in-doubt external
	// Change, on application evidence that the controller completed it.
	AdjudicateAdopt
	// AdjudicateOverride commits an explicitly selected declared state, such
	// as a minimum-risk condition established outside this execution.
	AdjudicateOverride
)

func (a Adjudication) String() string {
	switch a {
	case AdjudicateRetain:
		return "retain"
	case AdjudicateAdopt:
		return "adopt"
	case AdjudicateOverride:
		return "override"
	default:
		return fmt.Sprintf("Adjudication(%d)", uint8(a))
	}
}

// Decision is one explicit, auditable reconciliation outcome presented to
// [Supervisor.Adjudicate]. State is read only for AdjudicateOverride.
// Evidence is retained verbatim in the resulting lifecycle Record; it should
// identify the application facts — controller acknowledgements, operator
// authority, sensor readings — that justify the outcome.
type Decision[S comparable] struct {
	Outcome  Adjudication
	State    S
	Evidence string
}

// Result describes one Start, Attempt, Verify, Recover, or Adjudicate
// outcome. The public operation also returns Err separately so tooling can
// detect discarded failures. IssueCompleted false never proves that an
// external system did not receive a partial command.
type Result[S, E comparable] struct {
	DefinitionID   string
	ExecutionID    string
	IncarnationID  string
	Operation      uint64
	AttemptKey     AttemptID
	Attempt        uint64
	Revision       uint64
	From           S
	Event          E
	TransitionID   string
	To             S
	Phase          Phase
	Selected       bool
	IssueCompleted bool
	Verified       bool
	Committed      bool
	Faulted        bool
	Uncertain      bool
	// Evidence echoes the Decision text of an Adjudicate outcome.
	Evidence     string
	Adjudication Adjudication
	// Change preserves the selected command identity independently of outcome Revision and operation timing.
	Change      Change[S, E]
	StartedAt   time.Time
	CompletedAt time.Time
	Err         error

	// stamp is the causal record identity assigned under the Supervisor lock
	// at the instant this outcome was decided. It is transport for the
	// lifecycle Record, never part of the public outcome.
	stamp recordStamp
	owner *activeOperation[S, E]
	// reporting owns publication without owning the enclosing Operation call.
	// Timer expiry may borrow an Issue's owner for callback accounting.
	reporting bool
}

// Fault is an outward snapshot of the immutable first cause retained privately
// by a Supervisor. Mutating this copy cannot change Supervisor state. Uncertain
// means external physical effects may have occurred or remain in progress.
type Fault[S, E comparable] struct {
	Change               Change[S, E]
	DefinitionID         string
	ExecutionID          string
	IncarnationID        string
	Attempt              uint64
	Revision             uint64
	State                S
	Event                E
	TransitionID         string
	To                   S
	Phase                Phase
	Uncertain            bool
	IssuedAt             time.Time
	VerificationDeadline time.Time
	OccurredAt           time.Time
	CauseText            string
	Cause                error
}

func (f *Fault[S, E]) Error() string {
	return safeErrorText(f)
}

// Unwrap makes every Fault match ErrFaulted and its application cause.
func (f *Fault[S, E]) Unwrap() []error {
	if f == nil {
		return nil
	}
	return []error{ErrFaulted, f.Cause}
}

// PanicError reports a panic value contained inside a supervised callback.
type PanicError struct {
	Value any
	Stack string
}

func (e *PanicError) Error() string {
	return safeErrorText(e)
}

// ViolationError preserves the mandatory check's reason.
type ViolationError struct {
	Phase  Phase
	Reason error
}

func (e *ViolationError) Error() string {
	return safeErrorText(e)
}

func (e *ViolationError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{ErrViolation, e.Reason}
}

type operationTimeoutError struct {
	cause error
}

func (e *operationTimeoutError) Error() string {
	return safeErrorText(e)
}

func (e *operationTimeoutError) Unwrap() []error {
	return []error{ErrOperationTimeout, e.cause}
}

type refusal[S, E comparable] struct {
	from   S
	event  E
	unwrap []error
}

func (r *refusal[S, E]) Error() string {
	return safeErrorText(r)
}

func (r *refusal[S, E]) Unwrap() []error { return r.unwrap }
