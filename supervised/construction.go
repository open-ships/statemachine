package supervised

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"

	"github.com/open-ships/statemachine/internal/keycheck"
)

// New creates a stopped Supervisor at the Machine's canonical initial state.
// Start must reconcile application state before Issue is accepted.
//
// A Machine that declares external Issue actions is refused with
// ErrJournalRequired: durable in-doubt preparation is the default for
// external work. Use NewWithOptions with a Journal, or acknowledge volatile
// in-doubt state explicitly with Options.Unjournaled.
func New[S, E comparable, T any](
	machine *Machine[S, E, T],
	limits Limits,
) (*Supervisor[S, E, T], error) {
	return NewWithOptions(machine, Options[S, E]{Limits: limits})
}

// NewWithClock is like New and uses clock for operation and verification
// deadlines and evidentiary timestamps.
func NewWithClock[S, E comparable, T any](
	machine *Machine[S, E, T], limits Limits, clock Clock,
) (*Supervisor[S, E, T], error) {
	return NewWithOptions(machine, Options[S, E]{Limits: limits, Clock: clock})
}

// NewWithOptions constructs a Supervisor with explicit clock, durability, and
// recording seams. A Machine with external Issue actions requires either a
// Journal or the explicitly named Options.Unjournaled acknowledgement.
func NewWithOptions[S, E comparable, T any](
	machine *Machine[S, E, T], options Options[S, E],
) (*Supervisor[S, E, T], error) {
	return newSupervisor(machine, options, nil)
}

// Restore creates a stopped Supervisor from a logical Snapshot. The schema
// version, definition ID, state, counters, and in-doubt structure are
// validated, but Start must still reconcile the Snapshot with physical and
// durable application state, and rollback to a valid older Snapshot must be
// excluded by an external durable authority.
//
// Restoration increments the execution's Restarts incarnation and resumes
// lifecycle Record sequencing at the Snapshot's Records high-water mark, so
// durable Record identity is never reused. Like New, Restore refuses a
// Machine with external Issue actions; use RestoreWithOptions.
func Restore[S, E comparable, T any](
	machine *Machine[S, E, T],
	snapshot Snapshot[S, E],
	limits Limits,
) (*Supervisor[S, E, T], error) {
	return RestoreWithOptions(machine, snapshot, Options[S, E]{Limits: limits})
}

// RestoreWithClock is like Restore and uses clock for operation and verification
// deadlines and evidentiary timestamps.
func RestoreWithClock[S, E comparable, T any](
	machine *Machine[S, E, T], snapshot Snapshot[S, E], limits Limits, clock Clock,
) (*Supervisor[S, E, T], error) {
	return RestoreWithOptions(machine, snapshot, Options[S, E]{Limits: limits, Clock: clock})
}

// RestoreWithOptions is like Restore with explicit clock, durability, and
// recording seams, under the same Journal requirement as NewWithOptions.
func RestoreWithOptions[S, E comparable, T any](
	machine *Machine[S, E, T], snapshot Snapshot[S, E], options Options[S, E],
) (*Supervisor[S, E, T], error) {
	return newSupervisor(machine, options, &snapshot)
}

// Fresh and restored Supervisors share the same configuration checks and
// defaults. A fresh execution uses its first incarnation as its identity.
func newSupervisor[S, E comparable, T any](
	machine *Machine[S, E, T], options Options[S, E], saved *Snapshot[S, E],
) (*Supervisor[S, E, T], error) {
	if !machine.compiled() {
		return nil, ErrNilMachine
	}
	if options.RecorderTimeout < 0 {
		return nil, ErrInvalidLimits
	}
	if options.Journal == nil && (options.RequireJournal || machine.external && !options.Unjournaled) {
		return nil, ErrJournalRequired
	}
	if err := validateLimits(options.Limits); err != nil {
		return nil, err
	}
	if saved != nil {
		if err := machine.validateSnapshot(saved); err != nil {
			return nil, err
		}
	}
	incarnationID, err := newExecutionID()
	if err != nil {
		return nil, err
	}
	if options.RecorderTimeout == 0 {
		options.RecorderTimeout = options.Limits.OperationTimeout
	}
	s := &Supervisor[S, E, T]{
		machine:         *machine,
		limits:          options.Limits,
		clock:           normalizedClock(options.Clock),
		mode:            ModeStopped,
		state:           machine.initial,
		executionID:     incarnationID,
		incarnationID:   incarnationID,
		history:         recordHistory[S, E]{limit: resolvedMaxRecords(options.Limits)},
		recorder:        options.Recorder,
		recorderTimeout: options.RecorderTimeout,
		journal:         options.Journal,
	}
	if saved != nil {
		s.restoreSnapshot(saved)
	}
	return s, nil
}

func (machine *Machine[S, E, T]) validateSnapshot(snapshot *Snapshot[S, E]) error {
	if snapshot.Version != SnapshotVersion {
		return ErrSnapshotVersion
	}
	if snapshot.DefinitionID != machine.id {
		return ErrDefinitionMismatch
	}
	if snapshot.ExecutionID == "" || snapshot.IncarnationID == "" {
		return ErrInvalidSnapshot
	}
	if !keycheck.Value(snapshot.State) {
		return ErrInvalidKey
	}
	if _, known := machine.stateIndex[snapshot.State]; !known {
		return ErrUnknownState
	}
	if snapshot.Revision == math.MaxUint64 || snapshot.Restarts == math.MaxUint64 || snapshot.Records >= math.MaxUint64-recordSeqMargin {
		return ErrCounterExhausted
	}
	if snapshot.InDoubt != (snapshot.Pending != nil) {
		return ErrInvalidSnapshot
	}
	// A clean restore must not silently discard independent evidence of a fault.
	if !snapshot.Faulted && (snapshot.FaultPhase != PhaseNone || snapshot.FaultCause != "" ||
		(snapshot.Uncertain && !snapshot.InDoubt)) {
		return ErrInvalidSnapshot
	}
	if pending := snapshot.Pending; pending != nil {
		if !keycheck.Value(pending.From) || !keycheck.Value(pending.Event) || !keycheck.Value(pending.To) {
			return ErrInvalidKey
		}
		if pending.Attempt.ExecutionID != snapshot.ExecutionID || pending.Attempt.IncarnationID == "" || pending.Attempt.Sequence == 0 ||
			pending.Attempt.Sequence > snapshot.Attempt || pending.Revision != snapshot.Revision ||
			pending.From != snapshot.State {
			return ErrInvalidSnapshot
		}
		matched := false
		for _, transition := range machine.rows[transitionKey[S, E]{pending.From, pending.Event}] {
			if transition.id == pending.TransitionID && transition.to == pending.To && transition.issue != nil {
				matched = true
				break
			}
		}
		if !matched {
			return ErrInvalidSnapshot
		}
	}
	return nil
}

func (s *Supervisor[S, E, T]) restoreSnapshot(snapshot *Snapshot[S, E]) {
	s.state = snapshot.State
	s.restarts = snapshot.Restarts + 1
	s.revision = snapshot.Revision
	s.attempt = snapshot.Attempt
	s.executionID = snapshot.ExecutionID
	s.nextRecord = snapshot.Records
	if snapshot.InDoubt || snapshot.Faulted {
		cause := ErrRestoredInDoubt
		if snapshot.FaultCause != "" {
			cause = errors.New(snapshot.FaultCause)
		}
		s.mode = ModeFaulted
		s.fault = &faultRecord[S, E]{inDoubt: snapshot.InDoubt, Fault: Fault[S, E]{
			DefinitionID: s.machine.id, ExecutionID: snapshot.ExecutionID, IncarnationID: snapshot.IncarnationID,
			Attempt: snapshot.Attempt, Revision: snapshot.Revision,
			State: snapshot.State, Phase: snapshot.FaultPhase,
			Uncertain:  snapshot.Uncertain || snapshot.InDoubt,
			OccurredAt: snapshot.RecordedAt, CauseText: cause.Error(), Cause: cause,
		}}
		if pending := snapshot.Pending; pending != nil {
			s.fault.Change = Change[S, E]{Attempt: Attempt[S, E]{
				DefinitionID: s.machine.id, ExecutionID: pending.Attempt.ExecutionID,
				IncarnationID: pending.Attempt.IncarnationID, ID: pending.Attempt.Sequence,
				Revision: pending.Revision, StartedAt: pending.StartedAt,
				From: pending.From, Event: pending.Event,
			}, TransitionID: pending.TransitionID, To: pending.To}
			s.fault.IncarnationID = pending.Attempt.IncarnationID
			s.fault.Attempt = pending.Attempt.Sequence
			s.fault.Event = pending.Event
			s.fault.TransitionID = pending.TransitionID
			s.fault.To = pending.To
			s.fault.IssuedAt = pending.IssuedAt
			s.fault.VerificationDeadline = pending.VerificationDeadline
		}
	}
}

func newExecutionID() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", fmt.Errorf("supervised: create execution identity: %w", err)
	}
	return hex.EncodeToString(bytes[:]), nil
}

func resolvedMaxRecords(limits Limits) int {
	if limits.MaxRecords == 0 {
		return DefaultMaxRecords
	}
	return limits.MaxRecords
}

func validateLimits(limits Limits) error {
	if limits.OperationTimeout <= 0 || limits.VerificationTimeout <= 0 {
		return ErrInvalidLimits
	}
	if limits.MaxRecords < 0 {
		return ErrInvalidLimits
	}
	return nil
}
