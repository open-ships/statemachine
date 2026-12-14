package supervised

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOlderJournalSuccessCannotClearNewerFailure(t *testing.T) {
	for _, first := range []string{"startup", "preparation"} {
		t.Run(first, func(t *testing.T) {
			entered := make(chan Snapshot[testState, testEvent], 1)
			release := make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			defer resume()
			var paused atomic.Bool
			s, err := NewWithOptions(MustCompile(validDefinition()), Options[testState, testEvent]{
				Limits: limits(), RecorderTimeout: 10 * time.Second,
				Journal: func(_ context.Context, snap Snapshot[testState, testEvent]) error {
					if (first == "startup" || snap.InDoubt) && paused.CompareAndSwap(false, true) {
						entered <- snap
						<-release
					}
					return nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			if first == "preparation" {
				if _, err := s.Start(ctx, &testData{}); err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan error, 1)
			go func() {
				if first == "startup" {
					_, err := s.Start(ctx, &testData{})
					done <- err
				} else {
					_, err := s.Issue(ctx, testStart, &testData{})
					done <- err
				}
			}()
			saved := stableAwait(t, entered)
			s.Trip(errTrip)
			during := s.Status()
			resume()
			err = stableAwait(t, done)
			if first == "startup" && err != nil || first == "preparation" && !errors.Is(err, errTrip) {
				t.Fatalf("interrupted %s returned %v", first, err)
			}
			stableWaitIdle(t, s)
			after := s.Status()
			if during.JournalError != ErrDeliveryBusy.Error() || after.JournalError != during.JournalError ||
				saved.Faulted || saved.InDoubt != (first == "preparation") || !after.Snapshot.Faulted || after.Snapshot.InDoubt {
				t.Fatalf("saved = %+v, during = %+v, after = %+v", saved, during, after)
			}
			if _, err := s.Adjudicate(ctx, Decision[testState]{Outcome: AdjudicateAdopt}, &testData{}); !errors.Is(err, ErrInvalidDecision) {
				t.Fatalf("adopt without dispatch = %v", err)
			}
			if _, err := s.Recover(ctx, &testData{}); err != nil || s.Status().JournalError != "" {
				t.Fatalf("newer successful write did not clear health: %v, %+v", err, s.Status())
			}
		})
	}
}

func TestEmptyAdapterErrorLeavesVisibleHealth(t *testing.T) {
	s, err := NewWithOptions(MustCompile(validDefinition()), Options[testState, testEvent]{
		Limits:   limits(),
		Journal:  func(context.Context, Snapshot[testState, testEvent]) error { return errors.New("") },
		Recorder: func(context.Context, Record[testState, testEvent]) error { return errors.New("") },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Start(t.Context(), &testData{}); err != nil {
		t.Fatal(err)
	}
	if status := s.Status(); status.JournalError == "" || status.RecorderError == "" || status.RecorderFailures != 2 {
		t.Fatalf("missing failure indication: %+v", status)
	}
}

func TestZeroTimePreparationSurvivesTripAndRepeatedRestore(t *testing.T) {
	clock := &fakeClock{}
	log := &journalLog{}
	machine := MustCompile(validDefinition())
	s, err := NewWithOptions(machine, Options[testState, testEvent]{
		Limits: limits(), Clock: clock, Journal: log.journal(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := s.Start(ctx, &testData{}); err != nil {
		t.Fatal(err)
	}
	issued, err := s.Issue(ctx, testStart, &testData{})
	if err != nil || !issued.IssueCompleted {
		t.Fatalf("Issue = %+v, %v", issued, err)
	}
	writes := log.all()
	if len(writes) != 2 || !writes[1].InDoubt || writes[1].Pending == nil ||
		writes[1].Pending.Attempt != issued.AttemptKey || !writes[1].Pending.IssuedAt.IsZero() {
		t.Fatalf("durable preparation = %+v", writes)
	}
	waiting := s.Snapshot()
	clock.advance(time.Millisecond)
	s.Trip(errTrip)
	records := s.Records()
	trip := records[len(records)-1]
	if trip.Kind != RecordTrip || !trip.Issued || trip.Change != issued.Change || trip.Verified ||
		trip.Committed || trip.OperationStartedAt != clock.Now() || trip.OperationStartedAt == trip.Change.StartedAt {
		t.Fatalf("Trip lost command or operation evidence: %+v", trip)
	}
	for _, snap := range []Snapshot[testState, testEvent]{writes[1], waiting, s.Snapshot()} {
		if !snap.InDoubt || snap.Pending == nil {
			t.Fatalf("missing zero-time evidence: %+v", snap)
		}
		original := *snap.Pending
		var restored *Supervisor[testState, testEvent, *testData]
		for range 2 {
			restored, err = restoreUnjournaled(machine, snap, limits())
			if err != nil {
				t.Fatal(err)
			}
			snap = restored.Snapshot()
			if !snap.Faulted || !snap.InDoubt || !snap.Uncertain || snap.Pending == nil || *snap.Pending != original {
				t.Fatalf("lost preparation during restore: %+v", snap)
			}
		}
		adopted, err := restored.Adjudicate(ctx, Decision[testState]{Outcome: AdjudicateAdopt}, &testData{})
		if err != nil || !adopted.Committed || adopted.Change != issued.Change || adopted.Revision != 1 || restored.Snapshot().InDoubt {
			t.Fatalf("zero-time adoption = %+v, %v", adopted, err)
		}
	}
}

func TestRestoreRejectsFaultEvidenceOnCleanSnapshot(t *testing.T) {
	machine := MustCompile(validDefinition())
	s, err := newUnjournaled(machine, limits())
	if err != nil {
		t.Fatal(err)
	}
	clean := s.Snapshot()
	s.Trip(errTrip)
	lostBit := s.Snapshot()
	lostBit.Faulted = false
	phase, cause, uncertain := clean, clean, clean
	phase.FaultPhase = PhaseTrip
	cause.FaultCause = errTrip.Error()
	uncertain.Uncertain = true
	for _, snap := range []Snapshot[testState, testEvent]{lostBit, phase, cause, uncertain} {
		if _, err := restoreUnjournaled(machine, snap, limits()); !errors.Is(err, ErrInvalidSnapshot) {
			t.Fatalf("restored contradictory snapshot %+v: %v", snap, err)
		}
	}
}

func TestUnsequencedFaultSaveFailureSurvivesEarlierSuccess(t *testing.T) {
	m := MustCompile(validDefinition())
	seed, err := newUnjournaled(m, limits())
	if err != nil {
		t.Fatal(err)
	}
	snap := seed.Snapshot()
	snap.Records = math.MaxUint64 - recordSeqMargin - 1
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	s, err := RestoreWithOptions(m, snap, Options[testState, testEvent]{
		Limits: limits(),
		Journal: func(context.Context, Snapshot[testState, testEvent]) error {
			close(entered)
			<-release
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.Start(t.Context(), &testData{})
		done <- err
	}()
	stableAwait(t, entered)
	for range recordSeqMargin {
		if _, e := s.Start(t.Context(), &testData{}); !errors.Is(e, ErrAlreadyStarted) {
			t.Fatalf("expected already started, got %v", e)
		}
	}
	s.Trip(errTrip)
	during := s.Status()
	resume()
	if err := stableAwait(t, done); err != nil {
		t.Fatal(err)
	}
	after := s.Status()
	if !after.RecordsExhausted || !after.Snapshot.Faulted || during.JournalError == "" || after.JournalError != during.JournalError {
		t.Fatalf("during = %+v, after = %+v", during, after)
	}
}

func TestCounterExhaustionDuringVerifyRetainsIssuedChange(t *testing.T) {
	m := MustCompile(validDefinition())
	seed, err := newUnjournaled(m, limits())
	if err != nil {
		t.Fatal(err)
	}
	snap := seed.Snapshot()
	snap.Records = math.MaxUint64 - recordSeqMargin - 2
	s, err := restoreUnjournaled(m, snap, limits())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Start(t.Context(), &testData{}); err != nil {
		t.Fatal(err)
	}
	issued, err := s.Issue(t.Context(), testStart, &testData{})
	if err != nil {
		t.Fatal(err)
	}
	verify, err := s.Verify(t.Context(), issued.AttemptKey, &testData{})
	if !errors.Is(err, ErrCounterExhausted) {
		t.Fatalf("wanted exhaustion, got %v", err)
	}
	records := s.Records()
	last := records[len(records)-1]
	if !verify.IssueCompleted || verify.Change != issued.Change || last.Change != issued.Change || !last.Issued {
		t.Fatalf("Verify.IssueCompleted=%t Verify.Change=%v Record.Issued=%t Record.Change=%v Fault.Change matches issued=%t", verify.IssueCompleted, verify.Change, last.Issued, last.Change, s.Status().Fault.Change == issued.Change)
	}
}

func TestFailedJournalPreparationAtDeadlinePreservesBothCauses(t *testing.T) {
	m := MustCompile(validDefinition())
	clock := newFakeClock()
	disk := errors.New("disk failed")
	s, err := NewWithOptions(m, Options[testState, testEvent]{Limits: limits(), Clock: clock, Journal: func(_ context.Context, snap Snapshot[testState, testEvent]) error {
		if snap.InDoubt {
			clock.advance(limits().OperationTimeout)
			return disk
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Start(t.Context(), &testData{}); err != nil {
		t.Fatal(err)
	}
	made, err := s.Issue(t.Context(), testStart, &testData{})
	if !errors.Is(err, ErrJournal) || !errors.Is(err, disk) || !errors.Is(err, ErrOperationTimeout) {
		t.Fatalf("elapsed=%v timeout=%t journal=%t disk=%t err=%v", made.CompletedAt.Sub(made.StartedAt), errors.Is(err, ErrOperationTimeout), errors.Is(err, ErrJournal), errors.Is(err, disk), err)
	}
}

func TestDeliveryCompletionEnforcesDeadlineWithoutNotification(t *testing.T) {
	deadline := time.Now()
	failure := errors.New("write failed")
	for _, delta := range []time.Duration{-1, 0, 1} {
		for _, cause := range []error{nil, failure, context.DeadlineExceeded} {
			err := deliveryOutcome(cause, deadline.Add(delta), deadline)
			wantTimeout := delta >= 0 || cause == context.DeadlineExceeded
			if errors.Is(err, context.DeadlineExceeded) != wantTimeout ||
				errors.Is(err, failure) != (cause == failure) {
				t.Fatalf("delta %v, cause %v, outcome %v", delta, cause, err)
			}
		}
	}
}
