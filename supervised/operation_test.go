package supervised

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// Advance the Clock without notifying any timer. Every Operation must enforce
// its own budget, including the last callback and the final decision.
func TestOperationDeadlineWithoutTimerDispatch(t *testing.T) {
	for _, path := range []string{"start", "refuse", "logical", "prepare", "issue", "verify", "recover", "adopt", "override"} {
		for _, edge := range []struct {
			name  string
			delta time.Duration
		}{{"before", -time.Nanosecond}, {"equal", 0}, {"after", time.Nanosecond}} {
			t.Run(path+"/"+edge.name, func(t *testing.T) {
				clock := newFakeClock()
				advance := func() { clock.advance(limits().OperationTimeout + edge.delta) }
				def := validDefinition()
				def.Reconcile[0] = func(_ context.Context, _ Snapshot[testState, testEvent], data *testData) error {
					if data.allow {
						advance()
					}
					return nil
				}
				calls := 0
				row := &def.Transitions[0]
				row.Issue = func(context.Context, Change[testState, testEvent], *testData) error {
					calls++
					if path == "issue" {
						advance()
					}
					return nil
				}
				if path == "refuse" {
					row.Guard = func(context.Context, Change[testState, testEvent], *testData) error {
						advance()
						return errPrecondition
					}
				}
				if path == "logical" {
					row.Issue, row.Verify = nil, nil
				}
				def.Postconditions[0] = func(context.Context, Change[testState, testEvent], *testData) error {
					advance()
					return nil
				}
				s, err := NewWithOptions(MustCompile(def), Options[testState, testEvent]{
					Limits: limits(), Clock: clock,
					Journal: func(_ context.Context, snapshot Snapshot[testState, testEvent]) error {
						if path == "prepare" && snapshot.InDoubt && !snapshot.Faulted {
							advance()
						}
						return nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				ctx := t.Context()
				if path != "start" {
					if _, err := s.Start(ctx, &testData{}); err != nil {
						t.Fatal(err)
					}
				}
				var issued, result Result[testState, testEvent]
				if path == "verify" || path == "adopt" {
					issued, err = s.Issue(ctx, testStart, &testData{})
					if err != nil {
						t.Fatal(err)
					}
				}
				recovering := path == "recover" || path == "override" || path == "adopt"
				if recovering {
					s.Trip(errTrip)
				}
				data := &testData{allow: true}
				switch path {
				case "start":
					result, err = s.Start(ctx, data)
				case "verify":
					result, err = s.Verify(ctx, issued.AttemptKey, data)
				case "recover":
					result, err = s.Recover(ctx, data)
				case "adopt":
					result, err = s.Adjudicate(ctx, Decision[testState]{Outcome: AdjudicateAdopt}, data)
				case "override":
					result, err = s.Adjudicate(ctx, Decision[testState]{Outcome: AdjudicateOverride, State: testRunning}, data)
				default:
					result, err = s.Issue(ctx, testStart, data)
				}
				clock.fireDue()
				status := s.Status()
				if status.OperationRunning || status.CallbackRunning {
					t.Fatalf("ownership leaked after completion: %+v", status)
				}
				if edge.delta < 0 {
					wantMode := ModeReady
					if path == "prepare" || path == "issue" {
						wantMode = ModeAwaitingVerification
					}
					wantCommit := path == "logical" || path == "verify" || path == "adopt" || path == "override"
					var wantErr error
					if path == "refuse" {
						wantErr = ErrNotPermitted
					}
					if !errors.Is(err, wantErr) || status.Mode != wantMode || result.Committed != wantCommit ||
						(wantMode == ModeAwaitingVerification && calls != 1) {
						t.Fatalf("in-budget result = %+v, mode = %v, calls = %d", result, status.Mode, calls)
					}
					return
				}
				if !errors.Is(err, ErrOperationTimeout) || !errors.Is(err, context.DeadlineExceeded) ||
					errors.Is(err, ErrViolation) || !result.Faulted || result.Committed ||
					status.Mode != ModeFaulted || status.Snapshot.Revision != 0 || status.Snapshot.State != testIdle {
					t.Fatalf("expired result = %+v, status = %+v", result, status)
				}
				if path == "prepare" && (calls != 0 || status.Snapshot.InDoubt || result.Uncertain) {
					t.Fatalf("expired preparation dispatched an action: calls = %d, status = %+v", calls, status)
				}
				if (path == "issue" || path == "verify" || path == "adopt") &&
					(calls != 1 || !status.Snapshot.InDoubt || status.Snapshot.Pending == nil) {
					t.Fatalf("lost dispatch evidence: %+v", status)
				}
				if recovering && (!errors.Is(err, errTrip) || !errors.Is(status.Fault, errTrip) || errors.Is(status.Fault, ErrOperationTimeout)) {
					t.Fatalf("recovery replaced the original fault: %v, %v", err, status.Fault)
				}
			})
		}
	}
}

func TestDeadlineRecheckedAtDecision(t *testing.T) {
	clock := newFakeClock()
	s, err := newUnjournaledWithClock(MustCompile(validDefinition()), limits(), clock)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	change := s.currentChangeLocked()
	change.To = testRunning
	base := s.baseResultLocked()
	s.beginOperationLocked(t.Context(), change, PhasePostcondition, &base)
	s.mu.Unlock()
	// Model a preemption after the final successful check.
	clock.advance(limits().OperationTimeout)
	result := s.finalize(RecordIssue, s.finishOperation(base, change, PhaseCommit, nil))
	if !errors.Is(result.Err, ErrOperationTimeout) || result.Committed || s.Snapshot().Revision != 0 {
		t.Fatalf("expired at decision: %+v", result)
	}
}

func TestDeadlinePreservesMandatoryFailureAndSkipsFurtherChecks(t *testing.T) {
	clock := newFakeClock()
	def := validDefinition()
	def.Invariants[0] = func(context.Context, Change[testState, testEvent], *testData) error {
		clock.advance(limits().OperationTimeout)
		return errPrecondition
	}
	def.Invariants = append(def.Invariants, func(context.Context, Change[testState, testEvent], *testData) error {
		t.Error("ran another invariant after a failed check at the deadline")
		return nil
	})
	s, err := newUnjournaledWithClock(MustCompile(def), limits(), clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Start(t.Context(), &testData{}); err != nil {
		t.Fatal(err)
	}
	result, err := s.Issue(t.Context(), testStart, &testData{})
	if !errors.Is(err, ErrViolation) || !errors.Is(err, errPrecondition) || !errors.Is(err, ErrOperationTimeout) ||
		result.IssueCompleted || result.Committed || result.Phase != PhaseInvariant {
		t.Fatalf("mandatory failure at deadline = %+v", result)
	}
}

type hostileCancellation struct{}

func (hostileCancellation) Error() string { return "cancelled upstream" }
func (hostileCancellation) Is(error) bool { panic("unexpected Is") }
func (hostileCancellation) Unwrap() error { panic("unexpected Unwrap") }

func TestOnlyThisOperationsTimerReportsOperationTimeout(t *testing.T) {
	for _, cause := range []error{nil, hostileCancellation{}, ErrOperationTimeout, fmt.Errorf("upstream: %w", ErrOperationTimeout)} {
		s, err := newUnjournaled(MustCompile(validDefinition()), limits())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Start(t.Context(), &testData{}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		r, err := s.Issue(ctx, testStart, &testData{})
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrOperationTimeout) ||
			errors.Is(err, context.DeadlineExceeded) || !r.Faulted || s.Status().OperationRunning {
			t.Fatalf("caller cancellation (%T) = %+v", cause, r)
		}
		if _, err := s.Recover(t.Context(), &testData{}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestScheduledCallbackDeniedAtDeadlineHasOneCause(t *testing.T) {
	for _, abandoned := range []bool{false, true} {
		clock := newFakeClock()
		s, err := newUnjournaledWithClock(MustCompile(validDefinition()), limits(), clock)
		if err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		base := s.baseResultLocked()
		op := s.beginOperationLocked(t.Context(), s.currentChangeLocked(), PhaseStart, &base)
		op.callbacks++
		op.abandoned = abandoned
		s.mu.Unlock()
		clock.advance(limits().OperationTimeout)
		done := make(chan callbackOutcome, 1)
		s.runCallback(op, func(context.Context) error {
			t.Error("expired callback ran")
			return nil
		}, done)
		if !abandoned {
			outcome := (<-done).checked(PhaseStart, op.timeout)
			if outcome.err != op.timeout || outcome.completed {
				t.Fatalf("expected only the admission error, got %+v", outcome)
			}
		}
		result := s.latchResult(base, op.change, PhaseStart, op.timeout, true)
		s.finalize(RecordStart, result)
		if records := s.Records(); s.Status().OperationRunning || len(records) != 1 || records[0].Kind != RecordStart {
			t.Fatalf("denied callback leaked ownership or produced a secondary cause: %+v", records)
		}
	}
}

func TestLateCallbackPreservesOperationEvidence(t *testing.T) {
	for _, path := range []string{"logical postcondition", "verification", "verified invariant"} {
		t.Run(path, func(t *testing.T) {
			def := validDefinition()
			clock := newFakeClock()
			release := make(chan struct{})
			stall := func(context.Context, Change[testState, testEvent], *testData) error {
				clock.advance(limits().OperationTimeout)
				clock.fireDue()
				<-release
				return errors.New("late evidence")
			}
			switch path {
			case "logical postcondition":
				def.Transitions[0].Issue = nil
				def.Transitions[0].Verify = nil
				def.Postconditions[0] = stall
			case "verification":
				def.Transitions[0].Verify = stall
			case "verified invariant":
				calls := 0
				def.Invariants[0] = func(ctx context.Context, c Change[testState, testEvent], data *testData) error {
					calls++
					if calls == 1 {
						return nil
					}
					return stall(ctx, c, data)
				}
			}
			s, err := newUnjournaledWithClock(MustCompile(def), limits(), clock)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Start(t.Context(), &testData{}); err != nil {
				t.Fatal(err)
			}
			issued, err := s.Issue(t.Context(), testStart, &testData{})
			primary := issued
			if path != "logical postcondition" {
				if err != nil {
					t.Fatal(err)
				}
				primary, err = s.Verify(t.Context(), issued.AttemptKey, &testData{verified: true})
			}
			close(release)
			if !errors.Is(err, ErrOperationTimeout) {
				t.Fatal(err)
			}
			stableWaitIdle(t, s)
			records := s.Records()
			late := records[len(records)-1]
			if late.Kind != RecordSecondaryCause || late.Change != primary.Change || late.Issued != primary.IssueCompleted || late.Uncertain != primary.Uncertain || late.Verified != primary.Verified {
				t.Fatalf("primary = %+v, late record = %+v", primary, late)
			}
		})
	}
}
