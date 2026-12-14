// Package consumer exercises the stable v1.4.0 API from outside the library's
// module path. Keep the same tests runnable against the baseline and checkout.
package consumer

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-ships/statemachine"
	"github.com/open-ships/statemachine/persist"
	"github.com/open-ships/statemachine/queued"
	"github.com/open-ships/statemachine/statechart"
	"github.com/open-ships/statemachine/supervised"
)

type state string
type event string

const (
	draft   state = "draft"
	pending state = "pending"
	sent    state = "sent"
	submit  event = "submit"
	send    event = "send"
)

func TestSelectionAndCommit(t *testing.T) {
	ctx := t.Context()
	calls := 0
	m := statemachine.MustCompile([]statemachine.Transition[state, event, error]{
		{From: draft, Event: submit, To: pending, Do: func(_ context.Context, err error) error {
			calls++
			return err
		}},
	})
	if next, err := m.Next(ctx, draft, submit, nil); err != nil || next != pending || calls != 0 {
		t.Fatalf("Next = %v, %v, effects = %d", next, err, calls)
	}
	offline := errors.New("offline")
	broken := errors.New("observer failed")
	instance := statemachine.NewInstanceWithObservers(m, draft,
		func(context.Context, statemachine.Observation[state, event], error) { panic(broken) })
	if got, err := instance.Fire(ctx, submit, offline); got != draft || err != offline || calls != 1 {
		t.Fatalf("failed effect = %v, %v, effects = %d", got, err, calls)
	}
	got, err := instance.Fire(ctx, submit, nil)
	var observer *statemachine.ObserverError
	if got != pending || instance.State() != pending || calls != 2 ||
		!errors.Is(err, statemachine.ErrObserverFailed) || !errors.Is(err, broken) || !errors.As(err, &observer) {
		t.Fatalf("post-commit failure = %v, %v, effects = %d", got, err, calls)
	}
	store := persist.NewMemoryStore(map[string]state{"order": draft})
	result, err := persist.Step(ctx, store, "order", m, submit, nil)
	if err != nil || !result.Confirmed || !result.Attempted || result.From != draft || result.To != pending || calls != 3 {
		t.Fatalf("Step = %+v, %v, effects = %d", result, err, calls)
	}
	if _, err := persist.Fire(ctx, store, "order", m, submit, nil); !errors.Is(err, statemachine.ErrNotPermitted) || calls != 3 {
		t.Fatalf("duplicate submit = %v, effects = %d", err, calls)
	}
}

func TestQueuedFollowUp(t *testing.T) {
	type command struct {
		enqueue func(context.Context, event, *command) error
	}
	m := statemachine.MustCompile([]statemachine.Transition[state, event, *command]{
		{From: draft, Event: submit, To: pending, Do: func(ctx context.Context, cmd *command) error {
			return cmd.enqueue(ctx, send, cmd)
		}},
		{From: pending, Event: send, To: sent},
	})
	run, err := queued.NewWithOptions(m, draft, queued.Options[state, event, *command]{
		Limits: queued.Limits{MaxRoots: 1, MaxRunEvents: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := run.Fire(t.Context(), submit, &command{run.Enqueue}); err != nil || got != sent || run.State() != sent {
		t.Fatalf("queued Fire = %v, %v", got, err)
	}
}

func TestInheritedTransition(t *testing.T) {
	chart := statechart.MustCompile(statechart.Definition[state, event, int]{
		States:    []statechart.State[state, event, int]{{Name: draft}, {Name: pending}, {Name: sent}},
		Substates: []statechart.Substate[state]{{Parent: draft, Child: pending}},
		Initials:  []statechart.Initial[state]{{Parent: draft, Child: pending}},
		Transitions: []statechart.Transition[state, event, int]{
			{From: draft, Event: send, To: sent},
		},
	})
	instance, err := chart.New(draft)
	if err != nil || instance.State() != pending {
		t.Fatalf("New = %v, %v", instance, err)
	}
	if got, err := instance.Fire(t.Context(), send, 0); err != nil || got != sent {
		t.Fatalf("inherited Fire = %v, %v", got, err)
	}
}

func TestExternalAttemptAndRestart(t *testing.T) {
	type change = supervised.Change[state, event]
	type snapshot = supervised.Snapshot[state, event]
	check := func(context.Context, change, bool) error { return nil }
	m := supervised.MustCompile(supervised.Definition[state, event, bool]{
		ID: "delivery/v1", Initial: pending,
		States: []supervised.State[state, event]{{Name: pending}, {Name: sent, Terminal: true}},
		Events: []event{send},
		Transitions: []supervised.Transition[state, event, bool]{
			{ID: "send", From: pending, Event: send, To: sent, Issue: check, Verify: check},
		},
		Preconditions: []supervised.Precondition[state, event, bool]{
			func(context.Context, supervised.Attempt[state, event], bool) error { return nil },
		},
		Invariants:     []supervised.Check[state, event, bool]{check},
		Postconditions: []supervised.Check[state, event, bool]{check},
		Reconcile: []supervised.Reconciler[state, event, bool]{
			func(_ context.Context, snapshot snapshot, delivered bool) error {
				if (snapshot.State == sent) != delivered {
					return errors.New("delivery state disagrees")
				}
				return nil
			},
		},
	})
	var journal atomic.Pointer[snapshot]
	opts := supervised.Options[state, event]{
		Limits:  supervised.Limits{OperationTimeout: time.Second, VerificationTimeout: time.Minute},
		Journal: func(_ context.Context, snap snapshot) error { journal.Store(&snap); return nil },
	}
	ctx := t.Context()
	s, err := supervised.NewWithOptions(m, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Start(ctx, false); err != nil {
		t.Fatal(err)
	}
	issued, err := s.Issue(ctx, send, false)
	saved := journal.Load()
	if err != nil || saved == nil || issued.Committed || !issued.IssueCompleted || saved.Version != 2 ||
		!saved.InDoubt || saved.Pending == nil || saved.Pending.Attempt != issued.AttemptKey {
		t.Fatalf("Issue = %+v, %v, saved = %+v", issued, err, saved)
	}
	preparation := *saved
	verified, err := s.Verify(ctx, issued.AttemptKey, true)
	saved = journal.Load()
	if err != nil || saved == nil || !verified.Committed || !verified.Verified || saved.State != sent || saved.Revision != 1 || saved.InDoubt {
		t.Fatalf("Verify = %+v, %v, saved = %+v", verified, err, saved)
	}

	// Exercise the alternative path where only preparation survived a crash.
	restored, err := supervised.RestoreWithOptions(m, preparation, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Start(ctx, false); !errors.Is(err, supervised.ErrFaulted) {
		t.Fatalf("Start after an in-doubt restore = %v", err)
	}
	result, err := restored.Adjudicate(ctx, supervised.Decision[state]{Outcome: supervised.AdjudicateAdopt, Evidence: "delivery receipt"}, true)
	saved = journal.Load()
	if err != nil || saved == nil || !result.Committed || result.Verified || result.Change != issued.Change ||
		saved.State != sent || saved.IncarnationID == preparation.IncarnationID || saved.InDoubt {
		t.Fatalf("Adjudicate = %+v, %v, saved = %+v", result, err, saved)
	}
}
