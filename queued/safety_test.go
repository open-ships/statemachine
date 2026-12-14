package queued_test

import (
	"context"
	"errors"
	goruntime "runtime"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/open-ships/statemachine"
	"github.com/open-ships/statemachine/queued"
)

func TestCanceledQueuedRootIsRemovedBeforeItStarts(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var canceledCalls atomic.Int64
	machine := statemachine.MustCompile([]row{
		{From: 0, Event: start, To: 1, Do: func(context.Context, *command) error {
			close(entered)
			<-release
			return nil
		}},
		{From: 1, Event: after, To: 2, Do: func(context.Context, *command) error {
			canceledCalls.Add(1)
			return nil
		}},
	})
	runtime := queued.New(machine, state(0))
	first := fireAsync(runtime, context.Background(), start)
	await(t, entered)
	ctx, cancel := context.WithCancel(context.Background())
	second := fireAsync(runtime, ctx, after)
	deadline := time.Now().Add(time.Second)
	for runtime.Status().OutstandingRoots != 2 {
		if time.Now().After(deadline) {
			t.Fatal("second root was not admitted")
		}
		goruntime.Gosched()
	}
	cancel()
	result := await(t, second)
	if !errors.Is(result.err, context.Canceled) || canceledCalls.Load() != 0 {
		t.Fatalf("canceled root = %+v, calls = %d", result, canceledCalls.Load())
	}
	close(release)
	if result := await(t, first); result.err != nil || result.state != 1 {
		t.Fatalf("first root = %+v", result)
	}
	if runtime.State() != 1 || canceledCalls.Load() != 0 {
		t.Fatalf("state/calls = %v/%d", runtime.State(), canceledCalls.Load())
	}
}

func TestRuntimeBoundEnqueueRejectsWrongRuntime(t *testing.T) {
	var a, b *queued.Runtime[state, event, *command]
	var foreign error
	machine := statemachine.MustCompile([]row{
		{From: 0, Event: start, To: 1, Do: func(ctx context.Context, data *command) error {
			foreign = b.Enqueue(ctx, never, data)
			return a.Enqueue(ctx, first, data)
		}},
		{From: 1, Event: first, To: 2},
	})
	a = queued.New(machine, state(0))
	b = queued.New(machine, state(0))
	if got, err := a.Fire(context.Background(), start, &command{}); err != nil || got != 2 {
		t.Fatalf("Fire = %v, %v", got, err)
	}
	if !errors.Is(foreign, queued.ErrWrongRuntime) {
		t.Fatalf("foreign Enqueue = %v, want ErrWrongRuntime", foreign)
	}
	if b.State() != 0 {
		t.Fatalf("wrong Runtime changed to %v", b.State())
	}
}

func TestRuntimeResourceLimitsBoundRootsAndRunWork(t *testing.T) {
	t.Run("roots", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		machine := statemachine.MustCompile([]row{{
			From: 0, Event: start, To: 0, Do: func(context.Context, *command) error {
				select {
				case <-entered:
				default:
					close(entered)
				}
				<-release
				return nil
			},
		}})
		runtime, err := queued.NewWithLimits(machine, state(0), queued.Limits{MaxRoots: 1, MaxRunEvents: 1})
		if err != nil {
			t.Fatal(err)
		}
		firstRun := fireAsync(runtime, context.Background(), start)
		await(t, entered)
		if _, err := runtime.Fire(context.Background(), start, &command{}); !errors.Is(err, queued.ErrRootLimit) {
			t.Fatalf("second root = %v", err)
		}
		close(release)
		_ = await(t, firstRun)
	})

	t.Run("cumulative run events", func(t *testing.T) {
		var runtime *queued.Runtime[state, event, *command]
		calls := 0
		machine := statemachine.MustCompile([]row{
			{From: 0, Event: start, To: 0, Do: func(ctx context.Context, data *command) error {
				calls++
				return runtime.Enqueue(ctx, start, data)
			}},
			{From: 0, Event: after, To: 1},
		})
		var err error
		runtime, err = queued.NewWithLimits(machine, state(0), queued.Limits{MaxRoots: 2, MaxRunEvents: 3})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := runtime.Fire(context.Background(), start, &command{}); !errors.Is(err, queued.ErrRunLimit) || calls != 3 {
			t.Fatalf("bounded Run = %v, calls %d", err, calls)
		}
		if got, err := runtime.Fire(context.Background(), after, &command{}); err != nil || got != 1 {
			t.Fatalf("later root = %v, %v", got, err)
		}
	})
}

func TestRuntimeOwnsCompiledMachineValue(t *testing.T) {
	original := statemachine.MustCompile([]row{{From: 0, Event: start, To: 1}})
	runtime := queued.New(original, state(0))
	replacement := statemachine.MustCompile([]row{{From: 0, Event: start, To: 9}})
	*original = *replacement
	if got, err := runtime.Fire(context.Background(), start, &command{}); err != nil || got != 1 {
		t.Fatalf("Fire after caller overwrite = %v, %v", got, err)
	}
}

func TestNewWithLimitsRejectsInvalidLimits(t *testing.T) {
	if _, err := queued.NewWithLimits[state, event, *command](nil, 0, queued.Limits{}); !errors.Is(err, queued.ErrInvalidLimits) {
		t.Fatalf("NewWithLimits = %v", err)
	}
}

func TestExternalRootsDrainInAdmissionOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen []int
		release := make(chan struct{})
		machine := statemachine.MustCompile([]statemachine.Transition[int, int, int]{{
			From: 0, Event: 0, To: 0, Do: func(_ context.Context, id int) error {
				seen = append(seen, id)
				if id == 0 {
					<-release
				}
				return nil
			},
		}})
		run, err := queued.NewWithLimits(machine, 0, queued.Limits{MaxRoots: 3, MaxRunEvents: 1})
		if err != nil {
			t.Fatal(err)
		}

		// Establish admission order without assuming goroutine scheduling order.
		done := make(chan error, 3)
		for id := range 3 {
			go func() {
				_, err := run.Fire(context.Background(), 0, id)
				done <- err
			}()
			synctest.Wait()
			if got := run.Status().OutstandingRoots; got != id+1 {
				t.Errorf("after admitting %d roots, outstanding = %d", id+1, got)
			}
		}
		extra := make(chan error, 1)
		go func() {
			_, err := run.Fire(context.Background(), 0, 3)
			extra <- err
		}()
		synctest.Wait()
		select {
		case err := <-extra:
			if !errors.Is(err, queued.ErrRootLimit) {
				t.Errorf("fourth root = %v, want ErrRootLimit", err)
			}
		default:
			t.Error("fourth root did not fail immediately")
		}

		close(release)
		for range 3 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
		synctest.Wait()
		if !slices.Equal(seen, []int{0, 1, 2}) {
			t.Errorf("root order = %v, want [0 1 2]", seen)
		}
	})
}

func TestCanceledRootStopsDetachedFollowUp(t *testing.T) {
	var run *queued.Runtime[state, event, *command]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	machine := statemachine.MustCompile([]row{
		{From: 0, Event: start, To: 1, Do: func(ctx context.Context, data *command) error {
			defer cancel()
			return run.Enqueue(context.WithoutCancel(ctx), first, data)
		}},
		{From: 1, Event: first, To: 2},
	})
	run = queued.New(machine, 0)
	if got, err := run.Fire(ctx, start, nil); got != 1 || !errors.Is(err, context.Canceled) {
		t.Fatalf("Fire = (%v, %v), want (1, context.Canceled)", got, err)
	}
}

func TestAbortedRunRetiresContext(t *testing.T) {
	var retained context.Context
	failure := errors.New("effect failed")
	machine := statemachine.MustCompile([]row{{
		From: 0, Event: start, To: 1, Do: func(ctx context.Context, _ *command) error {
			retained = ctx
			return failure
		},
	}})
	run := queued.New(machine, 0)
	if _, err := run.Fire(context.Background(), start, nil); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if err := run.Enqueue(retained, first, nil); !errors.Is(err, queued.ErrNotRunning) {
		t.Fatalf("Enqueue after abort = %v, want ErrNotRunning", err)
	}
}
