package supervised

import (
	"context"
	"errors"
	"runtime/debug"
	"time"
)

// deliveryGate admits at most one adapter callback, without a waiting queue.
// The callback owns its lease until it stops, including after a caller timeout.
// Access to busy is protected by the owning Supervisor's mu.
type deliveryGate struct{ busy bool }

func (s *Supervisor[S, E, T]) reportingReturned() {
	s.mu.Lock()
	s.reporting--
	s.mu.Unlock()
}

// finalize owns every callback started by an admitted public operation. Private
// test entry points call it too, so tests cross the same protocol as callers.
func (s *Supervisor[S, E, T]) finalize(kind RecordKind, result Result[S, E]) Result[S, E] {
	if result.reporting {
		defer s.reportingReturned()
	} else if result.owner != nil {
		defer s.operationReturned(result.owner)
	}
	s.completeResult(&result)
	s.closeJournalAfter(result)
	s.recordResult(kind, result)
	result.owner = nil
	result.reporting = false
	return result
}

// deliverAdapter never queues behind another delivery. A busy sink is an
// explicit delivery failure; the decision and its in-memory Record stand.
// Adapter ownership and health last until the goroutine actually finishes.
func (s *Supervisor[S, E, T]) deliverAdapter(
	gate *deliveryGate,
	op *activeOperation[S, E],
	preparing bool,
	callback func(context.Context) error,
) error {
	var ctx context.Context
	var deadline time.Time
	if preparing {
		ctx = op.ctx
	} else {
		// Publication runs on a separate wall/monotonic clock budget.
		// A completed Operation's context is already cancelled.
		var cancel context.CancelFunc
		deadline = time.Now().Add(s.recorderTimeout)
		ctx, cancel = context.WithDeadline(context.Background(), deadline)
		defer cancel()
	}
	if err := op.contextError(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	if gate.busy {
		s.mu.Unlock()
		return ErrDeliveryBusy
	}
	gate.busy = true
	if op != nil {
		op.callbacks++
	}
	s.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		var failure error
		returned := false
		defer func() {
			if !returned {
				if value := recover(); value != nil {
					failure = &PanicError{Value: value, Stack: string(debug.Stack())}
				} else {
					failure = ErrExecutionStopped
				}
			}
			if !preparing {
				failure = deliveryOutcome(failure, time.Now(), deadline)
			}
			s.mu.Lock()
			s.callbackReturnedLocked(op)
			// Release under mu so admission cannot observe healthy state while
			// the previous callback still owns its gate.
			gate.busy = false
			done <- failure
			s.mu.Unlock()
		}()
		failure = op.contextError(ctx)
		if !preparing {
			failure = deliveryOutcome(failure, time.Now(), deadline)
		}
		if failure == nil {
			failure = captureErrorText(callback(ctx))
		}
		returned = true
	}()
	select {
	case failure := <-done:
		return failure
	case <-ctx.Done():
		select {
		case failure := <-done:
			return failure
		default:
			return op.contextError(ctx)
		}
	}
}

// A late notification must not turn an over-budget delivery into a success.
// Preserve any application failure that finished at the same boundary.
func deliveryOutcome(failure error, completedAt, deadline time.Time) error {
	if completedAt.Before(deadline) || failure == context.DeadlineExceeded {
		return failure
	}
	if failure == nil {
		return context.DeadlineExceeded
	}
	return errors.Join(failure, context.DeadlineExceeded)
}

func deliveryErrorText(err error) string {
	if message := safeErrorText(err); message != "" {
		return message
	}
	return "supervised: adapter returned an empty error message"
}
