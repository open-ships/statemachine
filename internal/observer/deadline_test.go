package observer

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestTimeoutUsesOneAbsoluteDeliveryDeadline(t *testing.T) {
	for _, edge := range []struct {
		name  string
		delta time.Duration
	}{{"before", -time.Nanosecond}, {"equal", 0}, {"after", time.Nanosecond}} {
		t.Run(edge.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				const budget = time.Second
				deadlines := make(chan time.Time, 1)
				finished := make(chan struct{})
				callback := Timeout(func(ctx context.Context, _, _ int) {
					defer close(finished)
					deadline, _ := ctx.Deadline()
					deadlines <- deadline
					time.Sleep(budget + edge.delta)
				}, budget, func(int) uint64 { return 1 })
				failure := Call(func() { callback(t.Context(), 0, 0) })
				<-finished
				if got := <-deadlines; !got.Equal(start.Add(budget)) {
					t.Fatalf("callback deadline = %v, start = %v", got, start)
				}
				err := failureError(0, 1, failure)
				if edge.delta < 0 && err != nil || edge.delta >= 0 && !errors.Is(err, ErrTimeout) {
					t.Fatalf("completion at budget %v = %v", edge.delta, err)
				}
			})
		})
	}
}

func TestEarlierParentDeadlineDoesNotShortenDeliveryWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		var seen error
		callback := Timeout(func(ctx context.Context, _, _ int) {
			time.Sleep(2 * time.Millisecond)
			seen = ctx.Err()
		}, time.Second, func(int) uint64 { return 1 })
		callback(ctx, 0, 0)
		if !errors.Is(seen, context.DeadlineExceeded) {
			t.Fatalf("parent deadline not observed: %v", seen)
		}
	})
}
