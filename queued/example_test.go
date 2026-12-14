package queued_test

import (
	"context"
	"fmt"

	"github.com/open-ships/statemachine"
	"github.com/open-ships/statemachine/queued"
)

func Example() {
	type State string
	type Event string
	type Command struct {
		Enqueue func(context.Context, Event, *Command) error
		Trace   []string
	}

	const (
		Pending    State = "pending"
		Authorized State = "authorized"
		Settled    State = "settled"

		Authorize Event = "authorize"
		Capture   Event = "capture"
	)

	machine := statemachine.MustCompile([]statemachine.Transition[State, Event, *Command]{
		{
			From: Pending, Event: Authorize, To: Authorized,
			Do: func(ctx context.Context, command *Command) error {
				command.Trace = append(command.Trace, "authorized")
				return command.Enqueue(ctx, Capture, command)
			},
		},
		{
			From: Authorized, Event: Capture, To: Settled,
			Do: func(_ context.Context, command *Command) error {
				command.Trace = append(command.Trace, "captured")
				return nil
			},
		},
	})

	// Bind Enqueue to the owner of this order. Both orders share one Machine.
	authorize := func(run *queued.Runtime[State, Event, *Command]) {
		cmd := &Command{Enqueue: run.Enqueue}
		state, err := run.Fire(context.Background(), Authorize, cmd)
		fmt.Println(state, cmd.Trace, err)
	}
	first, second := queued.New(machine, Pending), queued.New(machine, Pending)
	authorize(first)
	fmt.Println("second order", second.State())
	authorize(second)

	// Output:
	// settled [authorized captured] <nil>
	// second order pending
	// settled [authorized captured] <nil>
}
