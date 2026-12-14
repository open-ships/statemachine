# statemachine

Finite state machines in Go. The root library and its unit tests use only the standard library.
A [downstream consumer](integration/compat) checks the stable API. The
[SQLite integration suite](integration/sqlite) exercises real transactions.
Both live in separate modules.

Version **1.4.0 is the first stable release**. Earlier tags are prerelease history;
see [the migration guide](MIGRATION.md) before upgrading. The module path stays the same.

```sh
go get github.com/open-ships/statemachine
```

📖 **[Reference documentation on pkg.go.dev](https://pkg.go.dev/github.com/open-ships/statemachine)**

## The idea

A finite state machine is a partial function from `(state, event)` to `state`. This package keeps
that function as its core and builds optional state owners around it.

A `Machine` is an immutable compiled definition. Pass the current state to
`Machine.Next` to ask which destination a command would select. It evaluates
Guards and never calls the row's `Do` effect.

One definition can serve a million aggregates and any number of goroutines. When the package should
own execution state instead, construct one `Instance` per aggregate. The [`queued`](queued) package
adds serialized run-to-completion execution, [`persist`](persist) runs the flat definition inside an
adapter-owned unit of work, and [`statechart`](statechart) supplies hierarchy and lifecycle actions.
A transactional `persist.Store` can pass its transaction through to effects. The
[`supervised`](supervised) package adds a strict Issue–Verify protocol, mandatory checks, finite
execution limits, startup reconciliation, and latched faults for safety-adjacent orchestration.
These modules remain separate because they have different concurrency, commit, and failure semantics.

## Hello world

Save either complete program below as `main.go` in a module with the library
installed and run `go run main.go`. The tests run both programs and check their output.

```go
package main

import (
	"context"
	"fmt"

	"github.com/open-ships/statemachine"
)

type State string
type Event string

const (
	Off  State = "off"
	On   State = "on"
	Flip Event = "flip"
)

func main() {
	light := statemachine.MustCompile([]statemachine.Transition[State, Event, struct{}]{
		{From: Off, Event: Flip, To: On},
		{From: On, Event: Flip, To: Off},
	})
	next, err := light.Next(context.Background(), Off, Flip, struct{}{})
	if err != nil {
		panic(err)
	}
	fmt.Println(next)
}

// Output:
// on
```

Named types and constants make misspellings of states and events compile errors.

## A real machine

This order table uses strings for brevity. A Guard returns `nil` to accept a row
or an error to try the next row. If every candidate declines, the refusal wraps
`ErrNotPermitted` and the reasons. Check the specific reason first when the
application handles it differently from a general refusal.

In this program the empty order stays in draft. For the second order, `Fire`
runs the payment effect before publishing the paid state. Set `InStock` to
`false` to see the fallback shipping destination.

```go
package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/open-ships/statemachine"
)

type Order struct {
	Lines   int
	InStock bool
	Receipt string
}

var errNoLines = errors.New("order has no lines")

func hasLines(_ context.Context, o *Order) error {
	if o.Lines == 0 {
		return errNoLines
	}
	return nil
}

func inStock(_ context.Context, o *Order) error {
	if !o.InStock {
		return errors.New("out of stock")
	}
	return nil
}

func main() {
	type row = statemachine.Transition[string, string, *Order]
	orders := statemachine.MustCompile([]row{
		{From: "draft", Event: "submit", To: "pending", Guard: hasLines},
		{From: "pending", Event: "pay", To: "paid", Do: func(_ context.Context, o *Order) error {
			o.Receipt = "R1"
			return nil
		}},
		{From: "paid", Event: "ship", To: "shipped", Guard: inStock},
		{From: "paid", Event: "ship", To: "backordered"},
		{From: "paid", Event: "cancel", To: "refunded"},
	})

	ctx := context.Background()
	next, err := orders.Next(ctx, "draft", "submit", &Order{})
	fmt.Println(next, errors.Is(err, errNoLines), errors.Is(err, statemachine.ErrNotPermitted))

	o := &Order{Lines: 1, InStock: true}
	run := statemachine.NewInstance(orders, "draft")
	if _, err := run.Fire(ctx, "submit", o); err != nil {
		panic(err)
	}
	if _, err := run.Fire(ctx, "pay", o); err != nil {
		panic(err)
	}
	fmt.Println(run.State(), o.Receipt)
	for event, to := range run.Permitted(ctx, o) {
		fmt.Println(event, "->", to)
	}
}

// Output:
// draft true true
// paid R1
// ship -> shipped
// cancel -> refunded
```

The receipt assignment stands in for a local effect. If an effect fails,
`Instance.Fire` returns its error and keeps the previous state. For durable
changes, use a [transactional Store](persist/example_test.go).

`Permitted` evaluates Guards using the current state and supplied data.
Both can change before a user acts. Check the result of `Fire` even when
the event was permitted earlier. See the [typed order examples](example_test.go)
for more ways to use the same table.

## Interface

| | |
|---|---|
| `Transition[S, E comparable, T any]` | one row: `From`, `Event`, `To`, `Guard`, `Do` |
| `Machine[S, E comparable, T any]` | a compiled table; immutable, safe for concurrent use |
| `Compile(transitions)` | build a machine, reporting an unreachable row |
| `MustCompile(transitions)` | the same, panicking — for tables that are program text |
| `Machine.Next(ctx, from, event, data)` | select and report a destination without running `Do` |
| `Machine.Permitted(ctx, from, data)` | iterate the events accepted now, each with its destination |
| `ErrNotPermitted` | the sentinel every refusal wraps |

The optional state-owning interface adds:

| | |
|---|---|
| `NewInstance(machine, initial)` | create one fail-fast, in-memory execution |
| `NewInstanceWithObservers(machine, initial, observers...)` | create an execution that reports committed node exits and entries |
| `Instance.State()` | read its last committed state |
| `Instance.Fire(ctx, event, data)` | apply one event without passing the state |
| `Instance.Permitted(ctx, data)` | eagerly snapshot its current affordances |
| `ErrInFlight` | another fire is already executing on that instance |

An `Observation` names one exited or entered state. Its `Seq` is consecutive
within one observed execution, `Step` groups the non-empty position change made
by one event, `Remaining == 0` closes that Step, and `At` timestamps its committed
publication. Context and `T` are passed
to the typed `Observer` separately. Observers run synchronously without an
execution lock, but in isolation: an observer panic or `runtime.Goexit` cannot
reverse the committed transition and is returned as a post-commit error. Flat self-transitions change no position and are
observation-silent. A shared observer can be called concurrently by different
executions and must synchronize its own census or sink.

`T` is the value handed to every `Guard` and `Do` — your aggregate, plus whatever this command needs.
It is passed to `Next` or the state-owning execution rather than stored, so one immutable `Machine`
serves every request while still seeing request-scoped values. A machine with nothing to carry uses
`struct{}`.

Visualization and reachability checking remain ordinary loops over the flat table. Per-state entry
and exit actions do not belong to a flat `Machine`; use the `statechart` package when those semantics
are required. Runnable flat-machine examples are in [`example_test.go`](example_test.go).

## Choosing an execution model

| Need | Module | State and concurrency semantics |
|---|---|---|
| Pure planning or explicit assignment with no effects | `Machine.Next` | caller-owned value; never runs `Do` |
| One in-memory aggregate | `Instance` | owned state; overlapping fire fails fast |
| Follow-up events and FIFO serialization | `queued.Runtime` | owned state; each root run drains to completion |
| Database state and outbox work | `persist.Fire` | transactional when the Store supplies a transaction; never auto-retried |
| Hierarchy, initial substates, entry/exit, reentry | `statechart` | immutable chart plus one stateful instance per aggregate |
| Explicit issue/verification and latched faults | `supervised.Supervisor` | requires reconciliation; normal external commits follow Verify, logical commits occur in Issue |

## Handling failures

Decide whether to retry from the state owner's outcome. An error alone can leave
several possibilities open.

| Outcome | What is known | What to do |
|---|---|---|
| `Machine.Next` declines | No row applied. No `Do` ran. | Inspect the Guard reasons and correct the request. |
| An Instance effect or Statechart action fails | The source remains committed. Earlier work can survive the failure. | Reconcile partial effects before retrying. |
| An Observer fails during publication | Its Step already committed. A queued Run may have more outcomes. | Repair the observer separately. Avoid replaying the effect to redeliver an observation. |
| A queued follow-up fails | Earlier Steps stand. The remaining follow-ups are discarded. | Use the returned state and check the error for both execution and observation failures. |
| `persist.Step` returns `Confirmed == false` | The durable outcome can be unknown. | Reload the aggregate and check the command ID before retrying. |
| A Supervisor faults | External work may have started. | Inspect the Fault and reconcile before recovery. |
| Journal or Recorder delivery fails | A completed decision stands. The durable copy may lag. | Inspect `Status` and `Records`, then reconcile the durable copy. |

Use `ContainedObserver` with a reporter when command handling and observation
failures need separate handling. For a shared Machine with queued follow-ups,
[bind Enqueue to each command's Runtime](queued/example_test.go).

## Execution details

The supervised module is not a safety-rated controller. It cannot terminate a callback that ignores
cancellation or replace independent emergency stop, safe torque off, guarding, collision protection,
or human-presence separation. Its detailed operating assumptions and prohibited uses are in
[`SAFETY.md`](SAFETY.md). Its strict Machine exposes states, events, transition metadata, explicit
refusals, and deterministic Graphviz DOT output without exposing callback values.

Supervisor operations return `(Result, error)` and use `(ExecutionID, IncarnationID, Sequence)`
Attempt identities. Every restore creates a fresh random IncarnationID, even from the same saved
Snapshot, so an unsaved counter cannot reuse a previous command identity. `NewWithOptions` adds a
Clock, a durable pre-Issue Journal, and a lifecycle Recorder. The newest causal records, including
asynchronous expiry and secondary causes, remain available through `Records` after recovery.
Within one Supervisor, Journal and Recorder delivery each admit one callback at a time and retain ownership after a
caller timeout until the callback actually ends. Busy delivery is visible in `Status`; it is not
queued or automatically retried.

An Operation checks its deadline before dispatch and at the decision. If preparation
fails before dispatch, the live Supervisor refuses adoption. A restored in-doubt
preparation requires reconciliation because dispatch may have occurred after that
save. `Adjudicate` can retain state, adopt a supported in-doubt destination, or
override to a declared state. Adoption makes no claim that Verify succeeded.

Queued callbacks use `runtime.Enqueue` with their supplied context. A different
Runtime returns `ErrWrongRuntime`. Never call `Runtime.Fire` synchronously from a
callback. Replacing the callback context defeats deadlock detection.
`queued.NewWithOptions` combines root and Run limits with observers. `LastPanic`
retains a bounded stack when Fire propagates a callback panic.

Statechart inspection is split between immutable definition facts and one
execution's current position. `Chart.States` enumerates compiled states,
`Chart.Arrows(source)` exposes every statically possible inherited transition
without running Guards, and `Chart.Position(active)` projects an exact loaded
state. `Instance.Position` takes the same atomic committed-state snapshot as
`State`. A Position classifies every declared state as inactive, enclosing, or
the exact active state. The original `Definition` remains the source for
declared parent and initial edges; the Chart API does not duplicate those
relationships.

## Hazards

**`Machine.Next` never runs `Do`.** Effectful execution is available only through a state owner, so
discarding a pure query cannot run that effect. Guards must remain pure; the library cannot prevent
application code from performing I/O inside a Guard. A state-owning `Instance.Fire` may
discard its returned state because the Instance has already committed it, but its error still must
be handled.

An `Instance` or queued runtime is the sole owner of its state. Do not also keep an authoritative
copy in the value passed as `T`. Effects can still be partial: the state owner guarantees its state
transition, not rollback of arbitrary I/O. Its synchronization protects the owned state, not other
mutable fields inside `T`.

For persistence, a getter and setter are not a transaction. A `persist.Store` must use a conditional
write and must invoke the transition callback exactly once after a successful load. A transactional
database Store should put aggregate changes and an outbox record in the same unit of work. Only work
performed through that transaction is atomic. A conflict discovered after an effect is not retried;
an application retry must reload and use a stable idempotency key. `persist.Fire` and `persist.Step`
detect repeated or incomplete callbacks when Update returns, and reject successful Store results
that omit a callback, hide a callback failure, or report a different destination.
Retained callbacks cannot start a new step after Update closes.
An already admitted step may outlive a broken adapter. Use the reusable
[`persist/persisttest`](persist/persisttest) conformance suite and the
[SQLite integration example](integration/sqlite) to verify an adapter against a real transaction.
`persist.Step` reports the loaded `From` and the transition's returned `To` when
`Attempted` is true. On refusal or effect failure, `To` equals `From`. After a
successful transition, a subsequent Store failure can leave `To` at the proposed
destination. Only `Confirmed` says the Store returned success and passed the
detectable contract checks. Bind command IDs to their order and intent. A
collision with a different order must abort the transaction. Check that the
outbox insert wrote exactly one row.

The rest — guard purity, how `ErrNotPermitted` propagates through nested machines, why `S` and `E`
must be strictly comparable and equal to themselves (NaN-bearing keys are rejected), and why generated tables want `Compile` rather than `MustCompile` — are
documented in full on
[pkg.go.dev](https://pkg.go.dev/github.com/open-ships/statemachine#hdr-Hazards).

## Performance

Apple M1 Pro, Go 1.26, measured with `testing.B.Loop`. The successful flat `Machine` paths in
these benchmarks allocate zero bytes: `Next` performs selection, and `Permitted`'s lazy iterator
stays on the stack. Refusal costs include constructing its error. Application callbacks and different
escaping uses can allocate. The state-owning modules intentionally add
synchronization and, where required, eager snapshots or queued work.

```
BenchmarkNextAccepted-10      44001490    27.18 ns/op     0 B/op    0 allocs/op
BenchmarkNextDefaultArm-10    61790773    19.42 ns/op     0 B/op    0 allocs/op
BenchmarkNextRefused-10       25778685    46.09 ns/op    80 B/op    2 allocs/op
BenchmarkRefusalErrorsIs-10  132888273     9.03 ns/op     0 B/op    0 allocs/op
BenchmarkPermitted-10         30415488    39.53 ns/op     0 B/op    0 allocs/op
```

The returned `iter.Seq2` closes over the machine, state, and data. In the earlier Go 1.25
measurements of this workload, the closure and yield function escaped to the heap — 88 B and
3 allocations per call. Go 1.26 keeps these non-escaping uses on the stack. Retaining an iterator
beyond the calling function can have different allocation costs.

Run `scripts/check.sh` for the shared local/CI assurance checks and `scripts/benchmark.sh`
for repeated benchmark samples. Fire benchmarks measure one call per operation; cascade,
contention, and observer-count benchmarks name their workload explicitly. Compare samples on
the same machine and toolchain. See [CONTRIBUTING.md](CONTRIBUTING.md) for fuzzing and release checks.

## Prior art

Semi-inspired by [looplab/fsm](https://github.com/looplab/fsm), and distilled from it. The flat
Machine's main departures: states and events are typed rather than strings; callbacks are fields on
a row rather than a `map[string]Callback` keyed by magic strings like `"before_open"`; guards and
effects return `error` rather than calling `Event.Cancel`; payloads are a type parameter rather than
`...interface{}`; and the immutable definition does not hold current state. `Instance`, `queued`,
`persist`, and `statechart` add stateful execution without changing that definition.

Requires Go 1.26. Allocation behavior depends on compiler escape analysis and iterator usage.

## License

MIT
