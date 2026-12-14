package statechart_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/open-ships/statemachine/statechart"
)

// Each ancestor contributes a different inherited event. Rescanning the full
// lineage for every event makes enumeration quadratic in this workload.
func BenchmarkInheritedEvents(b *testing.B) {
	for _, depth := range []int{4, 64, 1024} {
		def := statechart.Definition[int, int, struct{}]{}
		for index := range depth {
			def.States = append(def.States, statechart.State[int, int, struct{}]{Name: index})
			def.Transitions = append(def.Transitions, statechart.Transition[int, int, struct{}]{
				From: index, Event: index, To: index, Kind: statechart.Internal,
			})
			if index > 0 {
				def.Substates = append(def.Substates, statechart.Substate[int]{Child: index, Parent: index - 1})
			}
		}
		chart := statechart.MustCompile(def)
		instance, err := chart.New(depth - 1)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("Permitted/depth=%d", depth), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for range instance.Permitted(b.Context(), struct{}{}) {
				}
			}
		})
		b.Run(fmt.Sprintf("Arrows/depth=%d", depth), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for range chart.Arrows(depth - 1) {
				}
			}
		})
	}
}

func TestEnumerationKeepsEventOrderAndBranchLocalFallbacks(t *testing.T) {
	var trace []string
	decline := func(_ context.Context, info statechart.Info[testState, testEvent], _ *testData) error {
		trace = append(trace, string(info.Handler)+"/"+string(info.Event))
		return errModelDecline
	}
	chart := statechart.MustCompile(definition{
		States: baseStates(), Substates: hierarchy(),
		Transitions: []transition{
			{From: a1, Event: goB, To: other, Guard: decline},
			{From: a1, Event: touch, To: other, Guard: decline},
			{From: a, Event: goB, To: other, Guard: decline},
			{From: b, Event: goB, To: b1},
			{From: root, Event: goB, To: other},
			{From: root, Event: touch, To: b},
			{From: other, Event: goB, To: a1, Guard: decline},
		},
	})
	instance, err := chart.New(a1)
	if err != nil {
		t.Fatal(err)
	}
	seq := instance.Permitted(t.Context(), &testData{})
	want := []string{string(a1) + "/" + string(goB), string(a) + "/" + string(goB), string(a1) + "/" + string(touch)}
	if !slices.Equal(trace, want) {
		t.Fatalf("Guard trace = %v, want %v", trace, want)
	}
	var destinations []testState
	for _, dest := range seq {
		destinations = append(destinations, dest)
	}
	if !slices.Equal(destinations, []testState{other, b}) {
		t.Fatalf("sibling handler entered fallback: %v", destinations)
	}
	trace = nil
	arrows := chart.Arrows(a1)
	for first := range arrows {
		if first.Handler != a1 || first.Event != goB {
			t.Fatalf("first Arrow = %+v", first)
		}
		break
	}
	if all := slices.Collect(arrows); len(all) != 5 || all[2].Handler != root || all[3].Event != touch {
		t.Fatalf("candidate order after early stop = %+v", all)
	}
	if separate := slices.Collect(chart.Arrows(other)); len(separate) != 1 || separate[0].Handler != other || len(trace) != 0 {
		t.Fatalf("separate root = %+v, Guard calls = %v", separate, trace)
	}
}

// Use the independent, ancestor-walking model to check the compiled links.
func assertModelEvents(t *testing.T, model *scModel, chart *statechart.Chart[scState, scEvent, *[]lifecycleStep]) {
	t.Helper()
	type pair struct {
		event scEvent
		to    scState
	}
	for index := range model.stateCount {
		source := scState(index)
		lineage := model.ancestors(source)
		var events []scEvent
		for _, state := range lineage {
			for _, row := range model.rows {
				if row.from == state && !slices.Contains(events, row.event) {
					events = append(events, row.event)
				}
			}
		}
		var arrows []statechart.Arrow[scState, scEvent]
		var permitted []pair
		for _, event := range events {
			accepted := false
		ancestors:
			for _, state := range lineage {
				for _, row := range model.rows {
					if row.from != state || row.event != event {
						continue
					}
					dest := source
					if row.kind != statechart.Internal {
						dest = model.destination(row.to)
					}
					arrows = append(arrows, statechart.Arrow[scState, scEvent]{
						Source: source, Handler: state, Target: row.to, Destination: dest,
						Event: event, Kind: row.kind, Guarded: row.guarded,
					})
					if !accepted && !row.declines {
						permitted = append(permitted, pair{event, dest})
						accepted = true
					}
					if !row.guarded {
						break ancestors
					}
				}
			}
		}
		if got := slices.Collect(chart.Arrows(source)); !slices.Equal(got, arrows) {
			t.Fatalf("Arrows(%d) = %+v, model %+v", source, got, arrows)
		}
		if model.destination(source) != source {
			continue // New follows Initial edges before reporting Permitted.
		}
		instance, err := chart.New(source)
		if err != nil {
			t.Fatal(err)
		}
		var got []pair
		for event, dest := range instance.Permitted(t.Context(), nil) {
			got = append(got, pair{event, dest})
		}
		if !slices.Equal(got, permitted) {
			t.Fatalf("Permitted from %d = %v, model %v", source, got, permitted)
		}
	}
}
