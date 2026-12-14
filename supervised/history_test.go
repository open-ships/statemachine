package supervised

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func BenchmarkFullRecordHistory(b *testing.B) {
	for _, limit := range []int{8, DefaultMaxRecords, 8192} {
		b.Run(fmt.Sprintf("retained=%d", limit), func(b *testing.B) {
			config := limits()
			config.MaxRecords = limit
			s, err := New(MustCompile(benchmarkDefinition(false)), config)
			if err != nil {
				b.Fatal(err)
			}
			event := testStart
			data := &testData{}
			if _, err := s.Start(b.Context(), data); err != nil {
				b.Fatal(err)
			}
			issue := func() {
				if _, err := s.Issue(b.Context(), event, data); err != nil {
					b.Fatal(err)
				}
				if event == testStart {
					event = testStop
				} else {
					event = testStart
				}
			}
			for range limit {
				issue()
			}
			b.ReportAllocs()
			for b.Loop() {
				issue()
			}
		})
	}
}

// Compare each publication against sorting the full stream. Shuffling short
// batches exercises delayed insertion across both sides of the ring boundary.
func TestRecordHistoryRetainsNewestDecisionsInOrder(t *testing.T) {
	for _, limit := range []int{1, 2, 3, 8, 17, 64} {
		h := recordHistory[int, int]{limit: limit}
		rng := rand.New(rand.NewPCG(1, 2))
		var all []uint64
		for start := 0; start < 256; start += 11 {
			for _, offset := range rng.Perm(11) {
				seq := uint64(start + offset + 1)
				h.add(Record[int, int]{Seq: seq, Revision: seq})
				all = append(all, seq)
				slices.Sort(all)
				dropped := max(len(all)-limit, 0)
				want := all[dropped:]
				got := h.snapshot()
				if len(got) != len(want) || h.dropped != uint64(dropped) {
					t.Fatalf("limit %d, seq %d: retained %d, dropped %d", limit, seq, len(got), h.dropped)
				}
				for i, item := range got {
					if item.Seq != want[i] || item.Revision != item.Seq {
						t.Fatalf("limit %d, seq %d: entry %d = %+v, want %d", limit, seq, i, item, want[i])
					}
				}
				// Re-publishing a retained identity cannot rewrite the record.
				h.add(Record[int, int]{Seq: got[0].Seq})
				got[0].Revision = 0
				if h.dropped != uint64(dropped) || h.snapshot()[0].Revision != want[0] {
					t.Fatal("duplicate publication or external mutation changed history")
				}
			}
		}
		h.dropped = math.MaxUint64
		h.add(Record[int, int]{Seq: math.MaxUint64})
		if h.dropped != math.MaxUint64 {
			t.Fatal("dropped count wrapped")
		}
	}
}
