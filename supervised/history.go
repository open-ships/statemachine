package supervised

import (
	"math"
	"sort"
)

// recordHistory is a lazily grown ring ordered by decision sequence. The
// Supervisor holds mu for all access. Normal publication replaces one slot
// when full. Only delayed decisions require shifting retained entries.
type recordHistory[S, E comparable] struct {
	entries []Record[S, E]
	first   int
	limit   int
	dropped uint64
}

func (h *recordHistory[S, E]) drop() {
	if h.dropped < math.MaxUint64 {
		h.dropped++
	}
}

func (h *recordHistory[S, E]) at(index int) *Record[S, E] {
	return &h.entries[(h.first+index)%len(h.entries)]
}

func (h *recordHistory[S, E]) add(record Record[S, E]) {
	count := len(h.entries)
	index := count
	if count > 0 && record.Seq <= h.at(count-1).Seq {
		index = sort.Search(count, func(i int) bool { return h.at(i).Seq >= record.Seq })
		if h.at(index).Seq == record.Seq {
			return
		}
	}
	if count == h.limit {
		h.drop()
		if index == 0 {
			return // Older than every retained decision.
		}
		h.first = (h.first + 1) % count
		index--
	} else {
		h.entries = append(h.entries, Record[S, E]{})
	}
	for i := len(h.entries) - 1; i > index; i-- {
		*h.at(i) = *h.at(i - 1)
	}
	*h.at(index) = record
}

func (h *recordHistory[S, E]) snapshot() []Record[S, E] {
	if len(h.entries) == 0 {
		return nil
	}
	records := make([]Record[S, E], len(h.entries))
	n := copy(records, h.entries[h.first:])
	copy(records[n:], h.entries[:h.first])
	return records
}
