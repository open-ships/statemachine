package statechart

import (
	"context"
	"iter"
)

// Source state and event are shared by the rows of a handler. Initial
// descent is fixed at compilation except for Internal, which keeps Source.
type compiledRow[S, E comparable, T any] struct {
	target      S
	destination S
	kind        Kind
	guard       Guard[S, E, T]
	do          Action[S, E, T]
}

// A handler groups the declaration-ordered rows for one state and event.
// parent is the nearest enclosing handler for that event. Every declared
// group has at most one link, even in a deeply nested Chart.
type handler[S, E comparable, T any] struct {
	node   int
	event  E
	rows   []compiledRow[S, E, T]
	parent *handler[S, E, T]
}

func (c *Chart[S, E, T]) linkHandlers(preorder []int) {
	latest := make(map[E]*handler[S, E, T])
	for _, index := range preorder {
		node := c.shape.nodes[index]
		for _, h := range c.handlers[node.state] {
			h.node = index
			for i := range h.rows {
				row := &h.rows[i]
				if row.kind != Internal {
					row.destination = c.destination(row.target)
				}
			}
			// In preorder a previously visited handler is an ancestor if
			// its subtree has not ended. Pop finished siblings and roots.
			parent := latest[h.event]
			for parent != nil && node.enter >= c.shape.nodes[parent.node].exit {
				parent = parent.parent
			}
			h.parent = parent
			latest[h.event] = h
		}
	}
}

// inherited visits each event once, in first-declaration order from the
// active state outward. Its handler already links to every possible fallback.
func (c *Chart[S, E, T]) inherited(start int) iter.Seq2[E, *handler[S, E, T]] {
	return func(yield func(E, *handler[S, E, T]) bool) {
		seen := make(map[E]struct{})
		for index := start; index != -1; index = c.shape.nodes[index].parent {
			for _, h := range c.handlers[c.shape.nodes[index].state] {
				event := h.event
				if _, duplicate := seen[event]; duplicate {
					continue
				}
				seen[event] = struct{}{}
				if !yield(event, h) {
					return
				}
			}
		}
	}
}

type selected[S, E comparable, T any] struct {
	row  *compiledRow[S, E, T]
	info Info[S, E]
}

// candidates supplies Fire, Permitted, and Arrows with identical precedence
// and destination resolution. Only selection evaluates Guards. Preserve the
// requested event and declared state even for equal keys such as +0 and -0.
func (c *Chart[S, E, T]) candidates(source S, event E, first *handler[S, E, T]) iter.Seq[selected[S, E, T]] {
	return func(yield func(selected[S, E, T]) bool) {
		for h := first; h != nil; h = h.parent {
			for i := range h.rows {
				row := &h.rows[i]
				destination := row.destination
				if row.kind == Internal {
					destination = source
				}
				info := Info[S, E]{
					Source: source, Handler: c.shape.nodes[h.node].state, Target: row.target,
					Destination: destination, Event: event, Kind: row.kind,
				}
				if !yield(selected[S, E, T]{row, info}) || row.guard == nil {
					return
				}
			}
		}
	}
}

func (c *Chart[S, E, T]) selectFrom(
	ctx context.Context, source S, event E, first *handler[S, E, T], data T,
) (selected[S, E, T], []error, bool) {
	var reasons []error
	for candidate := range c.candidates(source, event, first) {
		if guard := candidate.row.guard; guard != nil {
			if err := guard(ctx, candidate.info, data); err != nil {
				reasons = append(reasons, err)
				continue
			}
		}
		return candidate, reasons, true
	}
	return selected[S, E, T]{}, reasons, false
}

func (c *Chart[S, E, T]) selectTransition(ctx context.Context, source S, event E, data T) (selected[S, E, T], []error, bool) {
	if c != nil && c.shape != nil {
		for index := c.shape.index[source]; index != -1; index = c.shape.nodes[index].parent {
			state := c.shape.nodes[index].state
			if h := c.lookup[transitionKey[S, E]{state, event}]; h != nil {
				return c.selectFrom(ctx, source, event, h, data)
			}
		}
	}
	return selected[S, E, T]{}, nil, false
}
