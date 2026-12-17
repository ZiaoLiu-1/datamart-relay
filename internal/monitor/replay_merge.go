package monitor

import (
	"container/heap"
	"context"
	"errors"
	"time"
)

const replayBuffer = 32 // metadata events per partition

type replayLane struct {
	key     replayPartition
	pending []event
	sent    int
}

type replayHeads []*replayLane

func (h replayHeads) Len() int { return len(h) }
func (h replayHeads) Less(i, j int) bool {
	a, b := h[i], h[j]
	x, y := a.pending[0].Published, b.pending[0].Published
	if !x.Equal(y) {
		return x.Before(y)
	}
	// Break ties deterministically, sharing bursts with identical pubTime.
	if a.sent != b.sent {
		return a.sent < b.sent
	}
	if a.key.topic != b.key.topic {
		return a.key.topic < b.key.topic
	}
	return a.key.number < b.key.number
}
func (h replayHeads) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *replayHeads) Push(v any)   { *h = append(*h, v.(*replayLane)) }
func (h *replayHeads) Pop() any {
	last := len(*h) - 1
	v := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return v
}

// Fill only an empty lane. Pause after one nonempty page. A Kafka batch
// can exceed the buffer, so resume at the last examined offset in that
// case, never at the end of the unconsumed batch.
func (plan replayPlan) fill(ctx context.Context, lane *replayLane, from, until time.Time, fetch replayFetch) error {
	for len(lane.pending) == 0 {
		span, ok := plan[lane.key]
		if !ok {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		page, err := fetch(ctx, lane.key, span)
		if err != nil {
			return err
		}
		if page.next <= span.next {
			return errors.New("replay cursor stalled")
		}
		readAt := time.Now().UTC()
		lane.pending = make([]event, 0, replayBuffer)
		for _, r := range page.records {
			if r.Topic != lane.key.topic || r.Partition != lane.key.number {
				return errors.New("unexpected replay partition")
			}
			if e, ok := plan.take(r, from, until, readAt); ok {
				lane.pending = append(lane.pending, e)
				if len(lane.pending) == replayBuffer {
					return nil
				}
			}
			if r.Offset >= span.end-1 {
				return nil
			}
		}
		// Empty and fully filtered pages can include skipped offsets too.
		if page.next >= span.end {
			delete(plan, lane.key)
		} else {
			plan[lane.key] = replaySpan{page.next, span.end}
		}
	}
	return nil
}

// Before every pop each unexhausted partition must have a known head.
// Only heads compete on publication time. A late record can consequently
// move time backwards, but cannot pass an earlier offset of its own lane.
func (plan replayPlan) merge(ctx context.Context, from, until time.Time, fetch replayFetch, emit func(event) error) error {
	var heads replayHeads
	ready := func(lane *replayLane) error {
		if err := plan.fill(ctx, lane, from, until, fetch); err != nil {
			return err
		}
		if len(lane.pending) > 0 {
			heap.Push(&heads, lane)
		}
		return nil
	}
	for k := range plan {
		if err := ready(&replayLane{key: k}); err != nil {
			return err
		}
	}
	for count := 0; len(heads) > 0; count++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		lane := heap.Pop(&heads).(*replayLane)
		if err := emit(lane.pending[0]); err != nil {
			return err
		}
		if count+1 == replayLimit {
			break
		}
		lane.sent++
		lane.pending = lane.pending[1:]
		if err := ready(lane); err != nil {
			return err
		}
	}
	return nil
}
