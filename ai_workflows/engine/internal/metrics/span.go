package metrics

import (
	"context"
	"errors"
)

// Span is an optional named wall-time measurement inside a task Run, for example
// lexical preparation versus T2 chunk planning within one prepare task. It is
// detail beneath the enclosing task and does not add to task Run sums.
type Span struct {
	Name      string `json:"name"`
	TaskID    string `json:"task_id"`
	StartedNS int64  `json:"started_ns"`
	ElapsedNS int64  `json:"elapsed_ns"`
	Status    string `json:"status"`
}

func noSpan(error) {}

// StartSpan returns the function that ends the span with its outcome. Without a
// recorder it returns a shared no-op: no clock reads and no allocations.
func StartSpan(ctx context.Context, name string) func(error) {
	r := FromContext(ctx)
	if r == nil {
		return noSpan
	}
	id, _ := ctx.Value(taskKey{}).(string)
	r.mu.Lock()
	start := r.offset()
	r.mu.Unlock()
	return func(err error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		status := "completed"
		if err != nil {
			status = "failed"
			if errors.Is(err, context.Canceled) || (ctx.Err() != nil && errors.Is(err, ctx.Err())) {
				status = "canceled"
			}
		}
		r.spans = append(r.spans, Span{Name: name, TaskID: id, StartedNS: start, ElapsedNS: r.offset() - start, Status: status})
	}
}
