// Package workflow validates task graphs and executes typed tasks.
// It has no knowledge of documents, model requests, or the filesystem.
package workflow

import (
	"context"
	"fmt"

	"ai_workflows/internal/metrics"
)

// Execute validates the initial graph, then runs one ready task synchronously.
// Expansion batches are validated atomically against all registered tasks; they
// may reference completed or existing tasks and other tasks in the same batch,
// but never unresolved future IDs. Existing task definitions cannot be replaced.
// New batches are inserted immediately after their producer in definition order.
// Failed expansions/tasks stop execution and preserve previously completed outputs.
func Execute[V any](ctx context.Context, initial []Task[V], onStart func(Descriptor)) (Results[V], error) {
	if _, err := Order(initial); err != nil {
		return nil, err
	}
	recorder := metrics.FromContext(ctx)
	for _, task := range initial {
		d := Describe(task)
		recorder.Register(d.ID, string(d.Resource), d.DependsOn)
	}
	tasks := append([]Task[V]{}, initial...)
	results := Results[V]{}
	for len(results) < len(tasks) {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		found := false
		for _, task := range tasks {
			if _, done := results[task.ID]; done {
				continue
			}
			inputs := Results[V]{}
			ready := true
			for _, dep := range task.DependsOn {
				value, exists := results[dep]
				if !exists {
					ready = false
					break
				}
				inputs[dep] = value
			}
			if !ready {
				continue
			}
			found = true
			if onStart != nil {
				onStart(Describe(task))
			}
			if err := ctx.Err(); err != nil {
				return results, err
			}
			taskContext := metrics.StartTask(ctx, task.ID)
			// This scope publishes one terminal observation on every exit. Run
			// timing excludes coordinator expansion, validation, and publication.
			err := func() (taskError error) {
				defer func() { metrics.TaskFinished(taskContext, taskError) }()
				value, err := task.Run(taskContext, inputs)
				metrics.RunFinished(taskContext)
				if err != nil {
					return fmt.Errorf("task %q: %w", task.ID, err)
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				var additions []Task[V]
				var expansionError error
				tasks, additions, expansionError = expandTasks(tasks, task, value)
				if expansionError != nil {
					return expansionError
				}
				for _, addition := range additions {
					d := Describe(addition)
					recorder.Register(d.ID, string(d.Resource), d.DependsOn)
				}
				results[task.ID] = value
				return nil
			}()
			if err != nil {
				return results, err
			}
			break
		}
		if !found {
			return results, fmt.Errorf("no eligible task remains")
		}
	}
	return results, ctx.Err()
}
