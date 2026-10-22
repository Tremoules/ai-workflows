// Package workflow validates dependency graphs and executes typed tasks sequentially.
// It has no knowledge of documents, model requests, or the filesystem.
package workflow

import (
	"context"
	"fmt"
	"strings"

	"ai_workflows/internal/metrics"
)

// Resource describes task requirements for future resource-aware executors.
// The sequential reference records these labels but never starts worker goroutines.
type Resource string

const (
	// CPU identifies scheduled source analysis and other computational work.
	CPU Resource = "cpu"
	// Inference identifies a task that calls a model backend.
	Inference Resource = "inference"
	// Coordination identifies membership joins and report assembly.
	Coordination Resource = "coordination"
)

// Results stores typed outputs. Published values must be treated as immutable;
// a dependency map is copied, but payload slices and maps are not deep-copied.
type Results[V any] map[string]V

// Task describes work independently of its executor. Expand is an optional
// coordinator callback which registers a complete batch of new tasks after Run.
// It receives only this task's output, never the shared results map.
type Task[V any] struct {
	ID        string
	DependsOn []string
	Resource  Resource
	Run       func(context.Context, Results[V]) (V, error)
	Expand    func(V) ([]Task[V], error)
}

// Descriptor is the serializable, function-free graph description for an artifact.
type Descriptor struct {
	ID        string   `json:"id"`
	DependsOn []string `json:"depends_on"`
	Resource  Resource `json:"resource"`
}

// Describe returns an owned dependency slice. An omitted resource defaults to CPU.
func Describe[V any](task Task[V]) Descriptor {
	resource := task.Resource
	if resource == "" {
		resource = CPU
	}
	return Descriptor{task.ID, append([]string{}, task.DependsOn...), resource}
}

// Order rejects invalid IDs, dependencies, resources, and cycles before work.
// Stable task-definition order breaks ties among eligible tasks; this is not a
// concurrent FIFO policy. A newly registered graph is checked by the same rules.
func Order[V any](tasks []Task[V]) ([]Task[V], error) {
	byID := make(map[string]Task[V], len(tasks))
	for _, task := range tasks {
		if strings.TrimSpace(task.ID) == "" {
			return nil, fmt.Errorf("task ID cannot be empty")
		}
		if _, exists := byID[task.ID]; exists {
			return nil, fmt.Errorf("duplicate task ID %q", task.ID)
		}
		if task.Run == nil {
			return nil, fmt.Errorf("task %q has no run function", task.ID)
		}
		switch task.Resource {
		case "", CPU, Inference, Coordination:
		default:
			return nil, fmt.Errorf("task %q has invalid resource %q", task.ID, task.Resource)
		}
		byID[task.ID] = task
	}
	for _, task := range tasks {
		seen := map[string]bool{}
		for _, dep := range task.DependsOn {
			if _, exists := byID[dep]; !exists {
				return nil, fmt.Errorf("task %q has unknown dependency %q", task.ID, dep)
			}
			if seen[dep] {
				return nil, fmt.Errorf("task %q repeats dependency %q", task.ID, dep)
			}
			seen[dep] = true
		}
	}
	done := map[string]bool{}
	ordered := make([]Task[V], 0, len(tasks))
	for len(ordered) < len(tasks) {
		found := false
		for _, task := range tasks {
			if done[task.ID] {
				continue
			}
			ready := true
			for _, dep := range task.DependsOn {
				if !done[dep] {
					ready = false
					break
				}
			}
			if ready {
				ordered = append(ordered, task)
				done[task.ID] = true
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("workflow contains a dependency cycle")
		}
	}
	return ordered, nil
}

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
		for position, task := range tasks {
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
				if task.Expand != nil {
					additions, err := task.Expand(value)
					if err != nil {
						return fmt.Errorf("expand task %q: %w", task.ID, err)
					}
					candidate := append([]Task[V]{}, tasks[:position+1]...)
					candidate = append(candidate, additions...)
					candidate = append(candidate, tasks[position+1:]...)
					if _, err := Order(candidate); err != nil {
						return fmt.Errorf("expand task %q: %w", task.ID, err)
					}
					for _, addition := range additions {
						d := Describe(addition)
						recorder.Register(d.ID, string(d.Resource), d.DependsOn)
					}
					tasks = candidate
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
