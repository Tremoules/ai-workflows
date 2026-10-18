// Package workflow validates task dependency graphs and executes them sequentially.
// It has no dependency on Ollama, documents, HTTP, or the filesystem.
package workflow

import (
	"context"
	"fmt"
	"strings"
)

// Results maps task IDs to their completed outputs.
type Results map[string]string

// Task is a unit of work. Run receives only the outputs of declared dependencies,
// preventing accidental reliance on a task that merely happened to finish earlier.
type Task struct {
	ID        string
	DependsOn []string
	Run       func(context.Context, Results) (string, error)
}

// Order validates the entire graph before work starts and returns a stable
// topological order. Among ready tasks, input order breaks ties. This baseline
// policy deliberately makes no duration or priority estimates.
func Order(tasks []Task) ([]Task, error) {
	byID := make(map[string]Task, len(tasks))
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
		byID[task.ID] = task
	}
	for _, task := range tasks {
		seen := map[string]bool{}
		for _, dependency := range task.DependsOn {
			if _, exists := byID[dependency]; !exists {
				return nil, fmt.Errorf("task %q has unknown dependency %q", task.ID, dependency)
			}
			if seen[dependency] {
				return nil, fmt.Errorf("task %q repeats dependency %q", task.ID, dependency)
			}
			seen[dependency] = true
		}
	}
	// Repeated scans are intentionally simple for the small baseline graphs.
	// A future scheduler can replace this without changing task definitions.
	done := map[string]bool{}
	ordered := make([]Task, 0, len(tasks))
	for len(ordered) < len(tasks) {
		found := false
		for _, task := range tasks {
			if done[task.ID] {
				continue
			}
			ready := true
			for _, dependency := range task.DependsOn {
				if !done[dependency] {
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

// Execute runs at most one task at a time. It returns completed results on failure
// and never starts subsequent tasks after an error or cancellation. onStart is
// an optional synchronous progress callback, not a timing or benchmark hook.
func Execute(ctx context.Context, tasks []Task, onStart func(string)) (Results, error) {
	ordered, err := Order(tasks)
	if err != nil {
		return nil, err
	}
	results := Results{}
	for _, task := range ordered {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		inputs := Results{}
		for _, dependency := range task.DependsOn {
			inputs[dependency] = results[dependency]
		}
		if onStart != nil {
			onStart(task.ID)
		}
		output, err := task.Run(ctx, inputs)
		if err != nil {
			return results, fmt.Errorf("task %q: %w", task.ID, err)
		}
		results[task.ID] = output
	}
	if err := ctx.Err(); err != nil {
		return results, err
	}
	return results, nil
}
