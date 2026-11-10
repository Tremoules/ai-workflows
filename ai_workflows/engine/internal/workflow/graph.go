package workflow

import (
	"fmt"
	"strings"
)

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

// expandTasks is shared by all executors, preserving atomic whole-batch graph
// validation and insertion order independently of how task Run was executed.
func expandTasks[V any](tasks []Task[V], producer Task[V], value V) ([]Task[V], []Task[V], error) {
	if producer.Expand == nil {
		return tasks, nil, nil
	}
	additions, err := producer.Expand(value)
	if err != nil {
		return tasks, nil, fmt.Errorf("expand task %q: %w", producer.ID, err)
	}
	position := 0
	for tasks[position].ID != producer.ID {
		position++
	}
	candidate := append([]Task[V]{}, tasks[:position+1]...)
	candidate = append(candidate, additions...)
	candidate = append(candidate, tasks[position+1:]...)
	if _, err := Order(candidate); err != nil {
		return tasks, nil, fmt.Errorf("expand task %q: %w", producer.ID, err)
	}
	return candidate, additions, nil
}

// dependencyInputs snapshots only declared predecessors. Payloads are immutable
// by contract; copying the outer map gives workers no access to global state.
func dependencyInputs[V any](task Task[V], outputs Results[V]) Results[V] {
	input := Results[V]{}
	for _, dep := range task.DependsOn {
		input[dep] = outputs[dep]
	}
	return input
}
