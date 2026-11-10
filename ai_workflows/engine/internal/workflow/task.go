package workflow

import "context"

// Resource describes task requirements. Concurrent executors use these labels
// for admission, and all executors include them in task descriptors.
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
