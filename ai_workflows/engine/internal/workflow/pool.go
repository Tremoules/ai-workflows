package workflow

import "context"

// ExecutePool runs the same task bodies as Execute with exactly workers persistent
// goroutines. Only this calling goroutine owns readiness, expansion and publication.
// Inference admission is coordinator-side: a blocked model task occupies no worker.
func ExecutePool[V any](ctx context.Context, initial []Task[V], workers, inferenceLimit int, onDispatch func(Descriptor)) (Results[V], error) {
	return ExecutePoolWithPolicy(ctx, initial, workers, inferenceLimit, ReadyPolicy[V]{Name: "fifo"}, onDispatch)
}

// ExecutePoolWithPolicy changes ready-task priority only. Admission, expansion,
// ownership, Run methods and failure shutdown are identical for both policies.
func ExecutePoolWithPolicy[V any](ctx context.Context, initial []Task[V], workers, inferenceLimit int, policy ReadyPolicy[V], onDispatch func(Descriptor)) (Results[V], error) {
	return executeConcurrent(ctx, initial, workers, inferenceLimit, policy, nil, onDispatch)
}
