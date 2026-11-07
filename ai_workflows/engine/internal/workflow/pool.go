package workflow

import (
	"context"
	"fmt"

	"ai_workflows/internal/metrics"
)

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

// executeConcurrent owns the persistent-worker mechanics shared by the global
// pool and staged MapReduce. A nonnil controller restricts readiness and routes
// reducer inputs; it never changes task Run bodies or resource admission.
func executeConcurrent[V any](ctx context.Context, initial []Task[V], workers, inferenceLimit int, policy ReadyPolicy[V], stages *mapReduceState[V], onDispatch func(Descriptor)) (_ Results[V], runError error) {
	selection, err := newReadyPolicy(policy, metrics.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	if workers < 1 || inferenceLimit < 1 {
		return nil, fmt.Errorf("workers and inference limit must be positive")
	}
	if _, err := Order(initial); err != nil {
		return nil, err
	}
	if stages != nil {
		var zero V
		if err := stages.accept(initial, nil, zero, nil); err != nil {
			return nil, err
		}
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	recorder := metrics.FromContext(ctx)
	tasks := append([]Task[V]{}, initial...)
	results := Results[V]{}
	for _, task := range tasks {
		d := Describe(task)
		recorder.Register(d.ID, string(d.Resource), d.DependsOn)
		if stages != nil {
			stages.observe(task)
		}
	}
	// Each idle worker receives at most one job. Buffered completions let workers
	// finish even while the coordinator is validating an expansion or shutting down.
	region := startWorkers[V](workCtx, workers)
	jobs, done := region.jobs, region.done
	active, inferenceActive := 0, 0
	// Always join the whole pool. On failure discard in-flight outputs, retain
	// their terminal observations, and keep the first causal error from the main loop.
	defer func() {
		cancel()
		region.close()
		for active > 0 {
			completion := <-done
			active--
			err := completion.err
			if err == nil {
				err = workCtx.Err()
			}
			metrics.TaskFinished(completion.ctx, err)
		}
		region.wait()
		if stages != nil {
			stages.close(ctx, runError)
		}
	}()
	idle := make([]int, workers)
	for i := range idle {
		idle[i] = i
	}
	state := map[string]string{}
	ready := []Task[V]{}
	observeCapacity := func() {
		for _, task := range ready {
			recorder.Capacity(task.ID, task.Resource == Inference && inferenceActive >= inferenceLimit)
		}
	}
	enqueue := func() {
		for _, task := range tasks {
			if state[task.ID] != "" {
				continue
			}
			if stages != nil {
				if !stages.allows(task) {
					continue
				}
				stages.observe(task)
			}
			eligible := true
			for _, dependency := range task.DependsOn {
				if _, ok := results[dependency]; !ok {
					eligible = false
					break
				}
			}
			if eligible {
				state[task.ID] = "queued"
				ready = append(ready, task)
				recorder.Ready(task.ID)
			}
		}
	}
	if stages != nil {
		stages.advance(ctx, tasks, results, workers)
	}
	enqueue()
	observeCapacity()
	if err := selection.update(tasks, results); err != nil {
		return results, err
	}
	for len(results) < len(tasks) {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		// Apply the shared policy to admissible tasks. Skip a capacity-blocked inference
		// entry without removing it, allowing ready CPU/coordination work to advance.
		for len(idle) > 0 {
			index := selection.choose(ready, func(task Task[V]) bool { return task.Resource != Inference || inferenceActive < inferenceLimit })
			if index < 0 {
				break
			}
			task := ready[index]
			if onDispatch != nil {
				onDispatch(Describe(task))
			}
			if err := ctx.Err(); err != nil {
				return results, err
			}
			ready = append(ready[:index], ready[index+1:]...)
			recorder.Capacity(task.ID, false)
			var inputs Results[V]
			if stages != nil {
				inputs, err = stages.inputs(task, results)
				if err != nil {
					return results, err
				}
			} else {
				inputs = dependencyInputs(task, results)
			}
			worker := idle[0]
			idle = idle[1:]
			state[task.ID] = "running"
			active++
			if task.Resource == Inference {
				inferenceActive++
			}
			observeCapacity()
			recorder.Dispatch(task.ID)
			jobs[worker] <- workerJob[V]{task: task, inputs: inputs}
		}
		if active == 0 {
			return results, fmt.Errorf("no eligible task remains")
		}
		var completion workerCompletion[V]
		select {
		case <-ctx.Done():
			return results, ctx.Err()
		case completion = <-done:
		}
		active--
		idle = append(idle, completion.worker)
		if completion.task.Resource == Inference {
			inferenceActive--
		}
		observeCapacity()
		err := completion.err
		if err != nil {
			err = fmt.Errorf("task %q: %w", completion.task.ID, err)
		} else {
			err = ctx.Err()
		}
		if err == nil {
			var additions []Task[V]
			var candidate []Task[V]
			candidate, additions, err = expandTasks(tasks, completion.task, completion.value)
			if err == nil && stages != nil {
				err = stages.accept(candidate, &completion.task, completion.value, results)
			}
			if err == nil {
				tasks = candidate
				for _, addition := range additions {
					d := Describe(addition)
					recorder.Register(d.ID, string(d.Resource), d.DependsOn)
					if stages != nil {
						stages.observe(addition)
					}
				}
				results[completion.task.ID] = completion.value
				state[completion.task.ID] = "completed"
			}
		}
		metrics.TaskFinished(completion.ctx, err)
		if err != nil {
			return results, err
		}
		if stages != nil {
			stages.advance(ctx, tasks, results, workers)
		}
		enqueue()
		observeCapacity()
		if len(results) < len(tasks) {
			if err := selection.update(tasks, results); err != nil {
				return results, err
			}
		}
	}
	return results, ctx.Err()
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
