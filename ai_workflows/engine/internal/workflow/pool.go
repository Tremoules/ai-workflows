package workflow

import (
	"context"
	"fmt"
	"sync"

	"ai_workflows/internal/metrics"
)

// poolJob carries an owned dependency map, never the coordinator's results map.
type poolJob[V any] struct {
	task   Task[V]
	inputs Results[V]
}
type poolCompletion[V any] struct {
	worker int
	task   Task[V]
	value  V
	err    error
	ctx    context.Context
}

// ExecutePool runs the same task bodies as Execute with exactly workers persistent
// goroutines. Only this calling goroutine owns readiness, expansion and publication.
// Inference admission is coordinator-side: a blocked model task occupies no worker.
func ExecutePool[V any](ctx context.Context, initial []Task[V], workers, inferenceLimit int, onDispatch func(Descriptor)) (Results[V], error) {
	if workers < 1 || inferenceLimit < 1 {
		return nil, fmt.Errorf("workers and inference limit must be positive")
	}
	if _, err := Order(initial); err != nil {
		return nil, err
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	recorder := metrics.FromContext(ctx)
	tasks := append([]Task[V]{}, initial...)
	results := Results[V]{}
	for _, task := range tasks {
		d := Describe(task)
		recorder.Register(d.ID, string(d.Resource), d.DependsOn)
	}
	// Each idle worker receives at most one job. Buffered completions let workers
	// finish even while the coordinator is validating an expansion or shutting down.
	jobs := make([]chan poolJob[V], workers)
	done := make(chan poolCompletion[V], workers)
	var wg sync.WaitGroup
	for id := 0; id < workers; id++ {
		jobs[id] = make(chan poolJob[V], 1)
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for job := range jobs[id] {
				taskCtx := metrics.StartWorkerTask(workCtx, job.task.ID, id+1)
				var value V
				err := taskCtx.Err()
				if err == nil {
					value, err = job.task.Run(taskCtx, job.inputs)
				}
				metrics.RunFinished(taskCtx)
				done <- poolCompletion[V]{worker: id, task: job.task, value: value, err: err, ctx: taskCtx}
			}
		}(id)
	}
	active, inferenceActive := 0, 0
	// Always join the whole pool. On failure discard in-flight outputs, retain
	// their terminal observations, and keep the first causal error from the main loop.
	defer func() {
		cancel()
		for _, channel := range jobs {
			close(channel)
		}
		for active > 0 {
			completion := <-done
			active--
			err := completion.err
			if err == nil {
				err = workCtx.Err()
			}
			metrics.TaskFinished(completion.ctx, err)
		}
		wg.Wait()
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
	enqueue()
	observeCapacity()
	for len(results) < len(tasks) {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		// FIFO among currently admissible tasks. Skip a capacity-blocked inference
		// entry without removing it, allowing ready CPU/coordination work to advance.
		for len(idle) > 0 {
			index := -1
			for i, task := range ready {
				if task.Resource != Inference || inferenceActive < inferenceLimit {
					index = i
					break
				}
			}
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
			inputs := Results[V]{}
			for _, dependency := range task.DependsOn {
				inputs[dependency] = results[dependency]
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
			jobs[worker] <- poolJob[V]{task: task, inputs: inputs}
		}
		if active == 0 {
			return results, fmt.Errorf("no eligible task remains")
		}
		var completion poolCompletion[V]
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
			tasks, additions, err = expandTasks(tasks, completion.task, completion.value)
			if err == nil {
				for _, addition := range additions {
					d := Describe(addition)
					recorder.Register(d.ID, string(d.Resource), d.DependsOn)
				}
				results[completion.task.ID] = completion.value
				state[completion.task.ID] = "completed"
			}
		}
		metrics.TaskFinished(completion.ctx, err)
		if err != nil {
			return results, err
		}
		enqueue()
		observeCapacity()
	}
	return results, ctx.Err()
}

// expandTasks is shared by both executors, preserving atomic whole-batch graph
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
