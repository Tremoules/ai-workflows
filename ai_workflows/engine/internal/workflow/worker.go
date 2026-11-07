package workflow

import (
	"context"
	"sync"

	"ai_workflows/internal/metrics"
)

// workerJob carries an owned dependency map, never the coordinator's results map.
type workerJob[V any] struct {
	task   Task[V]
	inputs Results[V]
}
type workerCompletion[V any] struct {
	worker int
	task   Task[V]
	value  V
	err    error
	ctx    context.Context
}

// workerRegion is the shared task-running mechanism. Pool keeps one region alive;
// fork-join creates and joins distinct regions. Scheduling remains in each executor.
type workerRegion[V any] struct {
	jobs []chan workerJob[V]
	done chan workerCompletion[V]
	wg   sync.WaitGroup
}

func startWorkers[V any](ctx context.Context, workers int) *workerRegion[V] {
	r := &workerRegion[V]{jobs: make([]chan workerJob[V], workers), done: make(chan workerCompletion[V], workers)}
	for id := 0; id < workers; id++ {
		r.jobs[id] = make(chan workerJob[V], 1)
		r.wg.Add(1)
		go func(id int) {
			defer r.wg.Done()
			for job := range r.jobs[id] {
				taskCtx := metrics.StartWorkerTask(ctx, job.task.ID, id+1)
				var value V
				err := taskCtx.Err()
				if err == nil {
					value, err = job.task.Run(taskCtx, job.inputs)
				}
				metrics.RunFinished(taskCtx)
				r.done <- workerCompletion[V]{worker: id, task: job.task, value: value, err: err, ctx: taskCtx}
			}
		}(id)
	}
	return r
}

func (r *workerRegion[V]) close() {
	for _, jobs := range r.jobs {
		close(jobs)
	}
}
func (r *workerRegion[V]) wait() { r.wg.Wait() }

// selectReady is shared ready-policy selection over an executor's permitted set.
// FIFO preserves insertion order; criticalPath preserves FIFO ties. Admission or
// partition constraints restrict the set before priority is considered.
func selectReady[V any](ready []Task[V], admissible func(Task[V]) bool, policy string, ranks map[string]int64) int {
	index := -1
	for i, task := range ready {
		if !admissible(task) {
			continue
		}
		if index < 0 || (policy == "criticalPath" && ranks[task.ID] > ranks[ready[index].ID]) {
			index = i
		}
		if policy == "fifo" {
			break
		}
	}
	return index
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
