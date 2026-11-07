package workflow

import (
	"context"
	"fmt"

	"ai_workflows/internal/metrics"
)

// Placement fixes both the fork region and worker lane. Neither task completion
// order nor resource availability may migrate work to another lane.
type Placement struct {
	Region    int
	Partition int
}

// ForkPlan supplies ordered structural regions and deterministic zero-based
// placements. Locate must return the same placement whenever a task is revisited.
type ForkPlan struct {
	Regions []string
	Locate  func(Descriptor) (Placement, error)
}

// assignPartitions validates an entire candidate graph before publishing either
// a producer result or its expansion. Earlier regions cannot receive new work.
func assignPartitions[V any](tasks []Task[V], plan ForkPlan, workers, current int, previous map[string]Placement) (map[string]Placement, error) {
	if len(plan.Regions) == 0 || plan.Locate == nil {
		return nil, fmt.Errorf("fork-join needs a nonempty region plan")
	}
	positions := map[string]Placement{}
	for _, task := range tasks {
		p, err := plan.Locate(Describe(task))
		if err != nil {
			return nil, err
		}
		if p.Region < 0 || p.Region >= len(plan.Regions) || p.Partition < 0 || p.Partition >= workers {
			return nil, fmt.Errorf("invalid placement for %q", task.ID)
		}
		if old, exists := previous[task.ID]; exists {
			if old != p {
				return nil, fmt.Errorf("partition migration for %q", task.ID)
			}
		} else if p.Region < current {
			return nil, fmt.Errorf("expansion adds %q to an already joined region", task.ID)
		}
		positions[task.ID] = p
	}
	for _, task := range tasks {
		for _, dep := range task.DependsOn {
			if positions[dep].Region > positions[task.ID].Region {
				return nil, fmt.Errorf("task %q depends on a later fork region", task.ID)
			}
		}
	}
	return positions, nil
}

// ExecuteForkJoin forks exactly workers lane goroutines per region, waits for all
// regional work and joins those goroutines before the next fork. It shares Run,
// policy selection, validation, expansion and observation methods with the pool,
// but uses frozen ownership and structural joins instead of global load balancing.
func ExecuteForkJoin[V any](ctx context.Context, initial []Task[V], workers, inferenceLimit int, plan ForkPlan, onDispatch func(Descriptor)) (Results[V], error) {
	return ExecuteForkJoinWithPolicy(ctx, initial, workers, inferenceLimit, plan, ReadyPolicy[V]{Name: "fifo"}, onDispatch)
}

// ExecuteForkJoinWithPolicy changes selection only within the active region and
// idle assigned lanes. Ranks describe the shared logical DAG, not extra region
// barriers, and never permit migration, dependency bypass or excess inference.
func ExecuteForkJoinWithPolicy[V any](ctx context.Context, initial []Task[V], workers, inferenceLimit int, plan ForkPlan, policy ReadyPolicy[V], onDispatch func(Descriptor)) (Results[V], error) {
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
	positions, err := assignPartitions(initial, plan, workers, 0, nil)
	if err != nil {
		return nil, err
	}
	tasks := append([]Task[V]{}, initial...)
	results := Results[V]{}
	state := map[string]string{}
	recorder := metrics.FromContext(ctx)
	register := func(task Task[V]) {
		d := Describe(task)
		recorder.Register(d.ID, string(d.Resource), d.DependsOn)
		p := positions[d.ID]
		recorder.Placement(d.ID, p.Region+1, p.Partition+1)
	}
	for _, task := range tasks {
		register(task)
	}
	if err := selection.update(tasks, results); err != nil {
		return results, err
	}
	for regionIndex, name := range plan.Regions {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		recorder.RegionStart(regionIndex+1, name, workers)
		err := func() (regionError error) {
			workCtx, cancel := context.WithCancel(ctx)
			region := startWorkers[V](workCtx, workers)
			active, inferenceActive := 0, 0
			busy := make([]bool, workers)
			ready := []Task[V]{}
			// Every return path stops dispatch, drains the bounded completion
			// channel and joins this fork before recording the region's end.
			defer func() {
				for _, task := range ready {
					recorder.Capacity(task.ID, false)
				}
				cancel()
				region.close()
				for active > 0 {
					completion := <-region.done
					active--
					err := completion.err
					if err == nil {
						err = workCtx.Err()
					}
					metrics.TaskFinished(completion.ctx, err)
				}
				region.wait()
				recorder.RegionEnd(regionIndex+1, ctx, regionError)
			}()
			remaining := func() int {
				count := 0
				for _, task := range tasks {
					if positions[task.ID].Region == regionIndex && state[task.ID] != "completed" {
						count++
					}
				}
				return count
			}
			enqueue := func() {
				// Definition order breaks simultaneous-readiness ties. Placement
				// limits visibility to this region without changing DAG edges.
				for _, task := range tasks {
					if positions[task.ID].Region != regionIndex || state[task.ID] != "" {
						continue
					}
					eligible := true
					for _, dep := range task.DependsOn {
						if _, ok := results[dep]; !ok {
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
			capacity := func() {
				for _, task := range ready {
					recorder.Capacity(task.ID, task.Resource == Inference && inferenceActive >= inferenceLimit)
				}
			}
			enqueue()
			for remaining() > 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
				for {
					index := selection.choose(ready, func(task Task[V]) bool {
						return !busy[positions[task.ID].Partition] && (task.Resource != Inference || inferenceActive < inferenceLimit)
					})
					if index < 0 {
						break
					}
					task := ready[index]
					if onDispatch != nil {
						onDispatch(Describe(task))
					}
					if err := ctx.Err(); err != nil {
						return err
					}
					ready = append(ready[:index], ready[index+1:]...)
					recorder.Capacity(task.ID, false)
					input := Results[V]{}
					for _, dep := range task.DependsOn {
						input[dep] = results[dep]
					}
					lane := positions[task.ID].Partition
					busy[lane] = true
					active++
					state[task.ID] = "running"
					if task.Resource == Inference {
						inferenceActive++
					}
					capacity()
					recorder.Dispatch(task.ID)
					region.jobs[lane] <- workerJob[V]{task: task, inputs: input}
				}
				if active == 0 {
					return fmt.Errorf("no eligible task in fork region %q", name)
				}
				var completion workerCompletion[V]
				select {
				case <-ctx.Done():
					return ctx.Err()
				case completion = <-region.done:
				}
				active--
				busy[completion.worker] = false
				if completion.task.Resource == Inference {
					inferenceActive--
				}
				capacity()
				err := completion.err
				if err != nil {
					err = fmt.Errorf("task %q: %w", completion.task.ID, err)
				} else {
					err = ctx.Err()
				}
				if err == nil {
					candidate, additions, expansionError := expandTasks(tasks, completion.task, completion.value)
					err = expansionError
					if err == nil && len(additions) > 0 {
						// Validate all placements before making the batch visible.
						var next map[string]Placement
						next, err = assignPartitions(candidate, plan, workers, regionIndex, positions)
						if err == nil {
							positions = next
							tasks = candidate
							for _, task := range additions {
								register(task)
							}
						}
					}
					if err == nil {
						results[completion.task.ID] = completion.value
						state[completion.task.ID] = "completed"
					}
				}
				metrics.TaskFinished(completion.ctx, err)
				if err != nil {
					return err
				}
				enqueue()
				capacity()
				if len(results) < len(tasks) {
					if err := selection.update(tasks, results); err != nil {
						return err
					}
				}
			}
			return nil
		}()
		if err != nil {
			return results, err
		}
	}
	return results, ctx.Err()
}
