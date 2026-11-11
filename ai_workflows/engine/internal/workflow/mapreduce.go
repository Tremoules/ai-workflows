package workflow

import (
	"context"
	"fmt"

	"ai_workflows/internal/metrics"
)

// Stage identifies a bulk execution boundary. Phase/round establish ordering;
// names and kinds are descriptive and must agree for equal coordinates.
type Stage struct {
	Phase int
	Round int
	Name  string
	Kind  string
}

// MapPlacement attaches a logical key, not a worker affinity. Routed reducers
// read shuffled leaves and same-key intermediate reductions exclusively.
type MapPlacement struct {
	Stage  Stage
	Key    string
	Routed bool
}

// KeyGroup is a canonically ordered set of immutable intermediate references.
// Empty keys are invalid; an empty input list represents an empty configured key.
type KeyGroup struct {
	Key    string
	Inputs []string
}

// MapReducePlan isolates domain placement/grouping from generic scheduling.
// Shuffle is called once on the named producer's value, after graph expansion
// validation and before producer publication. It must not mutate that value.
type MapReducePlan[V any] struct {
	Locate      func(Descriptor) (MapPlacement, error)
	ShuffleTask string
	Shuffle     func(V) ([]KeyGroup, error)
}

// ExecuteMapReduce preserves the FIFO convenience API used by other executors.
func ExecuteMapReduce[V any](ctx context.Context, initial []Task[V], workers, inferenceLimit int, plan MapReducePlan[V], onDispatch func(Descriptor)) (Results[V], error) {
	return ExecuteMapReduceWithPolicy(ctx, initial, workers, inferenceLimit, plan, ReadyPolicy[V]{Name: "fifo"}, onDispatch)
}

// ExecuteMapReduceWithPolicy reuses the persistent-worker coordinator with a
// distinct stage/shuffle controller. Its barriers and routed inputs constrain
// dispatch; policy cannot bypass them or change grouping.
func ExecuteMapReduceWithPolicy[V any](ctx context.Context, initial []Task[V], workers, inferenceLimit int, plan MapReducePlan[V], policy ReadyPolicy[V], onDispatch func(Descriptor)) (Results[V], error) {
	stages := &mapReduceState[V]{plan: plan, recorder: metrics.FromContext(ctx)}
	return executeConcurrent(ctx, initial, workers, inferenceLimit, policy, stages, onDispatch)
}

// mapReduceState is exclusively coordinator-owned. Stages open in increasing
// order; the worker set persists and no key is pinned to a particular worker.
type mapReduceState[V any] struct {
	plan      MapReducePlan[V]
	recorder  *metrics.Recorder
	positions map[string]MapPlacement
	current   *Stage
	last      *Stage
	stageID   int
	shuffled  bool
	groups    map[string]Results[V]
}

// compareStage ignores descriptive metadata, which validate checks separately.
func compareStage(a, b Stage) int {
	if a.Phase < b.Phase || (a.Phase == b.Phase && a.Round < b.Round) {
		return -1
	}
	if a.Phase == b.Phase && a.Round == b.Round {
		return 0
	}
	return 1
}

// validate freezes existing placement, rejects backward stage dependencies and
// reopening closed stages, and checks a complete candidate before publication.
func (s *mapReduceState[V]) validate(tasks []Task[V]) (map[string]MapPlacement, error) {
	if s.plan.Locate == nil || s.plan.Shuffle == nil || s.plan.ShuffleTask == "" {
		return nil, fmt.Errorf("map-reduce needs placement and a named shuffle producer")
	}
	positions := map[string]MapPlacement{}
	stages := map[[2]int]Stage{}
	for _, task := range tasks {
		p, err := s.plan.Locate(Describe(task))
		if err != nil {
			return nil, err
		}
		if p.Stage.Phase < 0 || p.Stage.Round < 0 || p.Stage.Name == "" || p.Key == "" {
			return nil, fmt.Errorf("invalid map-reduce placement for %q", task.ID)
		}
		switch p.Stage.Kind {
		case "map", "reduce", "shuffle", "presentation":
		default:
			return nil, fmt.Errorf("invalid stage kind for %q", task.ID)
		}
		coordinate := [2]int{p.Stage.Phase, p.Stage.Round}
		if old, ok := stages[coordinate]; ok && old != p.Stage {
			return nil, fmt.Errorf("conflicting stage metadata for %q", task.ID)
		}
		stages[coordinate] = p.Stage
		if old, ok := s.positions[task.ID]; ok {
			if old != p {
				return nil, fmt.Errorf("map-reduce placement changed for %q", task.ID)
			}
		} else if (s.current != nil && compareStage(p.Stage, *s.current) < 0) || (s.last != nil && compareStage(p.Stage, *s.last) <= 0) {
			return nil, fmt.Errorf("expansion reopens a closed stage for %q", task.ID)
		}
		positions[task.ID] = p
	}
	shuffle, ok := positions[s.plan.ShuffleTask]
	if !ok {
		return nil, fmt.Errorf("shuffle producer %q is not registered", s.plan.ShuffleTask)
	}
	for _, task := range tasks {
		p := positions[task.ID]
		if p.Routed && compareStage(p.Stage, shuffle.Stage) <= 0 {
			return nil, fmt.Errorf("routed reducer %q must follow shuffle", task.ID)
		}
		for _, dep := range task.DependsOn {
			if compareStage(positions[dep].Stage, p.Stage) > 0 {
				return nil, fmt.Errorf("task %q depends on a later map-reduce stage", task.ID)
			}
		}
	}
	return positions, nil
}

// accept atomically validates expansion, grouping and routed edges. New tasks or
// shuffle values become visible only when every check succeeds.
func (s *mapReduceState[V]) accept(tasks []Task[V], producer *Task[V], value V, outputs Results[V]) error {
	positions, err := s.validate(tasks)
	if err != nil {
		return err
	}
	groups := s.groups
	var audit []metrics.ShuffleGroup
	if producer != nil && producer.ID == s.plan.ShuffleTask {
		if s.shuffled {
			return fmt.Errorf("shuffle producer ran twice")
		}
		declared, err := s.plan.Shuffle(value)
		if err != nil {
			return err
		}
		groups = map[string]Results[V]{}
		seen := map[string]bool{}
		for _, group := range declared {
			if group.Key == "" {
				return fmt.Errorf("empty shuffle key")
			}
			if _, exists := groups[group.Key]; exists {
				return fmt.Errorf("duplicate shuffle key %q", group.Key)
			}
			inputs := Results[V]{}
			for _, id := range group.Inputs {
				v, ok := outputs[id]
				if !ok || seen[id] {
					return fmt.Errorf("unpublished or repeated shuffle input %q", id)
				}
				seen[id] = true
				inputs[id] = v
			}
			groups[group.Key] = inputs
			if s.recorder != nil {
				audit = append(audit, metrics.ShuffleGroup{Key: group.Key, Inputs: append([]string{}, group.Inputs...)})
			}
		}
	}
	if groups != nil {
		for _, task := range tasks {
			p := positions[task.ID]
			if !p.Routed {
				continue
			}
			group, ok := groups[p.Key]
			if !ok {
				return fmt.Errorf("missing shuffle key %q for %q", p.Key, task.ID)
			}
			for _, dep := range task.DependsOn {
				if dep == s.plan.ShuffleTask {
					continue
				}
				if positions[dep].Routed && positions[dep].Key == p.Key {
					continue
				}
				if _, ok := group[dep]; !ok {
					return fmt.Errorf("reducer %q reads outside shuffle key %q", task.ID, p.Key)
				}
			}
		}
	}
	s.positions = positions
	s.groups = groups
	if producer != nil && producer.ID == s.plan.ShuffleTask {
		s.shuffled = true
		s.recorder.Shuffled(producer.ID, s.stageID, audit)
	}
	return nil
}

// advance runs only in the coordinator after task publication. A stage cannot
// close with unfinished work; thus every transition also has zero active jobs.
func (s *mapReduceState[V]) advance(ctx context.Context, tasks []Task[V], outputs Results[V], workers int) {
	if s.current != nil {
		for _, task := range tasks {
			if s.positions[task.ID].Stage == *s.current {
				if _, done := outputs[task.ID]; !done {
					return
				}
			}
		}
		s.recorder.StageEnd(s.stageID, ctx, nil)
		closed := *s.current
		s.last, s.current = &closed, nil
	}
	var next *Stage
	for _, task := range tasks {
		if _, done := outputs[task.ID]; done {
			continue
		}
		stage := s.positions[task.ID].Stage
		if next == nil || compareStage(stage, *next) < 0 {
			chosen := stage
			next = &chosen
		}
	}
	if next != nil {
		s.current = next
		s.stageID++
		s.recorder.StageStart(s.stageID, next.Name, next.Kind, next.Phase, next.Round, workers)
	}
}

func (s *mapReduceState[V]) allows(task Task[V]) bool {
	return s.current != nil && s.positions[task.ID].Stage == *s.current
}

// observe records only activated stages. Future-stage tasks have a key but no
// observed stage ID until their stage opens, including on failed partial runs.
func (s *mapReduceState[V]) observe(task Task[V]) {
	s.recorder.MapKey(task.ID, s.positions[task.ID].Key)
	if s.allows(task) {
		s.recorder.TaskStage(task.ID, s.stageID)
	}
}

// inputs makes shuffle an execution mechanism rather than just an audit index.
// Gates/intermediate reducers use published outputs; leaf values use the key's
// immutable shuffle subset. No worker receives the whole result or shuffle map.
func (s *mapReduceState[V]) inputs(task Task[V], outputs Results[V]) (Results[V], error) {
	p := s.positions[task.ID]
	if !p.Routed {
		return dependencyInputs(task, outputs), nil
	}
	group, ok := s.groups[p.Key]
	if !s.shuffled || !ok {
		return nil, fmt.Errorf("shuffle key %q is unavailable", p.Key)
	}
	input := Results[V]{}
	for _, dep := range task.DependsOn {
		if dep == s.plan.ShuffleTask || (s.positions[dep].Routed && s.positions[dep].Key == p.Key) {
			input[dep] = outputs[dep]
		} else if value, ok := group[dep]; ok {
			input[dep] = value
		} else {
			return nil, fmt.Errorf("reducer %q cannot read %q from key %q", task.ID, dep, p.Key)
		}
	}
	return input, nil
}

// close ends a failed/canceled stage after the common coordinator joins workers.
func (s *mapReduceState[V]) close(ctx context.Context, err error) {
	if s.current != nil {
		s.recorder.StageEnd(s.stageID, ctx, err)
		s.current = nil
	}
}
