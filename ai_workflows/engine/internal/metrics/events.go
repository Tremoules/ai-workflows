package metrics

import (
	"context"
	"errors"
)

// RankUpdate audits coordinator recomputation, including hypothetical future tails.
type RankUpdate struct {
	AtNS        int64            `json:"at_ns"`
	Ranks       map[string]int64 `json:"ranks_ns"`
	FutureTails map[string]int64 `json:"future_tails_ns"`
}

func copyRanks(source map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for id, value := range source {
		out[id] = value
	}
	return out
}

func (r *Recorder) Priorities(ranks, tails map[string]int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rankUpdates = append(r.rankUpdates, RankUpdate{AtNS: r.offset(), Ranks: copyRanks(ranks), FutureTails: copyRanks(tails)})
}

// ScopeEvent is the common wall-span shape for regional forks and bulk stages.
type ScopeEvent struct {
	ID         int     `json:"id"`
	Name       string  `json:"name"`
	Workers    int     `json:"workers"`
	StartedNS  int64   `json:"started_ns"`
	FinishedNS *int64  `json:"finished_ns"`
	Status     string  `json:"status"`
	Error      *string `json:"error"`
}

// RegionEvent preserves the existing name for observed fork/join regions.
type RegionEvent = ScopeEvent

// StageEvent records a MapReduce barrier span. Phase/round are plan coordinates;
// ID is the one-based observed stage ordinal. Workers persist across stages.
type StageEvent struct {
	ScopeEvent
	Kind  string `json:"kind"`
	Phase int    `json:"phase"`
	Round int    `json:"round"`
}

// ShuffleGroup records canonical value references for one reduce key.
type ShuffleGroup struct {
	Key    string   `json:"key"`
	Inputs []string `json:"inputs"`
}

// ShuffleEvent is a successful atomic publication, not an exact shuffle-duration
// measurement. Its work is included in the producer stage and workflow span.
type ShuffleEvent struct {
	AtNS       int64          `json:"at_ns"`
	Producer   string         `json:"producer"`
	StageID    int            `json:"stage_id"`
	InputCount int            `json:"input_count"`
	Groups     []ShuffleGroup `json:"groups"`
}

// Placement records one-based fixed region and lane IDs, separate from readiness.
func (r *Recorder) Placement(id string, region, partition int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, ok := r.indices[id]; ok {
		r.tasks[i].RegionID = &region
		r.tasks[i].PartitionID = &partition
	}
}

// RegionStart precedes the fork, so its span includes worker creation and joining.
func (r *Recorder) RegionStart(id int, name string, workers int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.regions = append(r.regions, RegionEvent{ID: id, Name: name, Workers: workers, StartedNS: r.offset(), Status: "running"})
}

// RegionEnd records termination only after all regional workers have stopped.
func (r *Recorder) RegionEnd(id int, ctx context.Context, err error) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.regions {
		event := &r.regions[i]
		if event.ID != id {
			continue
		}
		event.FinishedNS = number(r.offset())
		event.Status = "completed"
		if err != nil {
			message := err.Error()
			event.Error = &message
			event.Status = "failed"
			if errors.Is(err, context.Canceled) || (ctx.Err() != nil && errors.Is(err, ctx.Err())) {
				event.Status = "canceled"
			}
		}
		break
	}
}

// Joined captures successful executor shutdown before domain result collection.
func (r *Recorder) Joined() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.joined = number(r.offset())
}

// MapKey records a logical key independently of dynamic worker assignment.
func (r *Recorder) MapKey(id, key string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, ok := r.indices[id]; ok {
		value := key
		r.tasks[i].MapReduceKey = &value
	}
}

// TaskStage attaches an activated stage to a registered task.
func (r *Recorder) TaskStage(id string, stage int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if i, ok := r.indices[id]; ok {
		r.tasks[i].StageID = &stage
	}
}

// StageStart precedes dispatch in a new bulk stage.
func (r *Recorder) StageStart(id int, name, kind string, phase, round, workers int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stages = append(r.stages, StageEvent{
		ScopeEvent: ScopeEvent{
			ID:        id,
			Name:      name,
			Workers:   workers,
			StartedNS: r.offset(),
			Status:    "running",
		},
		Kind:  kind,
		Phase: phase,
		Round: round,
	})
}

// StageEnd follows all stage publications, or joined shutdown on failure.
func (r *Recorder) StageEnd(id int, ctx context.Context, err error) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.stages {
		event := &r.stages[i]
		if event.ID != id {
			continue
		}
		event.FinishedNS = number(r.offset())
		event.Status = "completed"
		if err != nil {
			message := err.Error()
			event.Error = &message
			event.Status = "failed"
			if errors.Is(err, context.Canceled) || (ctx.Err() != nil && errors.Is(err, ctx.Err())) {
				event.Status = "canceled"
			}
		}
		break
	}
}

// Shuffled copies an accepted index so later snapshots never alias executor maps.
func (r *Recorder) Shuffled(producer string, stage int, groups []ShuffleGroup) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	event := ShuffleEvent{AtNS: r.offset(), Producer: producer, StageID: stage, Groups: []ShuffleGroup{}}
	for _, group := range groups {
		inputs := append([]string{}, group.Inputs...)
		event.Groups = append(event.Groups, ShuffleGroup{Key: group.Key, Inputs: inputs})
		event.InputCount += len(inputs)
	}
	r.shuffles = append(r.shuffles, event)
}
