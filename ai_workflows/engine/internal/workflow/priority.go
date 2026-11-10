package workflow

import (
	"fmt"
	"math"
	"strings"

	"ai_workflows/internal/metrics"
)

// Costs are frozen estimated nanoseconds by task family, not live measurements.
// Explicit fields keep resolved workflow configuration comparable and serializable.
type Costs struct {
	Prepare       int64 `json:"prepare"`
	Classify      int64 `json:"classify"`
	Summarize     int64 `json:"summarize"`
	Chunk         int64 `json:"chunk"`
	DocumentGroup int64 `json:"document-group"`
	TopicGroup    int64 `json:"topic-group"`
	Combine       int64 `json:"combine"`
	Corpus        int64 `json:"corpus"`
	Vector        int64 `json:"vector"`
	Pairs         int64 `json:"pairs"`
	Overlap       int64 `json:"overlap"`
	Membership    int64 `json:"membership"`
	Terms         int64 `json:"terms"`
	LexicalReport int64 `json:"lexical-report"`
	Report        int64 `json:"report"`
}

func (c Costs) Families() map[string]int64 {
	return map[string]int64{
		"prepare":        c.Prepare,
		"classify":       c.Classify,
		"summarize":      c.Summarize,
		"chunk":          c.Chunk,
		"document-group": c.DocumentGroup,
		"topic-group":    c.TopicGroup,
		"combine":        c.Combine,
		"corpus":         c.Corpus,
		"vector":         c.Vector,
		"pairs":          c.Pairs,
		"overlap":        c.Overlap,
		"membership":     c.Membership,
		"terms":          c.Terms,
		"lexical-report": c.LexicalReport,
		"report":         c.Report,
	}
}

// Validate requires every family, including currently unregistered expansions.
// The upper bound also keeps conservative hierarchy forecasts safely representable.
func (c Costs) Validate() error {
	for name, value := range c.Families() {
		if value <= 0 || value > 1_000_000_000_000 {
			return fmt.Errorf("cost %s must be in [1, 1000000000000] estimated nanoseconds", name)
		}
	}
	return nil
}

// ReadyPolicy separates task priority from executor eligibility. All concurrent
// executors use frozen estimates and the same domain forecast; fixed lane/region
// restrictions are applied before this policy chooses among admissible tasks.
type ReadyPolicy[V any] struct {
	Name        string
	Costs       Costs
	FutureTails func(Results[V]) map[string]int64
}

// PoolPolicy preserves the original public pool API as an alias of the shared
// policy. New executor-independent callers should use ReadyPolicy.
type PoolPolicy[V any] = ReadyPolicy[V]

// readyPolicy owns coordinator-only rank state and audit updates. The recorder
// receives copied maps; workers never read or update this scheduling state.
type readyPolicy[V any] struct {
	config   ReadyPolicy[V]
	recorder *metrics.Recorder
	ranks    map[string]int64
}

func newReadyPolicy[V any](config ReadyPolicy[V], recorder *metrics.Recorder) (*readyPolicy[V], error) {
	if config.Name != "fifo" && config.Name != "criticalPath" {
		return nil, fmt.Errorf("policy must be fifo or criticalPath")
	}
	if config.Name == "criticalPath" {
		if err := config.Costs.Validate(); err != nil {
			return nil, err
		}
	}
	return &readyPolicy[V]{config: config, recorder: recorder}, nil
}

// update follows validated registration/publication and precedes dispatch. FIFO
// skips all forecasting/ranking work and emits no rank-history snapshots.
func (p *readyPolicy[V]) update(tasks []Task[V], results Results[V]) error {
	if p.config.Name != "criticalPath" {
		return nil
	}
	tails := map[string]int64{}
	if p.config.FutureTails != nil {
		tails = p.config.FutureTails(results)
	}
	ranks, err := UpwardRanks(tasks, p.config.Costs, tails)
	if err != nil {
		return err
	}
	p.ranks = ranks
	p.recorder.Priorities(ranks, tails)
	return nil
}

// choose retains FIFO tie-breaking after each executor filters its allowed set.
func (p *readyPolicy[V]) choose(ready []Task[V], admissible func(Task[V]) bool) int {
	return selectReady(ready, admissible, p.config.Name, p.ranks)
}

// UpwardRanks computes cost(v)+max(rank(successor),futureTail(v)). Future tails
// are priority-only continuations, never extra readiness dependencies. Order
// provides reverse topological traversal and rejects unknown/cyclic graphs.
func UpwardRanks[V any](tasks []Task[V], costs Costs, tails map[string]int64) (map[string]int64, error) {
	if err := costs.Validate(); err != nil {
		return nil, err
	}
	ordered, err := Order(tasks)
	if err != nil {
		return nil, err
	}
	successors := map[string][]string{}
	known := map[string]bool{}
	for _, task := range tasks {
		known[task.ID] = true
		for _, dependency := range task.DependsOn {
			successors[dependency] = append(successors[dependency], task.ID)
		}
	}
	for id, tail := range tails {
		if !known[id] || tail < 0 {
			return nil, fmt.Errorf("invalid future-tail estimate for %q", id)
		}
	}
	families := costs.Families()
	ranks := map[string]int64{}
	for i := len(ordered) - 1; i >= 0; i-- {
		task := ordered[i]
		family, _, _ := strings.Cut(task.ID, ":")
		cost, ok := families[family]
		if !ok {
			return nil, fmt.Errorf("missing estimate for task family %q", family)
		}
		remaining := tails[task.ID]
		for _, next := range successors[task.ID] {
			remaining = max(remaining, ranks[next])
		}
		if remaining > math.MaxInt64-cost {
			return nil, fmt.Errorf("critical-path rank overflow at %q", task.ID)
		}
		ranks[task.ID] = cost + remaining
	}
	return ranks, nil
}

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
