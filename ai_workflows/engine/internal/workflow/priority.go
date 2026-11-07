package workflow

import (
	"fmt"
	"math"
	"strings"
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
	return map[string]int64{"prepare": c.Prepare, "classify": c.Classify, "summarize": c.Summarize, "chunk": c.Chunk, "document-group": c.DocumentGroup, "topic-group": c.TopicGroup, "combine": c.Combine, "corpus": c.Corpus, "vector": c.Vector, "pairs": c.Pairs, "overlap": c.Overlap, "membership": c.Membership, "terms": c.Terms, "lexical-report": c.LexicalReport, "report": c.Report}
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

// PoolPolicy separates selection from execution. Future executors can reuse the
// same rank algorithm and domain forecast without copying task implementations.
type PoolPolicy[V any] struct {
	Name        string
	Costs       Costs
	FutureTails func(Results[V]) map[string]int64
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
