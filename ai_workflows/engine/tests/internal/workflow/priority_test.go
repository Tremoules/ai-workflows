package workflow_test

import (
	"context"
	"reflect"
	"testing"

	"ai_workflows/internal/metrics"
	"ai_workflows/internal/workflow"
)

func estimates() workflow.Costs {
	return workflow.Costs{Prepare: 10, Classify: 100, Summarize: 30, Chunk: 20, DocumentGroup: 10, TopicGroup: 10, Combine: 20, Corpus: 1, Vector: 1, Pairs: 1, Overlap: 1, Membership: 1, Terms: 1, LexicalReport: 1, Report: 1}
}

// An asymmetric graph makes the ordering distinction provable without timing
// guesses. Both policies must still respect dependencies and use the same Run.
func TestCriticalPathRanksAndSelection(t *testing.T) {
	work := func(context.Context, workflow.Results[string]) (string, error) { return "ok", nil }
	tasks := []workflow.Task[string]{{ID: "corpus", Run: work}, {ID: "prepare:a", Run: work}, {ID: "classify:a", DependsOn: []string{"prepare:a"}, Run: work}, {ID: "summarize:a", DependsOn: []string{"classify:a"}, Run: work}, {ID: "report", DependsOn: []string{"corpus", "summarize:a"}, Run: work}}
	ranks, err := workflow.UpwardRanks(tasks, estimates(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if ranks["prepare:a"] != 141 || ranks["corpus"] != 2 {
		t.Fatalf("wrong ranks: %v", ranks)
	}
	for _, executor := range []string{"masterWorker", "forkJoin", "mapReducer"} {
		for _, name := range []string{"fifo", "criticalPath"} {
			order := []string{}
			_, err := executePolicyExecutor(context.Background(), executor, tasks, workflow.ReadyPolicy[string]{Name: name, Costs: estimates()}, func(d workflow.Descriptor) { order = append(order, d.ID) })
			if err != nil {
				t.Fatal(err)
			}
			first := "corpus"
			if name == "criticalPath" {
				first = "prepare:a"
			}
			if order[0] != first || order[len(order)-1] != "report" {
				t.Fatalf("%s order=%v", name, order)
			}
		}
	}
	if _, err := workflow.UpwardRanks(tasks, workflow.Costs{}, nil); err == nil {
		t.Fatal("invented missing estimates")
	}
	if _, err := workflow.UpwardRanks(tasks, estimates(), map[string]int64{"unknown": 1}); err == nil {
		t.Fatal("accepted unknown virtual-tail target")
	}
}

func TestCriticalPathTiesForecastAndSnapshot(t *testing.T) {
	work := func(context.Context, workflow.Results[string]) (string, error) { return "ok", nil }
	tasks := []workflow.Task[string]{{ID: "vector:b", Run: work}, {ID: "vector:a", Run: work}}
	for _, executor := range []string{"masterWorker", "forkJoin", "mapReducer"} {
		r := metrics.New(nil)
		r.Begin()
		ctx := metrics.WithRecorder(context.Background(), r)
		order := []string{}
		policy := workflow.PoolPolicy[string]{Name: "criticalPath", Costs: estimates(), FutureTails: func(outputs workflow.Results[string]) map[string]int64 {
			if len(outputs) == 0 {
				return map[string]int64{"vector:a": 500}
			}
			return nil
		}}
		if _, err := executePolicyExecutor(ctx, executor, tasks, policy, func(d workflow.Descriptor) { order = append(order, d.ID) }); err != nil {
			t.Fatal(err)
		}
		r.Finish(ctx, nil)
		s := r.Snapshot()
		if !reflect.DeepEqual(order, []string{"vector:a", "vector:b"}) || len(s.RankUpdates) != 2 || s.RankUpdates[0].Ranks["vector:a"] != 501 {
			t.Fatalf("order=%v updates=%v", order, s.RankUpdates)
		}
		s.RankUpdates[0].Ranks["vector:a"] = 0
		if r.Snapshot().RankUpdates[0].Ranks["vector:a"] != 501 {
			t.Fatal("rank history aliases recorder")
		}
		order = nil
		policy.FutureTails = nil
		if _, err := executePolicyExecutor(context.Background(), executor, tasks, policy, func(d workflow.Descriptor) { order = append(order, d.ID) }); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(order, []string{"vector:b", "vector:a"}) {
			t.Fatal("ties ignored ready insertion order")
		}
	}
}

// The same policy assertions run through each public executor without copying
// ranking logic. A single fixed lane isolates priority from placement effects.
func executePolicyExecutor(ctx context.Context, executor string, tasks []workflow.Task[string], policy workflow.ReadyPolicy[string], dispatch func(workflow.Descriptor)) (workflow.Results[string], error) {
	if executor == "mapReducer" {
		plan := workflow.MapReducePlan[string]{Locate: func(workflow.Descriptor) (workflow.MapPlacement, error) {
			return workflow.MapPlacement{Stage: workflow.Stage{Name: "policy", Kind: "map"}, Key: "shared"}, nil
		}, ShuffleTask: tasks[len(tasks)-1].ID, Shuffle: func(string) ([]workflow.KeyGroup, error) { return []workflow.KeyGroup{}, nil }}
		return workflow.ExecuteMapReduceWithPolicy(ctx, tasks, 1, 1, plan, policy, dispatch)
	}
	if executor == "forkJoin" {
		plan := workflow.ForkPlan{Regions: []string{"policy"}, Locate: func(workflow.Descriptor) (workflow.Placement, error) {
			return workflow.Placement{}, nil
		}}
		return workflow.ExecuteForkJoinWithPolicy(ctx, tasks, 1, 1, plan, policy, dispatch)
	}
	return workflow.ExecutePoolWithPolicy(ctx, tasks, 1, 1, policy, dispatch)
}
