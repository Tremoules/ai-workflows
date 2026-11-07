package metrics_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"ai_workflows/internal/metrics"
	"ai_workflows/internal/workflow"
)

// A controllable clock proves boundaries without fragile timing thresholds.
// Expansion is coordinator time; setup and result collection are not makespan.
func TestWorkflowBoundariesAndExpansion(t *testing.T) {
	elapsed := int64(1000)
	r := metrics.New(func() time.Time { return time.Unix(0, elapsed) })
	ctx := metrics.WithRecorder(context.Background(), r)
	r.Configure("report", map[string][]string{"summary": {"report"}})
	r.Begin()
	elapsed += 10
	tasks := []workflow.Task[string]{{ID: "route", Run: func(context.Context, workflow.Results[string]) (string, error) { elapsed += 20; return "ok", nil }, Expand: func(string) ([]workflow.Task[string], error) {
		elapsed += 30
		return []workflow.Task[string]{{ID: "report", DependsOn: []string{"route"}, Run: func(context.Context, workflow.Results[string]) (string, error) { elapsed += 7; return "report", nil }}}, nil
	}}}
	if _, err := workflow.Execute(ctx, tasks, nil); err != nil {
		t.Fatal(err)
	}
	elapsed += 100 // result collection is outside the terminal report boundary
	r.Finish(ctx, nil)
	s := r.Snapshot()
	if s.WorkflowMakespanNS == nil || *s.WorkflowMakespanNS != 67 || s.TimeToFailureNS != nil {
		t.Fatalf("boundaries: %+v", s)
	}
	if s.Registered != 2 || s.Completed != 2 || *s.Tasks[0].RunNS != 20 || *s.Tasks[0].FinishedNS != 60 || s.Tasks[1].RegisteredNS != 60 || *s.Tasks[1].RunNS != 7 {
		t.Fatalf("task observations: %+v", s.Tasks)
	}
	if s.RunNSByResource["cpu"] != 27 {
		t.Fatal("coordinator expansion leaked into Run time")
	}
	if s.MilestonesNS["summary"] == nil || *s.MilestonesNS["summary"] != 67 {
		t.Fatal("terminal milestone not observed")
	}
	// Snapshots must not let readers mutate an active collector's stored events.
	*s.Tasks[0].RunNS = -1
	s.Tasks[1].Dependencies[0] = "changed"
	*s.WorkflowMakespanNS = -1
	next := r.Snapshot()
	if *next.Tasks[0].RunNS != 20 || next.Tasks[1].Dependencies[0] != "route" || *next.WorkflowMakespanNS != 67 {
		t.Fatal("snapshot aliases recorder state")
	}
}

// Expansion failure is a failed task even when its Run succeeded. Invalid
// additions never inflate registered graph size or successful completion count.
func TestExpansionFailureAndCancellation(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprint(canceled), func(t *testing.T) {
			now := int64(0)
			r := metrics.New(func() time.Time { return time.Unix(0, now) })
			ctx, cancel := context.WithCancel(metrics.WithRecorder(context.Background(), r))
			defer cancel()
			r.Begin()
			r.Configure("later", map[string][]string{"unfinished": {"later", "not-registered"}})
			tasks := []workflow.Task[string]{{ID: "a", Run: func(context.Context, workflow.Results[string]) (string, error) {
				now += 5
				if canceled {
					cancel()
				}
				return "ok", nil
			}, Expand: func(string) ([]workflow.Task[string], error) { now += 9; return nil, errors.New("routing failed") }}, {ID: "later", Run: func(context.Context, workflow.Results[string]) (string, error) {
				t.Fatal("ran after failure")
				return "", nil
			}}}
			_, err := workflow.Execute(ctx, tasks, nil)
			if err == nil {
				t.Fatal("expected failure")
			}
			r.Finish(ctx, err)
			s := r.Snapshot()
			if s.WorkflowMakespanNS != nil || s.TimeToFailureNS == nil || s.Registered != 2 || s.Completed != 0 || s.FailedTask == nil || *s.FailedTask != "a" || s.Tasks[1].Status != "pending" {
				t.Fatalf("failure: %+v", s)
			}
			if canceled && (s.Canceled != 1 || !errors.Is(err, context.Canceled)) {
				t.Fatal("lost cancellation")
			}
			if s.MilestonesNS["unfinished"] != nil {
				t.Fatal("unfinished milestone became ready")
			}
			if !canceled && (s.Failed != 1 || *s.TimeToFailureNS != 14 || *s.Tasks[0].RunNS != 5) {
				t.Fatal("incorrect expansion failure boundaries")
			}
		})
	}
}

// These hooks are shared infrastructure for future parallel workers. Concurrent
// events and request correlation must not mutate the coordinator's result map.
func TestConcurrentCollectionAndMissingBackendFields(t *testing.T) {
	r := metrics.New(nil)
	ctx := metrics.WithRecorder(context.Background(), r)
	r.Begin()
	const count = 32
	for i := 0; i < count; i++ {
		r.Register(fmt.Sprint(i), "inference", nil)
	}
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := metrics.StartTask(ctx, fmt.Sprint(i))
			observation := metrics.BeginRequest(ctx, "hash")
			observation.Attempt()
			observation.Response(200)
			zero := int64(0)
			observation.Usage(metrics.BackendUsage{OutputTokens: &zero})
			observation.End(nil)
			metrics.RunFinished(ctx)
			metrics.TaskFinished(ctx, nil)
		}(i)
	}
	wg.Wait()
	r.Finish(ctx, nil)
	s := r.Snapshot()
	if s.Completed != count || s.HTTPAttempts != count || s.AcceptedResponses != count || len(s.Requests) != count {
		t.Fatalf("lost concurrent events: %+v", s)
	}
	if s.BackendTotals["prompt_tokens"].Sum != nil || s.BackendTotals["prompt_tokens"].Reported != 0 {
		t.Fatal("missing fields became zero")
	}
	output := s.BackendTotals["output_tokens"]
	if output.Sum == nil || *output.Sum != 0 || output.Reported != count {
		t.Fatal("reported zeros lost")
	}
	seen := map[int]bool{}
	for _, request := range s.Requests {
		if seen[request.ID] || request.TaskID == "" {
			t.Fatal("request correlation lost")
		}
		seen[request.ID] = true
	}
	*s.Requests[0].Usage.OutputTokens = 99
	if *r.Snapshot().Requests[0].Usage.OutputTokens != 0 {
		t.Fatal("request usage aliases recorder")
	}
}

// Concurrent executors close timing after joining workers, before collecting
// domain results. Region and placement snapshots must also be independently owned.
func TestJoinedTimingAndRegionOwnership(t *testing.T) {
	now := int64(0)
	r := metrics.New(func() time.Time { return time.Unix(0, now) })
	r.Begin()
	r.Configure("report", nil)
	ctx := metrics.WithRecorder(context.Background(), r)
	r.RegionStart(1, "report", 2)
	r.Register("report", "coordination", nil)
	r.Placement("report", 1, 1)
	ctx = metrics.StartWorkerTask(ctx, "report", 1)
	now = 10
	metrics.RunFinished(ctx)
	metrics.TaskFinished(ctx, nil)
	now = 20
	r.RegionEnd(1, ctx, nil)
	r.Joined()
	now = 100
	r.Finish(ctx, nil)
	s := r.Snapshot()
	if *s.WorkflowMakespanNS != 20 || *s.WorkersJoinedNS != 20 {
		t.Fatal("excluded join or included result collection")
	}
	*s.Regions[0].FinishedNS = 99
	*s.Tasks[0].PartitionID = 99
	next := r.Snapshot()
	if *next.Regions[0].FinishedNS != 20 || *next.Tasks[0].PartitionID != 1 {
		t.Fatal("region snapshot aliases recorder")
	}
}

// Stage/shuffle snapshots own nested input slices, span pointers and task keys.
func TestStageAndShuffleSnapshotOwnership(t *testing.T) {
	now := int64(0)
	r := metrics.New(func() time.Time { return time.Unix(0, now) })
	r.Begin()
	r.StageStart(1, "map", "map", 0, 0, 4)
	r.Register("doc", "cpu", nil)
	r.MapKey("doc", "topic")
	r.TaskStage("doc", 1)
	groups := []metrics.ShuffleGroup{{Key: "topic", Inputs: []string{"doc"}}}
	now = 10
	r.Shuffled("membership", 1, groups)
	groups[0].Inputs[0] = "changed"
	now = 20
	r.StageEnd(1, context.Background(), nil)
	s := r.Snapshot()
	if s.Shuffles[0].InputCount != 1 || s.Shuffles[0].Groups[0].Inputs[0] != "doc" || *s.Stages[0].FinishedNS != 20 {
		t.Fatal("observation lost ownership or timing")
	}
	s.Shuffles[0].Groups[0].Inputs[0] = "mutated"
	*s.Stages[0].FinishedNS = 99
	*s.Tasks[0].MapReduceKey = "mutated"
	*s.Tasks[0].StageID = 99
	again := r.Snapshot()
	if again.Shuffles[0].Groups[0].Inputs[0] != "doc" || *again.Stages[0].FinishedNS != 20 || *again.Tasks[0].MapReduceKey != "topic" || *again.Tasks[0].StageID != 1 {
		t.Fatal("snapshot aliases recorder")
	}
}
