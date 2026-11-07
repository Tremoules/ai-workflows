package workflow_test

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"ai_workflows/internal/metrics"
	"ai_workflows/internal/workflow"
)

// High logical rank cannot reopen a future region or move a ready task away
// from its busy fixed lane. Lower-ranked work on a free lane must still progress.
func TestForkJoinCriticalPathScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started, release, stopped, lowRan := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	work := func(context.Context, workflow.Results[string]) (string, error) { return "ok", nil }
	tasks := []workflow.Task[string]{
		{ID: "prepare:busy", Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
			close(started)
			defer close(stopped)
			select {
			case <-release:
				return "busy", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}},
		{ID: "classify:queued", Resource: workflow.Inference, Run: work},
		{ID: "corpus", Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
			select {
			case <-started:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			close(lowRan)
			return "cpu", nil
		}},
		{ID: "combine:later", Run: func(context.Context, workflow.Results[string]) (string, error) {
			select {
			case <-stopped:
			default:
				t.Error("priority bypassed structural join")
			}
			return "later", nil
		}},
	}
	plan := workflow.ForkPlan{Regions: []string{"first", "later"}, Locate: func(d workflow.Descriptor) (workflow.Placement, error) {
		if d.ID == "combine:later" {
			return workflow.Placement{Region: 1, Partition: 1}, nil
		}
		if d.ID == "corpus" {
			return workflow.Placement{Partition: 1}, nil
		}
		return workflow.Placement{}, nil
	}}
	policy := workflow.ReadyPolicy[string]{Name: "criticalPath", Costs: estimates(), FutureTails: func(workflow.Results[string]) map[string]int64 {
		return map[string]int64{"prepare:busy": 500, "combine:later": 1000}
	}}
	order := []string{}
	finished := make(chan error, 1)
	go func() {
		_, err := workflow.ExecuteForkJoinWithPolicy(ctx, tasks, 2, 1, plan, policy, func(d workflow.Descriptor) { order = append(order, d.ID) })
		finished <- err
	}()
	select {
	case <-lowRan:
	case <-ctx.Done():
		close(release)
		<-finished
		t.Fatal("high-ranked task on a busy lane blocked eligible CPU work")
	}
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(order, []string{"prepare:busy", "corpus", "classify:queued", "combine:later"}) {
		t.Fatalf("wrong partition/region policy scope: %v", order)
	}
}

// A newly registered descendant replaces a forecast before the next dispatch.
// Exact ranks and order prove expansion participates in the shared policy.
func TestForkJoinCriticalPathExpansion(t *testing.T) {
	work := func(context.Context, workflow.Results[string]) (string, error) { return "ok", nil }
	root := workflow.Task[string]{ID: "prepare:root", Run: work, Expand: func(string) ([]workflow.Task[string], error) {
		return []workflow.Task[string]{{ID: "classify:child", DependsOn: []string{"prepare:root"}, Run: work}}, nil
	}}
	tasks := []workflow.Task[string]{{ID: "corpus", Run: work}, root}
	policy := workflow.ReadyPolicy[string]{Name: "criticalPath", Costs: estimates(), FutureTails: func(outputs workflow.Results[string]) map[string]int64 {
		if _, ok := outputs["prepare:root"]; !ok {
			return map[string]int64{"prepare:root": 500}
		}
		return nil
	}}
	r := metrics.New(nil)
	r.Begin()
	ctx := metrics.WithRecorder(context.Background(), r)
	order := []string{}
	if _, err := executePolicyExecutor(ctx, "forkJoin", tasks, policy, func(d workflow.Descriptor) { order = append(order, d.ID) }); err != nil {
		t.Fatal(err)
	}
	updates := r.Snapshot().RankUpdates
	if !reflect.DeepEqual(order, []string{"prepare:root", "classify:child", "corpus"}) || len(updates) != 3 {
		t.Fatalf("order=%v updates=%v", order, updates)
	}
	if updates[0].Ranks["prepare:root"] != 510 || updates[1].Ranks["prepare:root"] != 110 || updates[1].Ranks["classify:child"] != 100 || len(updates[1].FutureTails) != 0 {
		t.Fatal("forecast was not replaced by the registered dependency path")
	}
}

// A forecast error discovered after publication must cancel and join regional
// peers just like a task error. Invalid initial profiles must start no work.
func TestForkJoinCriticalPathFailureJoinsWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started, stopped := make(chan struct{}), make(chan struct{})
	root := workflow.Task[string]{ID: "prepare:root", Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
		select {
		case <-started:
			return "root", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}}
	peer := workflow.Task[string]{ID: "vector:peer", Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return "", ctx.Err()
	}}
	plan := workflow.ForkPlan{Regions: []string{"fork", "future"}, Locate: func(d workflow.Descriptor) (workflow.Placement, error) {
		if d.ID == "vector:peer" {
			return workflow.Placement{Partition: 1}, nil
		}
		return workflow.Placement{}, nil
	}}
	policy := workflow.ReadyPolicy[string]{Name: "criticalPath", Costs: estimates(), FutureTails: func(outputs workflow.Results[string]) map[string]int64 {
		if len(outputs) > 0 {
			return map[string]int64{"unknown": 10}
		}
		return nil
	}}
	r := metrics.New(nil)
	r.Begin()
	result, err := workflow.ExecuteForkJoinWithPolicy(metrics.WithRecorder(ctx, r), []workflow.Task[string]{root, peer}, 2, 1, plan, policy, nil)
	if err == nil || !strings.Contains(err.Error(), "future-tail") || len(result) != 1 || result["prepare:root"] != "root" {
		t.Fatalf("lost policy failure or published peer: %v %v", result, err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("policy failure returned before worker join")
	}
	if events := r.Snapshot().Regions; len(events) != 1 || events[0].Status != "failed" || events[0].FinishedNS == nil {
		t.Fatal("policy failure did not close its region")
	}
	ran := false
	task := workflow.Task[string]{ID: "prepare:x", Run: func(context.Context, workflow.Results[string]) (string, error) { ran = true; return "", nil }}
	for _, bad := range []workflow.ReadyPolicy[string]{{Name: "criticalPath"}, {Name: "unknown", Costs: estimates()}} {
		if _, err := workflow.ExecuteForkJoinWithPolicy(context.Background(), []workflow.Task[string]{task}, 1, 1, plan, bad, nil); err == nil || ran {
			t.Fatal("invalid policy executed work")
		}
	}
}
