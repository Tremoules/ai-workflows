package workflow_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"ai_workflows/internal/metrics"
	"ai_workflows/internal/workflow"
)

// A document summary advances while another classification is blocked. The next
// region, though logically independent, cannot start until the fork joins.
func TestForkJoinPipelineOwnershipAndRegions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	otherStarted, release, summary := make(chan struct{}), make(chan struct{}), make(chan struct{})
	r := metrics.New(nil)
	r.Begin()
	ctx = metrics.WithRecorder(ctx, r)
	tasks := []workflow.Task[string]{
		{ID: "a", Resource: workflow.Inference, Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
			select {
			case <-otherStarted:
				return "a", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}},
		{ID: "b", Resource: workflow.Inference, Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
			close(otherStarted)
			select {
			case <-release:
				return "b", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}},
		{ID: "summary", Resource: workflow.Inference, DependsOn: []string{"a"}, Run: func(_ context.Context, in workflow.Results[string]) (string, error) {
			if len(in) != 1 {
				t.Error("dependency leak")
			}
			close(summary)
			return in["a"], nil
		}},
		{ID: "after", Run: func(context.Context, workflow.Results[string]) (string, error) {
			select {
			case <-release:
			default:
				t.Error("next region bypassed join")
			}
			return "after", nil
		}},
	}
	plan := workflow.ForkPlan{Regions: []string{"documents", "after"}, Locate: func(d workflow.Descriptor) (workflow.Placement, error) {
		switch d.ID {
		case "b":
			return workflow.Placement{Partition: 1}, nil
		case "after":
			return workflow.Placement{Region: 1}, nil
		default:
			return workflow.Placement{}, nil
		}
	}}
	finished := make(chan error, 1)
	go func() { _, err := workflow.ExecuteForkJoin(ctx, tasks, 2, 2, plan, nil); finished <- err }()
	select {
	case <-summary:
	case <-ctx.Done():
		close(release)
		t.Fatal("classification-to-summary stage barrier introduced")
	}
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	r.Joined()
	r.Finish(ctx, nil)
	snapshot := r.Snapshot()
	if len(snapshot.Regions) != 2 || *snapshot.Regions[0].FinishedNS > snapshot.Regions[1].StartedNS {
		t.Fatal("fork regions overlap")
	}
	for _, task := range snapshot.Tasks {
		if task.PartitionID == nil || task.WorkerID == nil || *task.PartitionID != *task.WorkerID {
			t.Fatalf("work migrated: %+v", task)
		}
	}
}

func TestForkJoinFailuresAndPlanValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started, stopped := make(chan struct{}), make(chan struct{})
	failure := errors.New("branch failed")
	tasks := []workflow.Task[string]{{ID: "a", Run: func(context.Context, workflow.Results[string]) (string, error) { <-started; return "", failure }}, {ID: "b", Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return "", ctx.Err()
	}}}
	plan := workflow.ForkPlan{Regions: []string{"fork"}, Locate: func(d workflow.Descriptor) (workflow.Placement, error) {
		if d.ID == "b" {
			return workflow.Placement{Partition: 1}, nil
		}
		return workflow.Placement{}, nil
	}}
	outputs, err := workflow.ExecuteForkJoin(ctx, tasks, 2, 1, plan, nil)
	if !errors.Is(err, failure) || len(outputs) != 0 {
		t.Fatalf("outputs=%v error=%v", outputs, err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("returned before joining branch")
	}
	ran := false
	work := func(context.Context, workflow.Results[string]) (string, error) { ran = true; return "", nil }
	bad := []workflow.Task[string]{{ID: "early", DependsOn: []string{"late"}, Run: work}, {ID: "late", Run: work}}
	plan = workflow.ForkPlan{Regions: []string{"first", "second"}, Locate: func(d workflow.Descriptor) (workflow.Placement, error) {
		if d.ID == "late" {
			return workflow.Placement{Region: 1}, nil
		}
		return workflow.Placement{}, nil
	}}
	if _, err := workflow.ExecuteForkJoin(context.Background(), bad, 2, 1, plan, nil); err == nil || ran {
		t.Fatal("accepted backwards region dependency")
	}
	// A late expansion cannot reopen a region that has already joined.
	late := []workflow.Task[string]{{ID: "late", Run: work, Expand: func(string) ([]workflow.Task[string], error) {
		return []workflow.Task[string]{{ID: "early", Run: work}}, nil
	}}}
	outputs, err = workflow.ExecuteForkJoin(context.Background(), late, 2, 1, plan, nil)
	if err == nil || len(outputs) != 0 {
		t.Fatal("past-region expansion was published")
	}
}
