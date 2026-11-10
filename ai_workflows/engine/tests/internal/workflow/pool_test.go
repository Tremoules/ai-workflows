package workflow_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"ai_workflows/internal/metrics"
	"ai_workflows/internal/workflow"
)

// Channel handshakes, rather than timing assertions, prove that all four worker
// slots can execute while capacity-blocked inference consumes no worker slot.
func TestPoolAdmissionAndWorkerBound(t *testing.T) {
	for _, policy := range []string{"fifo", "criticalPath", "forkJoin", "forkJoin-criticalPath", "mapReducer", "mapReducer-criticalPath"} {
		t.Run(policy, func(t *testing.T) { testPoolAdmission(t, policy) })
	}
}

func testPoolAdmission(t *testing.T, policy string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	release := make(chan struct{})
	started := make(chan string, 5)
	var active, peak, inference, modelPeak atomic.Int32
	work := func(id string, model bool) func(context.Context, workflow.Results[string]) (string, error) {
		return func(ctx context.Context, in workflow.Results[string]) (string, error) {
			n := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); n > old; old = peak.Load() {
				if peak.CompareAndSwap(old, n) {
					break
				}
			}
			if model {
				n := inference.Add(1)
				defer inference.Add(-1)
				for old := modelPeak.Load(); n > old; old = modelPeak.Load() {
					if modelPeak.CompareAndSwap(old, n) {
						break
					}
				}
			}
			if len(in) != 0 {
				t.Error("undeclared inputs")
			}
			started <- id
			select {
			case <-release:
				return id, nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
	}
	tasks := []workflow.Task[string]{{ID: "classify:i1", Resource: workflow.Inference, Run: work("i1", true)}, {ID: "classify:i2", Resource: workflow.Inference, Run: work("i2", true)}}
	for _, id := range []string{"c1", "c2", "c3"} {
		tasks = append(tasks, workflow.Task[string]{ID: "prepare:" + id, Resource: workflow.CPU, Run: work(id, false)})
	}
	r := metrics.New(nil)
	r.Begin()
	ctx = metrics.WithRecorder(ctx, r)
	finished := make(chan error, 1)
	go func() {
		var err error
		if strings.HasPrefix(policy, "mapReducer") {
			ids := []string{}
			for _, task := range tasks {
				ids = append(ids, task.ID)
			}
			tasks = append(tasks, workflow.Task[string]{ID: "membership", DependsOn: ids, Run: func(context.Context, workflow.Results[string]) (string, error) { return "joined", nil }})
			plan := workflow.MapReducePlan[string]{Locate: func(d workflow.Descriptor) (workflow.MapPlacement, error) {
				stage := workflow.Stage{Name: "map", Kind: "map"}
				if d.ID == "membership" {
					stage = workflow.Stage{Phase: 1, Name: "shuffle", Kind: "shuffle"}
				}
				return workflow.MapPlacement{Stage: stage, Key: "shared"}, nil
			}, ShuffleTask: "membership", Shuffle: func(string) ([]workflow.KeyGroup, error) {
				return []workflow.KeyGroup{{Key: "shared", Inputs: ids}}, nil
			}}
			name := "fifo"
			if strings.Contains(policy, "criticalPath") {
				name = "criticalPath"
			}
			_, err = workflow.ExecuteMapReduceWithPolicy(ctx, tasks, 4, 1, plan, workflow.ReadyPolicy[string]{Name: name, Costs: estimates()}, nil)
		} else if strings.HasPrefix(policy, "forkJoin") {
			plan := workflow.ForkPlan{Regions: []string{"fork"}, Locate: func(d workflow.Descriptor) (workflow.Placement, error) {
				lane := 0
				switch d.ID {
				case "classify:i2", "prepare:c1":
					lane = 1
				case "prepare:c2":
					lane = 2
				case "prepare:c3":
					lane = 3
				}
				return workflow.Placement{Partition: lane}, nil
			}}
			name := "fifo"
			if policy == "forkJoin-criticalPath" {
				name = "criticalPath"
			}
			_, err = workflow.ExecuteForkJoinWithPolicy(ctx, tasks, 4, 1, plan, workflow.ReadyPolicy[string]{Name: name, Costs: estimates()}, nil)
		} else {
			_, err = workflow.ExecutePoolWithPolicy(ctx, tasks, 4, 1, workflow.PoolPolicy[string]{Name: policy, Costs: estimates()}, nil)
		}
		finished <- err
	}()
	seen := map[string]bool{}
	for len(seen) < 4 {
		select {
		case id := <-started:
			seen[id] = true
		case <-ctx.Done():
			close(release)
			t.Fatal("CPU work blocked behind model admission")
		}
	}
	if seen["i2"] {
		t.Error("inference limit exceeded")
	}
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	r.Finish(ctx, nil)
	if peak.Load() != 4 || modelPeak.Load() != 1 {
		t.Fatalf("worker peak=%d model peak=%d", peak.Load(), modelPeak.Load())
	}
	for _, task := range r.Snapshot().Tasks {
		if task.WorkerID == nil || *task.WorkerID < 1 || *task.WorkerID > 4 || task.ReadyNS == nil || task.DispatchedNS == nil || *task.ReadyNS > *task.DispatchedNS || *task.DispatchedNS > *task.StartedNS {
			t.Fatalf("missing scheduler events: %+v", task)
		}
	}
}

// Failure cancels and joins running workers before returning. No failed or
// canceled output may be published, and dynamically invalid batches stay atomic.
func TestPoolFailureJoinsWorkers(t *testing.T) {
	for _, invalid := range []bool{false, true} {
		t.Run(map[bool]string{false: "run", true: "expansion"}[invalid], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			started, stopped := make(chan struct{}), make(chan struct{})
			failure := errors.New("failed")
			first := workflow.Task[string]{ID: "a", Run: func(context.Context, workflow.Results[string]) (string, error) {
				<-started
				if invalid {
					return "a", nil
				}
				return "", failure
			}}
			if invalid {
				first.Expand = func(string) ([]workflow.Task[string], error) {
					return []workflow.Task[string]{{ID: "a", Run: first.Run}}, nil
				}
			}
			tasks := []workflow.Task[string]{first, {ID: "b", Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
				close(started)
				<-ctx.Done()
				close(stopped)
				return "", ctx.Err()
			}}}
			result, err := workflow.ExecutePool(ctx, tasks, 2, 1, nil)
			if err == nil || len(result) != 0 {
				t.Fatalf("result=%v error=%v", result, err)
			}
			if !invalid && !errors.Is(err, failure) {
				t.Fatal("lost first failure")
			}
			select {
			case <-stopped:
			default:
				t.Fatal("returned before running worker exited")
			}
		})
	}
}

func TestPoolCancellationAndExpansion(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	tasks := []workflow.Task[string]{{ID: "root", Run: func(context.Context, workflow.Results[string]) (string, error) { return "root", nil }, Expand: func(string) ([]workflow.Task[string], error) {
		return []workflow.Task[string]{{ID: "report", DependsOn: []string{"root"}, Run: func(_ context.Context, in workflow.Results[string]) (string, error) {
			if len(in) != 1 {
				t.Error("input leak")
			}
			return in["root"], nil
		}}}, nil
	}}}
	result, err := workflow.ExecutePool(ctx, tasks, 3, 1, nil)
	if err != nil || result["report"] != "root" {
		t.Fatalf("%v %v", result, err)
	}
	cancel()
	if _, err = workflow.ExecutePool(ctx, tasks, 3, 1, nil); !errors.Is(err, context.Canceled) {
		t.Fatal("lost cancellation")
	}
	if _, err = workflow.ExecutePool(context.Background(), tasks, 0, 1, nil); err == nil {
		t.Fatal("accepted zero workers")
	}
}

// Cancellation of the caller during active work must also join workers, not only
// reject an already-canceled context before dispatch.
func TestPoolActiveCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, stopped := make(chan struct{}), make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		_, err := workflow.ExecutePool(ctx, []workflow.Task[string]{{ID: "wait", Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
			close(started)
			<-ctx.Done()
			close(stopped)
			return "", ctx.Err()
		}}}, 3, 1, nil)
		finished <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never started")
	}
	cancel()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pool did not stop")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("pool returned before worker stopped")
	}
}
