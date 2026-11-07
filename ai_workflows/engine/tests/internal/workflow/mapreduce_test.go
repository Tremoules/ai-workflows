package workflow_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"ai_workflows/internal/metrics"
	"ai_workflows/internal/workflow"
)

// The controller must preserve document pipelining yet stop even independent
// future-stage work until every active map finishes. Reducers see keyed inputs.
func TestMapReducePipelineShuffleAndBarriers(t *testing.T) {
	for _, policy := range []string{"fifo", "criticalPath"} {
		t.Run(policy, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			otherStarted, summaryA, summaryB, release := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			tasks := []workflow.Task[string]{
				{ID: "classify:a", Resource: workflow.Inference, Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
					select {
					case <-otherStarted:
						return "A", nil
					case <-ctx.Done():
						return "", ctx.Err()
					}
				}},
				{ID: "classify:b", Resource: workflow.Inference, Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
					close(otherStarted)
					select {
					case <-release:
						return "B", nil
					case <-ctx.Done():
						return "", ctx.Err()
					}
				}},
				{ID: "summarize:a", Resource: workflow.Inference, DependsOn: []string{"classify:a"}, Run: func(_ context.Context, in workflow.Results[string]) (string, error) {
					close(summaryA)
					return in["classify:a"], nil
				}},
				{ID: "summarize:b", Resource: workflow.Inference, DependsOn: []string{"classify:b"}, Run: func(_ context.Context, in workflow.Results[string]) (string, error) {
					close(summaryB)
					return in["classify:b"], nil
				}},
				{ID: "membership", DependsOn: []string{"classify:a", "classify:b"}, Run: func(context.Context, workflow.Results[string]) (string, error) { return "topic", nil }},
				{ID: "combine:topic", DependsOn: []string{"membership", "summarize:a", "summarize:b"}, Run: func(_ context.Context, in workflow.Results[string]) (string, error) {
					if len(in) != 3 || in["membership"] != "topic" {
						t.Error("keyed input snapshot leaked or lost values")
					}
					return in["summarize:a"] + in["summarize:b"], nil
				}},
				{ID: "vector:independent", Run: func(context.Context, workflow.Results[string]) (string, error) {
					select {
					case <-summaryB:
					default:
						t.Error("future stage bypassed barrier")
					}
					return "ok", nil
				}},
			}
			plan := workflow.MapReducePlan[string]{ShuffleTask: "membership", Locate: func(d workflow.Descriptor) (workflow.MapPlacement, error) {
				stage := workflow.Stage{Name: "map", Kind: "map"}
				routed := false
				if d.ID == "membership" {
					stage = workflow.Stage{Phase: 1, Name: "shuffle", Kind: "shuffle"}
				}
				if d.ID == "combine:topic" || d.ID == "vector:independent" {
					stage = workflow.Stage{Phase: 2, Name: "reduce", Kind: "reduce"}
				}
				if d.ID == "combine:topic" {
					routed = true
				}
				return workflow.MapPlacement{Stage: stage, Key: "topic", Routed: routed}, nil
			}, Shuffle: func(value string) ([]workflow.KeyGroup, error) {
				if value != "topic" {
					t.Error("shuffle lost producer output")
				}
				return []workflow.KeyGroup{{Key: "topic", Inputs: []string{"summarize:a", "summarize:b"}}, {Key: "empty", Inputs: []string{}}}, nil
			}}
			r := metrics.New(nil)
			r.Begin()
			type outcome struct {
				outputs workflow.Results[string]
				err     error
			}
			finished := make(chan outcome, 1)
			go func() {
				out, err := workflow.ExecuteMapReduceWithPolicy(metrics.WithRecorder(ctx, r), tasks, 2, 2, plan, workflow.ReadyPolicy[string]{Name: policy, Costs: estimates()}, nil)
				finished <- outcome{out, err}
			}()
			select {
			case <-summaryA:
			case <-ctx.Done():
				close(release)
				<-finished
				t.Fatal("classification-to-summary barrier introduced")
			}
			close(release)
			done := <-finished
			if done.err != nil || done.outputs["combine:topic"] != "AB" {
				t.Fatalf("output=%v error=%v", done.outputs, done.err)
			}
			s := r.Snapshot()
			if len(s.Stages) != 3 || len(s.Shuffles) != 1 || s.Shuffles[0].InputCount != 2 {
				t.Fatal("missing stage/shuffle trace")
			}
			for i, event := range s.Stages {
				if event.Status != "completed" || (i > 0 && *s.Stages[i-1].FinishedNS > event.StartedNS) {
					t.Fatal("overlapping stages")
				}
			}
		})
	}
}

// Invalid keys, missing/repeated values and cross-key reads are rejected before
// shuffle/producer publication. Failed registration batches remain atomic.
func TestMapReduceInvalidShuffleAndExpansion(t *testing.T) {
	work := func(context.Context, workflow.Results[string]) (string, error) { return "value", nil }
	cases := []string{"duplicate-key", "duplicate-input", "unpublished", "cross-key", "past-stage", "backward-edge"}
	for _, mode := range cases {
		t.Run(mode, func(t *testing.T) {
			tasks := []workflow.Task[string]{{ID: "prepare:a", Run: work}, {ID: "prepare:b", Run: work}, {ID: "membership", DependsOn: []string{"prepare:a", "prepare:b"}, Run: work}, {ID: "combine:a", DependsOn: []string{"membership", "prepare:a"}, Run: work}}
			if mode == "past-stage" {
				tasks[2].Expand = func(string) ([]workflow.Task[string], error) {
					return []workflow.Task[string]{{ID: "prepare:late", Run: work}}, nil
				}
			}
			if mode == "backward-edge" {
				tasks[0].DependsOn = []string{"combine:a"}
				tasks[3].DependsOn = []string{"membership"}
				tasks[2].DependsOn = []string{"prepare:b"}
			}
			plan := workflow.MapReducePlan[string]{ShuffleTask: "membership", Locate: func(d workflow.Descriptor) (workflow.MapPlacement, error) {
				stage := workflow.Stage{Name: "map", Kind: "map"}
				routed := false
				if d.ID == "membership" {
					stage = workflow.Stage{Phase: 1, Name: "shuffle", Kind: "shuffle"}
				}
				if strings.HasPrefix(d.ID, "combine:") {
					stage = workflow.Stage{Phase: 2, Name: "reduce", Kind: "reduce"}
					routed = true
				}
				return workflow.MapPlacement{Stage: stage, Key: "a", Routed: routed}, nil
			}, Shuffle: func(string) ([]workflow.KeyGroup, error) {
				switch mode {
				case "duplicate-key":
					return []workflow.KeyGroup{{Key: "a"}, {Key: "a"}}, nil
				case "duplicate-input":
					return []workflow.KeyGroup{{Key: "a", Inputs: []string{"prepare:a", "prepare:a"}}}, nil
				case "unpublished":
					return []workflow.KeyGroup{{Key: "a", Inputs: []string{"unknown"}}}, nil
				case "cross-key":
					return []workflow.KeyGroup{{Key: "a", Inputs: []string{"prepare:b"}}, {Key: "b", Inputs: []string{"prepare:a"}}}, nil
				default:
					return []workflow.KeyGroup{{Key: "a", Inputs: []string{"prepare:a"}}}, nil
				}
			}}
			r := metrics.New(nil)
			r.Begin()
			outputs, err := workflow.ExecuteMapReduce(metrics.WithRecorder(context.Background(), r), tasks, 2, 1, plan, nil)
			if err == nil {
				t.Fatal("invalid map-reduce plan accepted")
			}
			if _, published := outputs["membership"]; published {
				t.Fatal("invalid producer published")
			}
			s := r.Snapshot()
			if len(s.Shuffles) != 0 {
				t.Fatal("invalid shuffle published")
			}
			for _, task := range s.Tasks {
				if task.ID == "prepare:late" {
					t.Fatal("invalid expansion registered")
				}
			}
		})
	}
}

// Every failure source cancels/drains peers and closes only the active stage
// after workers stop. Future stages must remain unopened.
func TestMapReduceFailureAndCancellationJoinWorkers(t *testing.T) {
	for _, mode := range []string{"run", "cancel", "forecast", "shuffle"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			started, stopped := make(chan struct{}), make(chan struct{})
			failure := errors.New("map failed")
			rootID, peerID := "prepare:root", "vector:peer"
			if mode == "shuffle" {
				rootID = "membership"
			}
			root := workflow.Task[string]{ID: rootID, Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
				select {
				case <-started:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				if mode == "run" {
					return "", failure
				}
				if mode == "cancel" {
					cancel()
					return "", ctx.Err()
				}
				return "root", nil
			}}
			peer := workflow.Task[string]{ID: peerID, Run: func(ctx context.Context, _ workflow.Results[string]) (string, error) {
				close(started)
				<-ctx.Done()
				close(stopped)
				return "", ctx.Err()
			}}
			tasks := []workflow.Task[string]{root, peer}
			if mode != "shuffle" {
				tasks = append(tasks, workflow.Task[string]{ID: "membership", DependsOn: []string{rootID, peerID}, Run: func(context.Context, workflow.Results[string]) (string, error) { return "joined", nil }})
			}
			plan := workflow.MapReducePlan[string]{ShuffleTask: "membership", Locate: func(d workflow.Descriptor) (workflow.MapPlacement, error) {
				stage := workflow.Stage{Name: "map", Kind: "map"}
				if d.ID == "membership" && mode != "shuffle" {
					stage = workflow.Stage{Phase: 1, Name: "shuffle", Kind: "shuffle"}
				}
				return workflow.MapPlacement{Stage: stage, Key: "x"}, nil
			}, Shuffle: func(string) ([]workflow.KeyGroup, error) { return nil, failure }}
			policy := workflow.ReadyPolicy[string]{Name: "fifo"}
			if mode == "forecast" {
				policy = workflow.ReadyPolicy[string]{Name: "criticalPath", Costs: estimates(), FutureTails: func(outputs workflow.Results[string]) map[string]int64 {
					if len(outputs) > 0 {
						return map[string]int64{"unknown": 1}
					}
					return nil
				}}
			}
			r := metrics.New(nil)
			r.Begin()
			_, err := workflow.ExecuteMapReduceWithPolicy(metrics.WithRecorder(ctx, r), tasks, 2, 1, plan, policy, nil)
			if err == nil {
				t.Fatal("failure was ignored")
			}
			select {
			case <-stopped:
			default:
				t.Fatal("returned before joining peer")
			}
			s := r.Snapshot()
			if len(s.Stages) != 1 || s.Stages[0].FinishedNS == nil {
				t.Fatal("failed stage did not close or future stage opened")
			}
			expected := "failed"
			if mode == "cancel" {
				expected = "canceled"
			}
			if s.Stages[0].Status != expected {
				t.Fatalf("status=%s", s.Stages[0].Status)
			}
			if (mode == "run" || mode == "shuffle") && !errors.Is(err, failure) {
				t.Fatal("initiating failure lost")
			}
		})
	}
}

// Dynamic registration in a live stage is permitted; new work cannot jump a
// barrier, and its producer result remains the only value passed to Expand.
func TestMapReduceCurrentStageExpansion(t *testing.T) {
	work := func(context.Context, workflow.Results[string]) (string, error) { return "ok", nil }
	root := workflow.Task[string]{ID: "prepare:root", Run: work, Expand: func(value string) ([]workflow.Task[string], error) {
		if value != "ok" {
			t.Error("expansion input changed")
		}
		return []workflow.Task[string]{{ID: "classify:child", DependsOn: []string{"prepare:root"}, Run: work}}, nil
	}}
	tasks := []workflow.Task[string]{root, {ID: "membership", DependsOn: []string{"prepare:root"}, Run: work}}
	plan := workflow.MapReducePlan[string]{ShuffleTask: "membership", Locate: func(d workflow.Descriptor) (workflow.MapPlacement, error) {
		stage := workflow.Stage{Name: "map", Kind: "map"}
		if d.ID == "membership" {
			stage = workflow.Stage{Phase: 1, Name: "shuffle", Kind: "shuffle"}
		}
		return workflow.MapPlacement{Stage: stage, Key: "key"}, nil
	}, Shuffle: func(string) ([]workflow.KeyGroup, error) {
		return []workflow.KeyGroup{{Key: "key", Inputs: []string{"classify:child"}}}, nil
	}}
	order := []string{}
	outputs, err := workflow.ExecuteMapReduce(context.Background(), tasks, 1, 1, plan, func(d workflow.Descriptor) { order = append(order, d.ID) })
	if err != nil || len(outputs) != 3 || !reflect.DeepEqual(order, []string{"prepare:root", "classify:child", "membership"}) {
		t.Fatalf("%v %v %v", outputs, order, err)
	}
}
