package analysis_test

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
)

// Uneven T2 chunk counts, multiple topic levels, empty/singleton topics and CPU
// findings must match the reference despite fixed ownership and extra barriers.
func TestForkJoinTopologyParity(t *testing.T) {
	for _, topology := range []string{"T1", "T2"} {
		t.Run(topology, func(t *testing.T) {
			config := analysis.DefaultWorkflowConfig()
			config.Topology = topology
			config.ChunkBytes = 80
			config.ClassificationBytes = 64
			model := parityModel()
			reference, err := analysis.RunConfigured(context.Background(), t2Fixture(), model, lexical.DefaultConfig(), config, nil)
			if err != nil {
				t.Fatal(err)
			}
			profile, err := analysis.LoadCostProfile(filepath.Join("..", "..", "..", "..", "data", "costs", "development.json"))
			if err != nil {
				t.Fatal(err)
			}
			for _, policy := range []string{"fifo", "criticalPath"} {
				for _, workers := range []int{1, 2, 4, 8} {
					t.Run(fmt.Sprintf("%s/workers=%d", policy, workers), func(t *testing.T) {
						config.Policy = policy
						config.CostProfile = analysis.CostProfile{}
						if policy == "criticalPath" {
							config.CostProfile = profile
						}
						config.Executor = "forkJoin"
						config.Workers = workers
						config.InferenceLimit = 2
						r := metrics.New(nil)
						ctx := metrics.WithRecorder(context.Background(), r)
						actual, err := analysis.RunConfigured(ctx, t2Fixture(), model, lexical.DefaultConfig(), config, nil)
						if err != nil {
							t.Fatal(err)
						}
						if !reflect.DeepEqual(reference.Tasks, actual.Tasks) || reference.Report != actual.Report {
							t.Fatalf("%s workers=%d changed domain outputs", topology, workers)
						}
						s := r.Snapshot()
						if len(s.Regions) != 4 || s.WorkersJoinedNS == nil || s.WorkflowMakespanNS == nil || *s.WorkersJoinedNS != *s.WorkflowMakespanNS {
							t.Fatal("missing final joined boundary")
						}
						if policy == "criticalPath" {
							if len(s.RankUpdates) == 0 || len(s.RankUpdates[0].FutureTails) == 0 || len(s.RankUpdates[len(s.RankUpdates)-1].FutureTails) != 0 {
								t.Fatal("missing forecast-to-complete-graph transition")
							}
						} else if len(s.RankUpdates) != 0 {
							t.Fatal("FIFO performed priority work")
						}
						tasks := map[string]metrics.Task{}
						for _, task := range s.Tasks {
							tasks[task.ID] = task
						}
						for _, task := range s.Tasks {
							if task.RegionID == nil || task.PartitionID == nil || *task.PartitionID != *task.WorkerID {
								t.Fatal("unstable partition ownership")
							}
							region := s.Regions[*task.RegionID-1]
							if task.ReadyNS == nil || *task.StartedNS < region.StartedNS || *task.FinishedNS > *region.FinishedNS {
								t.Fatal("task escaped region")
							}
							for _, dep := range task.Dependencies {
								if *tasks[dep].FinishedNS > *task.StartedNS {
									t.Fatal("dependency violation")
								}
							}
						}
						for i, event := range s.Regions {
							if event.Workers != workers || event.Status != "completed" {
								t.Fatal("region did not join")
							}
							if i > 0 && *s.Regions[i-1].FinishedNS > event.StartedNS {
								t.Fatal("overlapping fork regions")
							}
						}
					})
				}
			}
		})
	}
}
