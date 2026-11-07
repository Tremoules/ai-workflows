package analysis_test

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
)

// Deep uneven trees, empty/singleton topics and CPU results must preserve the
// exact reference workload despite bulk stages and shuffled reducer inputs.
func TestMapReduceTopologyParity(t *testing.T) {
	profile, err := analysis.LoadCostProfile(filepath.Join("..", "..", "..", "..", "data", "costs", "development.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, topology := range []string{"T1", "T2"} {
		t.Run(topology, func(t *testing.T) {
			config := analysis.DefaultWorkflowConfig()
			config.Topology = topology
			config.ChunkBytes = 80
			config.ClassificationBytes = 64
			dataset := t2Fixture()
			dataset.Documents[0].Text = strings.Repeat(dataset.Documents[0].Text, 3)
			model := parityModel()
			reference, err := analysis.RunConfigured(context.Background(), dataset, model, lexical.DefaultConfig(), config, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, policy := range []string{"fifo", "criticalPath"} {
				for _, workers := range []int{1, 2, 4, 8} {
					t.Run(fmt.Sprintf("%s/workers=%d", policy, workers), func(t *testing.T) {
						config.Executor = "mapReducer"
						config.Policy = policy
						config.Workers = workers
						config.InferenceLimit = 2
						config.CostProfile = analysis.CostProfile{}
						if policy == "criticalPath" {
							config.CostProfile = profile
						}
						r := metrics.New(nil)
						actual, err := analysis.RunConfigured(metrics.WithRecorder(context.Background(), r), dataset, model, lexical.DefaultConfig(), config, nil)
						if err != nil {
							t.Fatal(err)
						}
						if !reflect.DeepEqual(reference.Tasks, actual.Tasks) || reference.Report != actual.Report {
							t.Fatal("stages/shuffle changed domain outputs")
						}
						s := r.Snapshot()
						if s.WorkersJoinedNS == nil || s.WorkflowMakespanNS == nil || *s.WorkersJoinedNS != *s.WorkflowMakespanNS || len(s.Regions) != 0 {
							t.Fatal("incorrect executor timing or region identity")
						}
						if len(s.Shuffles) != 1 || len(s.Shuffles[0].Groups) != len(dataset.Topics) || s.Shuffles[0].InputCount != len(dataset.Documents) {
							t.Fatal("shuffle lost source coverage or empty keys")
						}
						for i, topic := range dataset.Topics {
							group := s.Shuffles[0].Groups[i]
							if group.Key != topic.ID {
								t.Fatal("shuffle lost configured key order")
							}
							expected := []string{}
							for _, assignment := range actual.Classification.Assignments {
								if assignment.TopicID == topic.ID {
									expected = append(expected, "summarize:"+assignment.DocumentID)
								}
							}
							if !reflect.DeepEqual(group.Inputs, expected) {
								t.Fatal("shuffle changed canonical grouping")
							}
						}
						tasks := map[string]metrics.Task{}
						for _, task := range s.Tasks {
							tasks[task.ID] = task
						}
						documentLevels, topicLevels := 0, 0
						for i, event := range s.Stages {
							if event.ID != i+1 || event.Status != "completed" || event.Workers != workers || event.FinishedNS == nil {
								t.Fatal("stage lifecycle incomplete")
							}
							if i > 0 {
								previous := s.Stages[i-1]
								if *previous.FinishedNS > event.StartedNS || previous.Phase > event.Phase || (previous.Phase == event.Phase && previous.Round >= event.Round) {
									t.Fatal("stage order/barrier violation")
								}
							}
							if event.Phase == 1 {
								documentLevels++
							}
							if event.Phase == 6 && event.Round > 0 {
								topicLevels++
							}
						}
						if topology == "T2" && (documentLevels < 2 || topicLevels < 1) {
							t.Fatal("fixture did not exercise hierarchical rounds")
						}
						for _, task := range s.Tasks {
							if task.StageID == nil || task.MapReduceKey == nil || *task.MapReduceKey == "" || task.WorkerID == nil || task.RegionID != nil || task.PartitionID != nil {
								t.Fatal("missing stage/key or incorrect affinity")
							}
							event := s.Stages[*task.StageID-1]
							if *task.ReadyNS < event.StartedNS || *task.FinishedNS > *event.FinishedNS {
								t.Fatal("task escaped active stage")
							}
							for _, dep := range task.Dependencies {
								if *tasks[dep].FinishedNS > *task.StartedNS {
									t.Fatal("dependency bypassed")
								}
							}
						}
						if policy == "criticalPath" {
							if len(s.RankUpdates) == 0 || len(s.RankUpdates[0].FutureTails) == 0 || len(s.RankUpdates[len(s.RankUpdates)-1].FutureTails) != 0 {
								t.Fatal("ranks did not transition to full graph")
							}
						} else if len(s.RankUpdates) != 0 {
							t.Fatal("FIFO computed ranks")
						}
					})
				}
			}
		})
	}
}
