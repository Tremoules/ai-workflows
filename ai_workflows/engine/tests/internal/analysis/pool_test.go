package analysis_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
)

// All production task builders and algorithms are reused: compare every typed
// task output, not execution order or live-model prose, across pool sizes.
func TestPoolTopologyParity(t *testing.T) {
	model := parityModel()
	for _, topology := range []string{"T1", "T2"} {
		t.Run(topology, func(t *testing.T) {
			config := analysis.DefaultWorkflowConfig()
			config.Topology = topology
			config.ChunkBytes = 80
			config.ClassificationBytes = 64
			reference, err := analysis.RunConfigured(context.Background(), t2Fixture(), model, lexical.DefaultConfig(), config, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, workers := range []int{1, 2, 4, 8} {
				config.Executor = "masterWorker"
				config.Workers = workers
				config.InferenceLimit = 2
				actual, err := analysis.RunConfigured(context.Background(), t2Fixture(), model, lexical.DefaultConfig(), config, nil)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(reference.Tasks, actual.Tasks) || reference.Report != actual.Report {
					t.Fatalf("%s pool=%d changed domain work", topology, workers)
				}
			}
			profile, err := analysis.LoadCostProfile(filepath.Join("..", "..", "..", "..", "data", "costs", "development.json"))
			if err != nil {
				t.Fatal(err)
			}
			config.Policy = "criticalPath"
			config.CostProfile = profile
			actual, err := analysis.RunConfigured(context.Background(), t2Fixture(), model, lexical.DefaultConfig(), config, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(reference.Tasks, actual.Tasks) || reference.Report != actual.Report {
				t.Fatal("critical-path policy changed domain outputs")
			}
		})
	}
}

// parityModel is shared by all executor parity checks and has no mutable state.
func parityModel() generatorFunc {
	return generatorFunc(func(_ context.Context, prompt string, schema json.RawMessage) (string, error) {
		if schema != nil {
			_, data, _ := strings.Cut(prompt, "\nSOURCE_JSON:\n")
			var source struct {
				Document analysis.Document `json:"document"`
			}
			if err := json.Unmarshal([]byte(data), &source); err != nil {
				return "", err
			}
			topic := "x"
			if source.Document.ID == "e" {
				topic = "y"
			}
			answer, err := json.Marshal(analysis.Assignment{DocumentID: source.Document.ID, TopicID: topic})
			return string(answer), err
		}
		return "Deterministic summary.", nil
	})
}
