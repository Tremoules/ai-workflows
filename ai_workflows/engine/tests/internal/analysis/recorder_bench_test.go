package analysis_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
)

// BenchmarkRecorderOverhead isolates workflow recorder overhead with fixed model
// responses and no HTTP, console output, snapshot aggregation, or file writes.
func BenchmarkRecorderOverhead(b *testing.B) {
	dataset := fixture()
	config := lexical.DefaultConfig()
	model := generatorFunc(func(_ context.Context, prompt string, schema json.RawMessage) (string, error) {
		if schema == nil {
			return "Fixed summary.", nil
		}
		_, source, _ := strings.Cut(prompt, "\nSOURCE_JSON:\n")
		var input struct {
			Document analysis.Document `json:"document"`
		}
		if err := json.Unmarshal([]byte(source), &input); err != nil {
			return "", err
		}
		answer, err := json.Marshal(analysis.Assignment{DocumentID: input.Document.ID, TopicID: "x"})
		return string(answer), err
	})
	for _, executor := range []string{"sequential", "masterWorker", "forkJoin", "mapReducer"} {
		workflowConfig := analysis.DefaultWorkflowConfig()
		workflowConfig.Executor = executor
		if executor != "sequential" {
			workflowConfig.Workers = 4
		}
		for _, mode := range []string{"off", "on"} {
			b.Run(executor+"/"+mode, func(b *testing.B) {
				for b.Loop() {
					b.StopTimer()
					ctx := context.Background()
					if mode == "on" {
						ctx = metrics.WithRecorder(ctx, metrics.New(nil))
					}
					b.StartTimer()
					if _, err := analysis.RunConfigured(ctx, dataset, model, config, workflowConfig, nil); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
