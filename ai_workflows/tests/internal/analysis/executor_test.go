package analysis_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
)

// Reserved executors must fail before inference rather than falling back to the
// sequential reference and producing misleading experiment artifacts.
func TestExecutorSelectionRejectsUnavailableStrategies(t *testing.T) {
	for _, topology := range []string{"T1", "T2"} {
		for _, executor := range []string{"masterWorker", "forkJoin", "mapReducer", "unknown"} {
			t.Run(topology+"/"+executor, func(t *testing.T) {
				config := analysis.DefaultWorkflowConfig()
				config.Executor, config.Topology = executor, topology
				calls := 0
				model := generatorFunc(func(context.Context, string, json.RawMessage) (string, error) {
					calls++
					return "", nil
				})
				result, err := analysis.RunConfigured(context.Background(), t2Fixture(), model, lexical.DefaultConfig(), config, nil)
				if err == nil || !strings.Contains(err.Error(), "executor") || calls != 0 || len(result.Execution) != 0 {
					t.Fatalf("unavailable executor ran: calls=%d error=%v", calls, err)
				}
				if executor != "unknown" && !strings.Contains(err.Error(), "not implemented") {
					t.Fatalf("reserved executor error: %v", err)
				}
			})
		}
	}
}
