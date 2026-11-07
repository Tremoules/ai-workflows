package analysis_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
)

// Missing estimates must fail before any task/model work or silent fallback.
func TestCriticalPathProfilePreflight(t *testing.T) {
	config := analysis.DefaultWorkflowConfig()
	config.Executor = "masterWorker"
	config.Policy = "criticalPath"
	calls := 0
	model := generatorFunc(func(context.Context, string, json.RawMessage) (string, error) { calls++; return "unexpected", nil })
	if _, err := analysis.RunConfigured(context.Background(), fixture(), model, lexical.DefaultConfig(), config, nil); err == nil || calls != 0 {
		t.Fatal("missing estimates ran tasks")
	}
	for _, text := range []string{`{"name":"missing","units":"ns","costs":{}}`, `{"name":"bad","units":"seconds","costs":{}}`, `{"name":"bad","units":"ns","costs":{},"extra":true}`} {
		path := filepath.Join(t.TempDir(), "costs.json")
		if err := os.WriteFile(path, []byte(text), 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := analysis.LoadCostProfile(path); err == nil {
			t.Fatal("invalid profile accepted")
		}
	}
}
