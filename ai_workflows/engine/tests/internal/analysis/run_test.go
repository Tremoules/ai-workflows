package analysis_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/workflow"
)

// generatorFunc inspects real prompt boundaries without requiring Ollama.
type generatorFunc func(context.Context, string, json.RawMessage) (string, error)

func (f generatorFunc) Generate(ctx context.Context, prompt string, schema json.RawMessage) (string, error) {
	return f(ctx, prompt, schema)
}

// fixture includes unequal membership and an empty topic. Documents a and b have
// identical lexical content, while c is unrelated, exercising useful CPU findings.
func fixture() analysis.Dataset {
	return analysis.Dataset{Documents: []analysis.Document{{ID: "a", Text: "Solar panels harvest sunlight."}, {ID: "b", Text: "Solar panels harvest sunlight."}, {ID: "c", Text: "Network packets deliver messages."}}, Topics: []analysis.Topic{
		{ID: "x", Name: "Energy", Description: "first topic"}, {ID: "y", Name: "Networks", Description: "second topic"}, {ID: "z", Name: "Empty", Description: "unused topic"},
	}}
}

// sourceData decodes only the JSON input boundary, not incidental prompt text.
func sourceData(t *testing.T, prompt string) json.RawMessage {
	t.Helper()
	_, source, ok := strings.Cut(prompt, "\nSOURCE_JSON:\n")
	if !ok {
		t.Fatal("missing source boundary")
	}
	return json.RawMessage(source)
}

// fakeModel validates each request's source isolation and assignment routing.
func fakeModel(t *testing.T, calls *int) analysis.Generator {
	return generatorFunc(func(_ context.Context, prompt string, schema json.RawMessage) (string, error) {
		*calls++
		data := sourceData(t, prompt)
		if schema != nil {
			var source struct {
				Document analysis.Document `json:"document"`
				Topics   []analysis.Topic  `json:"topics"`
			}
			if err := json.Unmarshal(data, &source); err != nil {
				t.Fatal(err)
			}
			if source.Document.ID == "" || len(source.Topics) != 3 {
				t.Fatal("classification must contain one document and allowed topics")
			}
			topic := "x"
			if source.Document.ID == "c" {
				topic = "y"
			}
			answer, _ := json.Marshal(analysis.Assignment{DocumentID: source.Document.ID, TopicID: topic})
			return string(answer), nil
		}
		var document analysis.Document
		if err := json.Unmarshal(data, &document); err != nil {
			t.Fatal(err)
		}
		if document.ID != "" {
			return "Summary for " + document.ID, nil
		}
		var source struct {
			Topic     analysis.Topic     `json:"topic"`
			Summaries []analysis.Summary `json:"summaries"`
		}
		if err := json.Unmarshal(data, &source); err != nil {
			t.Fatal(err)
		}
		if source.Topic.ID == "x" {
			if !reflect.DeepEqual(source.Summaries, []analysis.Summary{{ID: "a", Text: "Summary for a"}, {ID: "b", Text: "Summary for b"}}) {
				t.Fatalf("wrong energy inputs: %+v", source)
			}
		} else if source.Topic.ID == "y" {
			if !reflect.DeepEqual(source.Summaries, []analysis.Summary{{ID: "c", Text: "Summary for c"}}) {
				t.Fatalf("wrong network inputs: %+v", source)
			}
		} else {
			t.Fatalf("empty topic must not call model: %+v", source)
		}
		return "Combined " + source.Topic.ID, nil
	})
}

// The whole graph joins typed CPU results, per-document inference, late-bound
// topic dependencies, and a deterministic report; every task runs sequentially.
func TestMixedSequentialPipeline(t *testing.T) {
	config := lexical.DefaultConfig()
	config.PairBatchSize = 2
	calls := 0
	result, err := analysis.RunWithConfig(context.Background(), fixture(), fakeModel(t, &calls), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 8 || len(result.Tasks) != 25 || len(result.Execution) != 25 {
		t.Fatalf("calls=%d tasks=%d execution=%d", calls, len(result.Tasks), len(result.Execution))
	}
	if result.SchemaVersion != 2 || result.Topology != "T1" {
		t.Fatal("wrong artifact schema")
	}
	positions := map[string]int{}
	descriptors := map[string]workflow.Descriptor{}
	for i, descriptor := range result.Execution {
		positions[descriptor.ID] = i
		descriptors[descriptor.ID] = descriptor
	}
	if positions["summarize:a"] >= positions["classify:b"] {
		t.Fatal("unexpected classification barrier")
	}
	for _, descriptor := range result.Execution {
		for _, dependency := range descriptor.DependsOn {
			if positions[dependency] >= positions[descriptor.ID] {
				t.Fatalf("dependency not completed: %+v", descriptor)
			}
		}
	}
	if !reflect.DeepEqual(descriptors["combine:x"].DependsOn, []string{"membership", "summarize:a", "summarize:b"}) {
		t.Fatal("topic join has unrelated summaries")
	}
	if descriptors["combine:z"].Resource != workflow.Coordination || descriptors["prepare:a"].Resource != workflow.CPU || descriptors["classify:a"].Resource != workflow.Inference {
		t.Fatal("wrong resource requirements")
	}
	if !reflect.DeepEqual(descriptors["report"].DependsOn, []string{"lexical-report", "combine:x", "combine:y", "combine:z"}) {
		t.Fatal("report does not join both branches")
	}
	findings := result.Lexical.Findings
	if findings.Compared != 3 || findings.OverlapCount != 1 || findings.DuplicateCount != 1 || len(result.Lexical.DuplicateCandidates) != 1 {
		t.Fatalf("findings: %+v", findings)
	}
	if findings.Pairs[0].Left != "a" || findings.Pairs[0].Right != "b" {
		t.Fatal("wrong duplicate candidates")
	}
	for _, heading := range []string{"## AI-generated topic summaries", "## Important terms per topic", "## Document lexical overlap", "## Potential duplicate content for inspection", "### Empty"} {
		if !strings.Contains(result.Report, heading) {
			t.Fatal("missing report section: " + heading)
		}
	}
	directory, err := analysis.Save(t.TempDir(), result)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(directory, "results.json"))
	if err != nil {
		t.Fatal(err)
	}
	var saved analysis.Result
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	report, err := os.ReadFile(filepath.Join(directory, "report.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(result, saved) || string(report) != result.Report {
		t.Fatal("saved artifacts changed typed results")
	}
}

// Malformed/invalid single-document assignments stop before that summary.
func TestInvalidClassificationStopsExecution(t *testing.T) {
	cases := map[string]string{
		"missing":        `{}`,
		"wrong document": `{"document_id":"other","topic_id":"x"}`,
		"unknown topic":  `{"document_id":"a","topic_id":"wrong"}`,
		"old shape":      `{"assignments":[]}`,
		"invalid JSON":   `bad`,
		"trailing JSON":  `{"document_id":"a","topic_id":"x"} {}`,
		"unknown field":  `{"document_id":"a","topic_id":"x","extra":true}`,
	}
	for name, answer := range cases {
		t.Run(name, func(t *testing.T) {
			calls := 0
			model := generatorFunc(func(context.Context, string, json.RawMessage) (string, error) { calls++; return answer, nil })
			result, err := analysis.Run(context.Background(), fixture(), model, nil)
			if err == nil || !strings.Contains(err.Error(), "classify:a") || calls != 1 || result.Report != "" {
				t.Fatalf("calls=%d err=%v", calls, err)
			}
			if _, exists := result.Tasks["summarize:a"]; exists {
				t.Fatal("invalid classification reached summary")
			}
		})
	}
}

// No downstream task or final artifact is produced after a model failure.
func TestSummaryFailure(t *testing.T) {
	calls := 0
	model := generatorFunc(func(context.Context, string, json.RawMessage) (string, error) {
		calls++
		if calls == 1 {
			return `{"document_id":"a","topic_id":"x"}`, nil
		}
		return "", fmt.Errorf("inference failed")
	})
	result, err := analysis.Run(context.Background(), fixture(), model, nil)
	if err == nil || !strings.Contains(err.Error(), "summarize:a") || calls != 2 || result.Report != "" {
		t.Fatalf("calls=%d error=%v", calls, err)
	}
	if _, err := analysis.Save(t.TempDir(), result); err == nil {
		t.Fatal("saved a failed run")
	}
}

// Reordering the input slice cannot alter lexical reductions, graph order, or report.
func TestCanonicalDocumentOrder(t *testing.T) {
	a, b := fixture(), fixture()
	b.Documents[0], b.Documents[2] = b.Documents[2], b.Documents[0]
	calls := 0
	first, err := analysis.Run(context.Background(), a, fakeModel(t, &calls), nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := analysis.Run(context.Background(), b, fakeModel(t, &calls), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("input slice order changed canonical output")
	}
}

// A single stop-word-only document yields no lexical pairs/terms, without
// bypassing its model tasks or producing nonfinite vector values.
func TestSingleZeroVectorDocument(t *testing.T) {
	data := analysis.Dataset{Documents: []analysis.Document{{ID: "only", Text: "the and is"}}, Topics: []analysis.Topic{{ID: "x", Name: "X", Description: "topic"}}}
	calls := 0
	model := generatorFunc(func(_ context.Context, _ string, schema json.RawMessage) (string, error) {
		calls++
		if schema != nil {
			return `{"document_id":"only","topic_id":"x"}`, nil
		}
		return "A useful model output.", nil
	})
	result, err := analysis.Run(context.Background(), data, model, nil)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 3 || result.Lexical.Findings.Compared != 0 || len(result.Lexical.Topics[0].Terms) != 0 {
		t.Fatalf("result=%+v calls=%d", result.Lexical, calls)
	}
}

// The repository dataset must load independently of its answer key, which is
// checked here as a development fixture, never passed to inference by Load.
func TestExampleDataset(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..", "data", "examples", "document-analysis")
	dataset, err := analysis.Load(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(dataset.Documents) != 6 || len(dataset.Topics) != 3 {
		t.Fatalf("unexpected dataset size: %+v", dataset)
	}
	data, err := os.ReadFile(filepath.Join(root, "expected_assignments.json"))
	if err != nil {
		t.Fatal(err)
	}
	var expected analysis.Classification
	if err := analysis.DecodeJSON(data, &expected); err != nil {
		t.Fatal(err)
	}
	if err := dataset.ValidateClassification(expected); err != nil {
		t.Fatal(err)
	}
}

// Malformed source files must fail before any model calls are possible.
func TestLoadRejectsBadDocuments(t *testing.T) {
	for name, data := range map[string][]byte{"empty": []byte("  "), "invalid UTF-8": {0xff, 0xfe}} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "documents"), 0755); err != nil {
				t.Fatal(err)
			}
			topics := []byte(`{"topics":[{"id":"x","name":"X","description":"Topic X"}]}`)
			if err := os.WriteFile(filepath.Join(root, "topics.json"), topics, 0644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, "documents", "bad.txt"), data, 0644); err != nil {
				t.Fatal(err)
			}
			if _, err := analysis.Load(root); err == nil {
				t.Fatal("accepted invalid source")
			}
		})
	}
}
