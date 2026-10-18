package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// generatorFunc lets tests inspect prompts and simulate inference failures.
type generatorFunc func(context.Context, string, json.RawMessage) (string, error)

func (f generatorFunc) Generate(ctx context.Context, prompt string, schema json.RawMessage) (string, error) {
	return f(ctx, prompt, schema)
}

// fixture deliberately has unequal group sizes and an empty topic, proving the
// workflow never assumes two documents per group.
func fixture() Dataset {
	return Dataset{Documents: []Document{{ID: "a", Text: "Original alpha"}, {ID: "b", Text: "Original beta"}, {ID: "c", Text: "Original gamma"}}, Topics: []Topic{
		{ID: "x", Name: "First", Description: "first topic"}, {ID: "y", Name: "Second", Description: "second topic"}, {ID: "z", Name: "Empty", Description: "unused topic"},
	}}
}

const classified = `{"assignments":[{"document_id":"c","topic_id":"y"},{"document_id":"a","topic_id":"x"},{"document_id":"b","topic_id":"x"}]}`

// End-to-end domain test checks dependency wiring, source isolation, ordered
// reporting, artifact round trips, and the absence of a model call for an empty topic.
func TestSequentialPipeline(t *testing.T) {
	calls := 0
	model := generatorFunc(func(_ context.Context, prompt string, schema json.RawMessage) (string, error) {
		calls++
		if schema != nil {
			return classified, nil
		}
		switch calls {
		case 2, 3, 4:
			return fmt.Sprintf("Summary %d", calls), nil
		case 5:
			if !strings.Contains(prompt, "Summary 2") || !strings.Contains(prompt, "Summary 3") || strings.Contains(prompt, "Summary 4") || strings.Contains(prompt, "Original") {
				t.Fatal("incorrect first topic sources")
			}
			return "Combined first", nil
		case 6:
			if !strings.Contains(prompt, "Summary 4") || strings.Contains(prompt, "Summary 2") {
				t.Fatal("incorrect second topic sources")
			}
			return "Combined second", nil
		default:
			t.Fatal("unexpected model call")
			return "", nil
		}
	})
	var order []string
	result, err := Run(context.Background(), fixture(), model, func(id string) { order = append(order, id) })
	if err != nil {
		t.Fatal(err)
	}
	expected := []string{"classify", "summarize:a", "summarize:b", "summarize:c", "combine:x", "combine:y", "combine:z", "report"}
	if !reflect.DeepEqual(order, expected) || calls != 6 || len(result.Tasks) != 8 {
		t.Fatalf("order=%v calls=%d", order, calls)
	}
	if !strings.Contains(result.Report, "## Empty\n\nNo documents") {
		t.Fatal("empty topic not explained")
	}
	directory, err := Save(t.TempDir(), result)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(directory, "results.json"))
	if err != nil {
		t.Fatal(err)
	}
	var saved Result
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	report, err := os.ReadFile(filepath.Join(directory, "report.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(result, saved) || string(report) != result.Report {
		t.Fatal("saved artifacts differ")
	}
}

// Invalid classification stops the workflow before any document summary.
func TestInvalidClassificationStopsExecution(t *testing.T) {
	cases := map[string]string{
		"missing":          `{"assignments":[]}`,
		"duplicate":        `{"assignments":[{"document_id":"a","topic_id":"x"},{"document_id":"a","topic_id":"x"}]}`,
		"unknown document": `{"assignments":[{"document_id":"wrong","topic_id":"x"}]}`,
		"unknown topic":    `{"assignments":[{"document_id":"a","topic_id":"wrong"}]}`,
		"invalid JSON":     `bad`,
		"trailing JSON":    classified + ` {}`,
		"unknown field":    `{"assignments":[],"extra":true}`,
	}
	for name, answer := range cases {
		t.Run(name, func(t *testing.T) {
			calls := 0
			model := generatorFunc(func(context.Context, string, json.RawMessage) (string, error) { calls++; return answer, nil })
			if _, err := Run(context.Background(), fixture(), model, nil); err == nil {
				t.Fatal("accepted invalid classification")
			}
			if calls != 1 {
				t.Fatalf("made %d model calls", calls)
			}
		})
	}
}

// A summary failure cannot produce downstream topic summaries or a final report.
func TestSummaryFailure(t *testing.T) {
	calls := 0
	model := generatorFunc(func(context.Context, string, json.RawMessage) (string, error) {
		calls++
		if calls == 1 {
			return classified, nil
		}
		return "", fmt.Errorf("inference failed")
	})
	result, err := Run(context.Background(), fixture(), model, nil)
	if err == nil || !strings.Contains(err.Error(), "summarize:a") || calls != 2 || result.Report != "" {
		t.Fatalf("calls=%d result=%+v error=%v", calls, result, err)
	}
}

// The repository dataset must load independently of its answer key, which is
// checked here as a development fixture, never passed to inference by Load.
func TestExampleDataset(t *testing.T) {
	root := filepath.Join("..", "..", "examples", "document-analysis")
	dataset, err := Load(root)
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
	var expected Classification
	if err := DecodeJSON(data, &expected); err != nil {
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
			if _, err := Load(root); err == nil {
				t.Fatal("accepted invalid source")
			}
		})
	}
}
