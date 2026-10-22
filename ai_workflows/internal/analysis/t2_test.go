package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"ai_workflows/internal/lexical"
	"ai_workflows/internal/workflow"
)

// Planning must preserve every source byte, even around multibyte characters and
// whitespace boundaries. Classification sampling is bounded and fully recorded.
func TestT2PlanningAndClassificationRepresentation(t *testing.T) {
	config := DefaultWorkflowConfig()
	config.Topology = "T2"
	config.ChunkBytes = 40
	config.ClassificationBytes = 64
	text := strings.Repeat("Solar café 🌞 panels harvest light.\n", 12)
	plan, err := planDocument(context.Background(), text, config)
	if err != nil {
		t.Fatal(err)
	}
	var reconstructed strings.Builder
	previous := 0
	for i, chunk := range plan.Chunks {
		if chunk.Index != i+1 || chunk.Start != previous || chunk.End <= chunk.Start || len(chunk.Text) > 40 || !utf8.ValidString(chunk.Text) {
			t.Fatalf("invalid chunk: %+v", chunk)
		}
		if chunk.Text != text[chunk.Start:chunk.End] {
			t.Fatal("source range changed")
		}
		reconstructed.WriteString(chunk.Text)
		previous = chunk.End
	}
	if reconstructed.String() != text || previous != len(text) {
		t.Fatal("chunking lost source bytes")
	}
	representation := plan.Classification
	if representation.Method != "head-middle-tail-v1" || representation.OriginalBytes != len(text) || len(representation.Text) > 64 || !utf8.ValidString(representation.Text) {
		t.Fatalf("representation: %+v", representation)
	}
	if representation.Ranges[0].Start != 0 || representation.Ranges[2].End != len(text) {
		t.Fatal("head/tail not preserved")
	}
	excerpts := []string{}
	for _, span := range representation.Ranges {
		excerpts = append(excerpts, text[span.Start:span.End])
	}
	if strings.Join(excerpts, "\n[...]\n") != representation.Text {
		t.Fatal("excerpt provenance does not match")
	}
	short := classificationSource("Short source.", 64)
	if short.Method != "full" || short.Text != "Short source." {
		t.Fatal("unnecessary sampling")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := planDocument(ctx, text, config); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// Uneven chunk counts and four documents in one topic exercise document reduction,
// intermediate topic groups, singleton pass-through, and an empty topic together.
func t2Fixture() Dataset {
	documents := []Document{}
	for i, count := range []int{8, 3, 5, 2, 3} {
		text := strings.Repeat("Solar panels harvest sunlight. ", count)
		if i == 4 {
			text = strings.Repeat("Network packets deliver messages. ", count)
		}
		documents = append(documents, Document{ID: string(rune('a' + i)), Text: text})
	}
	return Dataset{Documents: documents, Topics: fixture().Topics}
}

// t2Model checks that classification sees its explicit representation and that
// each reduction request contains only summaries from its own document/topic.
func t2Model(t *testing.T, calls *int) Generator {
	return generatorFunc(func(_ context.Context, prompt string, schema json.RawMessage) (string, error) {
		*calls++
		data := sourceData(t, prompt)
		if schema != nil {
			var source struct {
				Document       Document              `json:"document"`
				Representation *ClassificationSource `json:"representation"`
			}
			if err := json.Unmarshal(data, &source); err != nil {
				t.Fatal(err)
			}
			topic := "x"
			if source.Document.ID == "e" {
				topic = "y"
			}
			if source.Representation != nil && source.Representation.Text != "" {
				t.Fatal("representation duplicates source text")
			}
			answer, _ := json.Marshal(Assignment{source.Document.ID, topic})
			return string(answer), nil
		}
		var chunk struct {
			DocumentID string `json:"document_id"`
			Chunk      Chunk  `json:"chunk"`
		}
		if err := json.Unmarshal(data, &chunk); err != nil {
			t.Fatal(err)
		}
		if chunk.DocumentID != "" {
			return fmt.Sprintf("Chunk summary %s/%d", chunk.DocumentID, chunk.Chunk.Index), nil
		}
		var source struct {
			Subject   reductionSubject `json:"subject"`
			Summaries []Summary        `json:"summaries"`
			Document  Document         `json:"document"`
		}
		if err := json.Unmarshal(data, &source); err != nil {
			t.Fatal(err)
		}
		if source.Subject.Kind == "document" {
			for _, summary := range source.Summaries {
				if !strings.HasPrefix(summary.ID, "chunk:"+source.Subject.ID+":") && !strings.HasPrefix(summary.ID, "document-group:"+source.Subject.ID+":") {
					t.Fatalf("unrelated document input: %+v", source)
				}
			}
		} else if source.Subject.Kind == "topic" {
			for _, summary := range source.Summaries {
				if source.Subject.ID == "x" && summary.ID == "e" {
					t.Fatal("unrelated topic input")
				}
			}
		} else {
			// T1 compatibility lets the same fake compare the unchanged CPU side branch.
			var document Document
			_ = json.Unmarshal(data, &document)
			if document.ID != "" {
				return "T1 summary " + document.ID, nil
			}
			return "T1 combined summary", nil
		}
		return "Combined " + source.Subject.Kind + " " + source.Subject.ID, nil
	})
}

func TestT2MixedPipelineAndLocalJoins(t *testing.T) {
	config := DefaultWorkflowConfig()
	config.Topology = "T2"
	config.ChunkBytes = 80
	config.ClassificationBytes = 64
	calls := 0
	result, err := RunConfigured(context.Background(), t2Fixture(), t2Model(t, &calls), lexical.DefaultConfig(), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Topology != "T2" || result.WorkflowConfig != config || result.Report == "" {
		t.Fatal("missing T2 settings/report")
	}
	positions, descriptors := map[string]int{}, map[string]workflow.Descriptor{}
	inference := 0
	for i, node := range result.Execution {
		positions[node.ID] = i
		descriptors[node.ID] = node
		if node.Resource == workflow.Inference {
			inference++
		}
	}
	if inference != calls {
		t.Fatalf("calls=%d inference nodes=%d", calls, inference)
	}
	for _, node := range result.Execution {
		for _, dep := range node.DependsOn {
			if positions[dep] >= positions[node.ID] {
				t.Fatalf("dependency violation: %+v", node)
			}
		}
	}
	if positions["chunk:a:000001"] >= positions["classify:b"] {
		t.Fatal("classification stage barrier introduced")
	}
	group1 := "topic-group:x:level:001:group:000001"
	group2 := "topic-group:x:level:001:group:000002"
	if !reflect.DeepEqual(descriptors[group1].DependsOn, []string{"membership", "summarize:a", "summarize:b"}) {
		t.Fatalf("group 1: %+v", descriptors[group1])
	}
	if !reflect.DeepEqual(descriptors[group2].DependsOn, []string{"membership", "summarize:c", "summarize:d"}) {
		t.Fatal("group 2 has wrong inputs")
	}
	if !reflect.DeepEqual(descriptors["combine:x"].DependsOn, []string{"membership", group1, group2}) {
		t.Fatal("topic root does not join fixed groups")
	}
	if descriptors["combine:y"].Resource != workflow.Coordination || descriptors["combine:z"].Resource != workflow.Coordination {
		t.Fatal("singleton/empty topic called model")
	}
	if descriptors["summarize:d"].Resource != workflow.Coordination {
		t.Fatal("single chunk did not pass through")
	}
	for _, node := range result.Execution {
		if strings.HasPrefix(node.ID, "document-group:") && len(node.DependsOn) > config.GroupSize {
			t.Fatal("document fan-in exceeded")
		}
		if strings.HasPrefix(node.ID, "topic-group:") && len(node.DependsOn) > config.GroupSize+1 {
			t.Fatal("topic fan-in exceeded")
		}
	}
	t1Calls := 0
	t1, err := Run(context.Background(), t2Fixture(), t2Model(t, &t1Calls), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(t1.Lexical, result.Lexical) {
		t.Fatal("T2 changed full-source CPU analysis")
	}
	directory, err := Save(t.TempDir(), result)
	if err != nil || directory == "" {
		t.Fatalf("save=%s err=%v", directory, err)
	}
	// Artifacts must preserve the workload definition and complete expanded graph,
	// including chunk provenance and intermediate summaries for later comparisons.
	data, err := os.ReadFile(filepath.Join(directory, "results.json"))
	if err != nil {
		t.Fatal(err)
	}
	var restored Result
	if err := DecodeJSON(data, &restored); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(result, restored) {
		t.Fatal("T2 artifact lost configuration, plans, or task outputs")
	}
}

// Multiple topic levels must shrink and remain independent of completion order.
func TestT2DeepReductionAndSingletons(t *testing.T) {
	leaves := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}
	base := []task{}
	for _, id := range leaves {
		base = append(base, task{ID: id, Run: func(context.Context, inputs) (TaskOutput, error) { return TaskOutput{Summary: &Summary{id, id}}, nil }})
	}
	model := generatorFunc(func(context.Context, string, json.RawMessage) (string, error) { return "combined", nil })
	reductions := buildReductionTree("topic-group:x", "combine:x", leaves, reductionSubject{Kind: "topic", ID: "x"}, 2, nil, model)
	for _, node := range reductions {
		if len(node.DependsOn) > 2 {
			t.Fatal("fan-in exceeded")
		}
	}
	results, err := workflow.Execute(context.Background(), append(base, reductions...), nil)
	if err != nil || results["combine:x"].Summary.Text != "combined" {
		t.Fatalf("error=%v", err)
	}
	singleton := buildReductionTree("unused", "root", []string{"a"}, reductionSubject{Kind: "document", ID: "doc"}, 2, nil, model)
	if len(singleton) != 1 || singleton[0].Resource != workflow.Coordination {
		t.Fatal("singleton made extra model work")
	}
}

// Invalid plans fail before any requests; a chunk failure prevents final output.
func TestT2ValidationAndFailure(t *testing.T) {
	config := DefaultWorkflowConfig()
	config.Topology = "unknown"
	calls := 0
	model := t2Model(t, &calls)
	if _, err := RunConfigured(context.Background(), t2Fixture(), model, lexical.DefaultConfig(), config, nil); err == nil || calls != 0 {
		t.Fatal("unknown topology made calls")
	}
	config.Topology = "T2"
	config.GroupSize = 1
	if config.Validate() == nil {
		t.Fatal("nonshrinking grouping accepted")
	}
	config.GroupSize = 2
	config.ChunkBytes = 2
	if config.Validate() == nil {
		t.Fatal("unsafe UTF-8 cap accepted")
	}
	config.ChunkBytes = 80
	broken := generatorFunc(func(_ context.Context, _ string, schema json.RawMessage) (string, error) {
		if schema != nil {
			return `{"document_id":"a","topic_id":"x"}`, nil
		}
		return "", fmt.Errorf("chunk failed")
	})
	result, err := RunConfigured(context.Background(), t2Fixture(), broken, lexical.DefaultConfig(), config, nil)
	if err == nil || !strings.Contains(err.Error(), "chunk:a:000001") || result.Report != "" {
		t.Fatalf("error=%v", err)
	}
}
