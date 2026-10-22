package analysis_test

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

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/workflow"
)

// Planning must preserve every source byte, even around multibyte characters and
// whitespace boundaries. Classification sampling is bounded and fully recorded.
func TestT2PlanningAndClassificationRepresentation(t *testing.T) {
	config := analysis.DefaultWorkflowConfig()
	config.Topology = "T2"
	config.ChunkBytes = 40
	config.ClassificationBytes = 64
	text := strings.TrimSpace(strings.Repeat("Solar café 🌞 panels harvest light.\n", 12))
	plan, err := documentPlan(t, text, config)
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
	shortPlan, err := documentPlan(t, "Short source.", config)
	if err != nil {
		t.Fatal(err)
	}
	short := shortPlan.Classification
	if short.Method != "full" || short.Text != "Short source." {
		t.Fatal("unnecessary sampling")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := analysis.RunConfigured(ctx, fixture(), fakeModel(t, new(int)), lexical.DefaultConfig(), config, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// Uneven chunk counts and four documents in one topic exercise document reduction,
// intermediate topic groups, singleton pass-through, and an empty topic together.
func t2Fixture() analysis.Dataset {
	documents := []analysis.Document{}
	for i, count := range []int{8, 3, 5, 2, 3} {
		text := strings.Repeat("Solar panels harvest sunlight. ", count)
		if i == 4 {
			text = strings.Repeat("Network packets deliver messages. ", count)
		}
		documents = append(documents, analysis.Document{ID: string(rune('a' + i)), Text: text})
	}
	return analysis.Dataset{Documents: documents, Topics: fixture().Topics}
}

// t2Model checks that classification sees its explicit representation and that
// each reduction request contains only summaries from its own document/topic.
func t2Model(t *testing.T, calls *int) analysis.Generator {
	return generatorFunc(func(_ context.Context, prompt string, schema json.RawMessage) (string, error) {
		*calls++
		data := sourceData(t, prompt)
		if schema != nil {
			var source struct {
				Document       analysis.Document              `json:"document"`
				Representation *analysis.ClassificationSource `json:"representation"`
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
			answer, _ := json.Marshal(analysis.Assignment{DocumentID: source.Document.ID, TopicID: topic})
			return string(answer), nil
		}
		var chunk struct {
			DocumentID string         `json:"document_id"`
			Chunk      analysis.Chunk `json:"chunk"`
		}
		if err := json.Unmarshal(data, &chunk); err != nil {
			t.Fatal(err)
		}
		if chunk.DocumentID != "" {
			return fmt.Sprintf("Chunk summary %s/%d", chunk.DocumentID, chunk.Chunk.Index), nil
		}
		var source struct {
			Subject   reductionSource    `json:"subject"`
			Summaries []analysis.Summary `json:"summaries"`
			Document  analysis.Document  `json:"document"`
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
			var document analysis.Document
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
	config := analysis.DefaultWorkflowConfig()
	config.Topology = "T2"
	config.ChunkBytes = 80
	config.ClassificationBytes = 64
	calls := 0
	result, err := analysis.RunConfigured(context.Background(), t2Fixture(), t2Model(t, &calls), lexical.DefaultConfig(), config, nil)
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
	t1, err := analysis.Run(context.Background(), t2Fixture(), t2Model(t, &t1Calls), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(t1.Lexical, result.Lexical) {
		t.Fatal("T2 changed full-source CPU analysis")
	}
	directory, err := analysis.Save(t.TempDir(), result)
	if err != nil || directory == "" {
		t.Fatalf("save=%s err=%v", directory, err)
	}
	// Artifacts must preserve the workload definition and complete expanded graph,
	// including chunk provenance and intermediate summaries for later comparisons.
	data, err := os.ReadFile(filepath.Join(directory, "results.json"))
	if err != nil {
		t.Fatal(err)
	}
	var restored analysis.Result
	if err := analysis.DecodeJSON(data, &restored); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(result, restored) {
		t.Fatal("T2 artifact lost configuration, plans, or task outputs")
	}
}

// Multiple topic levels must shrink with bounded fan-in and Go-only singletons.
// Inspect the public workflow graph rather than private tree-building helpers.
func TestT2DeepReductionAndSingletons(t *testing.T) {
	config := analysis.DefaultWorkflowConfig()
	config.Topology = "T2"
	dataset := analysis.Dataset{Topics: fixture().Topics}
	for i := 0; i < 9; i++ {
		dataset.Documents = append(dataset.Documents, analysis.Document{ID: fmt.Sprintf("d%02d", i), Text: "Solar panels harvest sunlight."})
	}
	calls := 0
	result, err := analysis.RunConfigured(context.Background(), dataset, t2Model(t, &calls), lexical.DefaultConfig(), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	levels, singletonGroups := map[string]bool{}, 0
	for _, node := range result.Execution {
		if strings.HasPrefix(node.ID, "topic-group:x:") {
			if len(node.DependsOn) > config.GroupSize+1 {
				t.Fatal("topic fan-in exceeded")
			}
			levels[strings.Split(node.ID, ":")[3]] = true
			if len(node.DependsOn) == 2 {
				singletonGroups++
				if node.Resource != workflow.Coordination || result.Tasks[node.ID].Summary.Text != result.Tasks[node.DependsOn[1]].Summary.Text {
					t.Fatal("singleton group did not pass through")
				}
			}
		}
		if strings.HasPrefix(node.ID, "summarize:") {
			if node.Resource != workflow.Coordination || len(node.DependsOn) != 1 || result.Tasks[node.ID].Summary.Text != result.Tasks[node.DependsOn[0]].Summary.Text {
				t.Fatal("single chunk did not pass through")
			}
		}
		if node.ID == "combine:x" && len(node.DependsOn) != 3 {
			t.Fatal("topic root must join two groups and membership")
		}
	}
	if len(levels) != 3 || singletonGroups != 3 || result.Tasks["combine:x"].Summary.Text == "" {
		t.Fatalf("levels=%v singleton groups=%d", levels, singletonGroups)
	}
}

// documentPlan observes scheduled preparation through public workflow results.
func documentPlan(t *testing.T, text string, config analysis.WorkflowConfig) (analysis.DocumentPlan, error) {
	t.Helper()
	data := analysis.Dataset{Documents: []analysis.Document{{ID: "a", Text: text}}, Topics: fixture().Topics}
	calls := 0
	result, err := analysis.RunConfigured(context.Background(), data, t2Model(t, &calls), lexical.DefaultConfig(), config, nil)
	if err != nil {
		return analysis.DocumentPlan{}, err
	}
	return *result.Tasks["prepare:a"].Plan, nil
}

// reductionSource mirrors the inference input contract inspected by the fake.
type reductionSource struct {
	Kind  string          `json:"kind"`
	ID    string          `json:"id"`
	Topic *analysis.Topic `json:"topic,omitempty"`
}

// Invalid plans fail before any requests; a chunk failure prevents final output.
func TestT2ValidationAndFailure(t *testing.T) {
	config := analysis.DefaultWorkflowConfig()
	config.Topology = "unknown"
	calls := 0
	model := t2Model(t, &calls)
	if _, err := analysis.RunConfigured(context.Background(), t2Fixture(), model, lexical.DefaultConfig(), config, nil); err == nil || calls != 0 {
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
	result, err := analysis.RunConfigured(context.Background(), t2Fixture(), broken, lexical.DefaultConfig(), config, nil)
	if err == nil || !strings.Contains(err.Error(), "chunk:a:000001") || result.Report != "" {
		t.Fatalf("error=%v", err)
	}
}
