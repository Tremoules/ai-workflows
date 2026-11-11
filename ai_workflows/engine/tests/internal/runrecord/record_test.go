package runrecord_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
	"ai_workflows/internal/runrecord"
)

type generator func(context.Context, string, json.RawMessage) (string, error)

func (g generator) Generate(ctx context.Context, prompt string, schema json.RawMessage) (string, error) {
	return g(ctx, prompt, schema)
}

// Two input files exercise original vs normalized identity without consulting an
// answer key. Both are routed to one topic, leaving an explicit empty topic.
func corpus(t *testing.T) (string, analysis.Dataset) {
	t.Helper()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "documents"), 0755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"topics.json":     `{"topics":[{"id":"x","name":"Energy","description":"Renewables"},{"id":"empty","name":"Empty","description":"Unused"}]}`,
		"documents/a.txt": "\ufeffSolar panels harvest sunlight.\r\n" + strings.Repeat("Wind supplies electricity. ", 10),
		"documents/b.txt": strings.Repeat("Solar electricity needs storage. ", 8),
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	dataset, err := analysis.Load(root)
	if err != nil {
		t.Fatal(err)
	}
	return root, dataset
}

func fakeModel(failure error) generator {
	return func(_ context.Context, prompt string, schema json.RawMessage) (string, error) {
		if schema != nil {
			_, data, _ := strings.Cut(prompt, "\nSOURCE_JSON:\n")
			var source struct {
				Document analysis.Document `json:"document"`
			}
			if err := json.Unmarshal([]byte(data), &source); err != nil {
				return "", err
			}
			answer, err := json.Marshal(analysis.Assignment{DocumentID: source.Document.ID, TopicID: "x"})
			return string(answer), err
		}
		if failure != nil {
			return "", failure
		}
		return "A complete fake summary.", nil
	}
}

func config(t *testing.T, topology, input, output string) runrecord.Config {
	t.Helper()
	workflow := analysis.DefaultWorkflowConfig()
	workflow.Topology = topology
	workflow.ChunkBytes = 80
	workflow.ClassificationBytes = 64
	lex := lexical.DefaultConfig()
	lex.TopTerms = 5
	cfg, err := runrecord.Resolve(workflow, lex, analysis.InferenceSettings{URL: "http://localhost:11434", Model: "fake", Context: 8192, MaxTokens: 1024, Timeout: "1m0s"}, input, output, []string{"-topology", topology}, true)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func loadRecord(t *testing.T, directory string) runrecord.Manifest {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(directory, "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	var record runrecord.Manifest
	if err := analysis.DecodeJSON(data, &record); err != nil {
		t.Fatal(err)
	}
	return record
}

// Every successful run has one folder and an identical resolved configuration in
// manifest and detailed domain outputs, independent of topology decomposition.
func TestSuccessfulT1AndT2Records(t *testing.T) {
	for _, topology := range []string{"T1", "T2"} {
		t.Run(topology, func(t *testing.T) {
			input, dataset := corpus(t)
			cfg := config(t, topology, input, t.TempDir())
			r := metrics.New(nil)
			writer, err := runrecord.Create(runrecord.Manifest{Identity: runrecord.Identity{StartedAt: time.Now().UTC()}, Config: cfg, Inputs: runrecord.Fingerprint(dataset), Metrics: runrecord.Measurements{Snapshot: r.Snapshot()}})
			if err != nil {
				t.Fatal(err)
			}
			initial := loadRecord(t, writer.Directory)
			if initial.SchemaVersion != 1 || initial.Outcome.Workflow != "running" || initial.Identity.FinishedAt != nil || initial.Artifacts.Results != nil {
				t.Fatal("invalid initial manifest")
			}
			result, workflowError := analysis.RunConfigured(metrics.WithRecorder(context.Background(), r), dataset, fakeModel(nil), cfg.Lexical, cfg.Workflow, nil)
			if err := writer.Finalize(result, r.Snapshot(), workflowError, 17*time.Nanosecond); err != nil {
				t.Fatal(err)
			}
			record := loadRecord(t, writer.Directory)
			if record.Outcome.Workflow != "success" || record.Outcome.Persistence != "complete" || record.Outcome.Quality != "not_evaluated" || record.Identity.Purpose != "development" || record.Identity.FinishedAt == nil {
				t.Fatalf("outcome: %+v", record)
			}
			if record.Metrics.WorkflowMakespanNS == nil || record.Metrics.TimeToFailureNS != nil || record.Metrics.SetupNS == nil || *record.Metrics.SetupNS != 17 || record.Metrics.ArtifactSaveNS == nil || record.Metrics.Registered != len(result.Tasks) || record.Metrics.Completed != len(result.Tasks) {
				t.Fatal("missing/incorrect metrics")
			}
			if record.Metrics.ComparedPairs == nil || *record.Metrics.ComparedPairs != 1 || record.Metrics.AssignmentCount != 2 || record.Metrics.TopicSummariesReadyNS == nil {
				t.Fatal("workload metrics missing")
			}
			if record.Config.Fixed.Residency != "uncontrolled" || record.Config.Fixed.Temperature != 0 || record.Config.Fixed.Stream || record.Config.Fixed.Retries != 0 || record.Config.T2ParametersApplicable != (topology == "T2") {
				t.Fatal("implicit settings lost")
			}
			if !filepath.IsAbs(record.Config.Dataset) || !filepath.IsAbs(record.Config.Output) || !reflect.DeepEqual(record.Config, cfg) {
				t.Fatal("resolved snapshot changed")
			}
			data, err := os.ReadFile(filepath.Join(writer.Directory, "results.json"))
			if err != nil {
				t.Fatal(err)
			}
			var saved analysis.Result
			if err := analysis.DecodeJSON(data, &saved); err != nil {
				t.Fatal(err)
			}
			if saved.WorkflowConfig != record.Config.Workflow || saved.LexicalConfig != record.Config.Lexical || *saved.Inference != record.Config.Inference {
				t.Fatal("artifact configuration diverged")
			}
			if _, err := os.Stat(filepath.Join(writer.Directory, "report.md")); err != nil {
				t.Fatal(err)
			}
			if err := writer.Finalize(result, r.Snapshot(), nil, 0); err == nil {
				t.Fatal("finalized twice")
			}
		})
	}
}

func TestFailureAndCancellationRecords(t *testing.T) {
	for _, failure := range []error{errors.New("model unavailable"), context.Canceled, context.DeadlineExceeded} {
		t.Run(failure.Error(), func(t *testing.T) {
			input, dataset := corpus(t)
			cfg := config(t, "T2", input, t.TempDir())
			r := metrics.New(nil)
			writer, err := runrecord.Create(runrecord.Manifest{Config: cfg})
			if err != nil {
				t.Fatal(err)
			}
			result, runError := analysis.RunConfigured(metrics.WithRecorder(context.Background(), r), dataset, fakeModel(failure), cfg.Lexical, cfg.Workflow, nil)
			err = writer.Finalize(result, r.Snapshot(), runError, 0)
			if !errors.Is(err, failure) {
				t.Fatal("lost failure cause")
			}
			record := loadRecord(t, writer.Directory)
			want := "failed"
			if errors.Is(failure, context.Canceled) {
				want = "canceled"
			}
			if record.Outcome.Workflow != want || record.Outcome.Persistence != "complete" || record.Metrics.WorkflowMakespanNS != nil || record.Metrics.TimeToFailureNS == nil || record.Metrics.FailedTask == nil || record.Metrics.AssignmentCount != 1 {
				t.Fatalf("failure record: %+v", record)
			}
			for _, name := range []string{"results.json", "report.md"} {
				if _, err := os.Stat(filepath.Join(writer.Directory, name)); !os.IsNotExist(err) {
					t.Fatal("failed workflow published domain artifacts")
				}
			}
		})
	}
}

// Windows rename-over-file behavior is covered by every finalization above.
// These cases also exercise partial domain persistence and final-manifest failure.
func TestPersistenceFailures(t *testing.T) {
	for _, block := range []string{"report", "manifest", "config"} {
		t.Run(block, func(t *testing.T) {
			input, dataset := corpus(t)
			cfg := config(t, "T1", input, t.TempDir())
			r := metrics.New(nil)
			writer, err := runrecord.Create(runrecord.Manifest{Config: cfg})
			if err != nil {
				t.Fatal(err)
			}
			result, runError := analysis.RunConfigured(metrics.WithRecorder(context.Background(), r), dataset, fakeModel(nil), cfg.Lexical, cfg.Workflow, nil)
			if runError != nil {
				t.Fatal(runError)
			}
			switch block {
			case "report":
				if err := os.Mkdir(filepath.Join(writer.Directory, "report.md"), 0755); err != nil {
					t.Fatal(err)
				}
			case "manifest":
				if err := os.Rename(filepath.Join(writer.Directory, "run.json"), filepath.Join(writer.Directory, "running-backup.json")); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(filepath.Join(writer.Directory, "run.json"), 0755); err != nil {
					t.Fatal(err)
				}
			case "config":
				result.WorkflowConfig.GroupSize++
			}
			if err := writer.Finalize(result, r.Snapshot(), nil, 0); err == nil {
				t.Fatal("persistence failure hidden")
			}
			if block != "manifest" {
				record := loadRecord(t, writer.Directory)
				if record.Outcome.Workflow != "success" || record.Outcome.Persistence != "failed" || record.Outcome.PersistenceError == nil {
					t.Fatal("persistence failure conflated with workflow")
				}
				if block == "report" && (record.Artifacts.Results == nil || record.Artifacts.Report != nil) {
					t.Fatal("partial artifact availability wrong")
				}
			} else {
				data, err := os.ReadFile(filepath.Join(writer.Directory, "running-backup.json"))
				if err != nil {
					t.Fatal(err)
				}
				var initial runrecord.Manifest
				if err := json.Unmarshal(data, &initial); err != nil {
					t.Fatal(err)
				}
				if initial.Outcome.Workflow != "running" {
					t.Fatal("initial record was misreported as finalized")
				}
			}
		})
	}
}

func TestInputIdentity(t *testing.T) {
	input, dataset := corpus(t)
	first := runrecord.Fingerprint(dataset)
	if first.CorpusSHA256 == nil || first.SourceBytes == nil || first.TopicsSHA256 == nil || len(first.Files) != 2 {
		t.Fatal("original provenance missing")
	}
	dataset.Documents[0], dataset.Documents[1] = dataset.Documents[1], dataset.Documents[0]
	if !reflect.DeepEqual(first, runrecord.Fingerprint(dataset)) {
		t.Fatal("slice order changed corpus identity")
	}
	path := filepath.Join(input, "documents/a.txt")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := lexical.NormalizeText(string(data))
	if err := os.WriteFile(path, []byte(text), 0644); err != nil {
		t.Fatal(err)
	}
	changed, err := analysis.Load(input)
	if err != nil {
		t.Fatal(err)
	}
	second := runrecord.Fingerprint(changed)
	if *first.CorpusSHA256 == *second.CorpusSHA256 || first.NormalizedCorpusSHA256 != second.NormalizedCorpusSHA256 {
		t.Fatal("raw and normalized identity conflated")
	}
	changed.Topics[0], changed.Topics[1] = changed.Topics[1], changed.Topics[0]
	if second.NormalizedCorpusSHA256 == runrecord.Fingerprint(changed).NormalizedCorpusSHA256 {
		t.Fatal("topic order omitted")
	}
	programmatic := runrecord.Fingerprint(analysis.Dataset{Documents: dataset.Documents, Topics: dataset.Topics})
	if programmatic.CorpusSHA256 != nil || programmatic.SourceBytes != nil || programmatic.NormalizedCorpusSHA256 == "" {
		t.Fatal("invented original file provenance")
	}
}
