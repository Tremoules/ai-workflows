package analysis_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
	"ai_workflows/internal/runrecord"
)

func measuredRun(t *testing.T, dataset analysis.Dataset, model analysis.Generator, config analysis.WorkflowConfig) (analysis.Result, metrics.Snapshot, *runrecord.Breakdown) {
	t.Helper()
	recorder := metrics.New(nil)
	result, err := analysis.RunConfigured(metrics.WithRecorder(context.Background(), recorder), dataset, model, lexical.DefaultConfig(), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := recorder.Snapshot()
	return result, snapshot, runrecord.BuildBreakdown(runrecord.Measurements{Snapshot: snapshot})
}

// Every executor and topology exposes the same three views. Metrics do not
// change domain outputs, preparation detail separates T2 planning, and the
// inference view follows resource labels rather than task ID prefixes.
func TestBreakdownAcrossExecutors(t *testing.T) {
	dataset := t2Fixture()
	for _, topology := range []string{"T1", "T2"} {
		for _, executor := range []string{"sequential", "masterWorker", "forkJoin", "mapReducer"} {
			t.Run(topology+"/"+executor, func(t *testing.T) {
				config := analysis.DefaultWorkflowConfig()
				config.Topology = topology
				config.Executor = executor
				config.ChunkBytes = 80
				config.ClassificationBytes = 64
				if executor != "sequential" {
					config.Workers = 4
					config.InferenceLimit = 2
				}
				plain, err := analysis.RunConfigured(context.Background(), dataset, parityModel(), lexical.DefaultConfig(), config, nil)
				if err != nil {
					t.Fatal(err)
				}
				measured, s, b := measuredRun(t, dataset, parityModel(), config)
				if !reflect.DeepEqual(plain.Tasks, measured.Tasks) || plain.Report != measured.Report {
					t.Fatal("metrics changed workflow outputs")
				}
				cpu := b.CPULexical
				if cpu.SourceLexicalReadyNS == nil || cpu.LexicalReportReadyNS == nil || *cpu.LexicalReportReadyNS < *cpu.SourceLexicalReadyNS || *cpu.LexicalReportReadyNS > *s.WorkflowMakespanNS {
					t.Fatalf("milestones: %+v", cpu)
				}
				if *cpu.TaskRunWallSumNS != s.RunNSByResource["cpu"] || *cpu.TaskRunActiveWallNS > *cpu.TaskRunWallSumNS || *cpu.TaskRunSpanNS < *cpu.TaskRunActiveWallNS {
					t.Fatalf("CPU sums: %+v", cpu)
				}
				// Tiny CPU tasks can measure as zero-length intervals on coarse
				// clocks (Windows), which the overlap sweep skips, so 0 is valid.
				if executor == "sequential" && cpu.PeakConcurrentTasks > 1 {
					t.Fatalf("sequential CPU tasks overlapped: peak=%d", cpu.PeakConcurrentTasks)
				}
				if (executor == "sequential") != (cpu.Tasks.Total.ReadyToDispatchNS.Samples == 0) {
					t.Fatal("dispatch latency availability does not match executor")
				}
				prepare, plan := cpu.Preparation[analysis.SpanLexicalPrepare], cpu.Preparation[analysis.SpanDocumentPlan]
				if prepare.ElapsedNS.Samples != len(dataset.Documents) || prepare.ByStatus["completed"] != len(dataset.Documents) {
					t.Fatalf("lexical_prepare spans: %+v", prepare)
				}
				if wantPlan := map[string]int{"T1": 0, "T2": len(dataset.Documents)}[topology]; plan.ElapsedNS.Samples != wantPlan {
					t.Fatalf("t2_document_plan spans: %+v", plan)
				}
				resources := map[string]int{}
				localReductions := 0
				for _, task := range s.Tasks {
					resources[task.Resource]++
					if task.Resource == "coordination" && (strings.HasPrefix(task.ID, "document-group:") || strings.HasPrefix(task.ID, "summarize:") || strings.HasPrefix(task.ID, "combine:")) {
						localReductions++
					}
				}
				if b.Ollama.InferenceTasks.Total.Registered != resources["inference"] || cpu.Tasks.Total.Registered != resources["cpu"] {
					t.Fatalf("view membership %v: inference=%d cpu=%d", resources, b.Ollama.InferenceTasks.Total.Registered, cpu.Tasks.Total.Registered)
				}
				if topology == "T2" && localReductions == 0 {
					t.Fatal("fixture has no local T2 reductions to exclude")
				}
				if b.Ollama.InferenceTasks.Total.CapacityWaitNS == nil || cpu.Tasks.Total.CapacityWaitNS != nil {
					t.Fatal("capacity wait belongs only to the inference view")
				}
				if b.Global.RegisteredTasks != s.Registered || b.Global.CompletedTasks != s.Registered || b.Ollama.Client.Total.Calls != 0 || b.Ollama.Client.HTTP.ActiveWallNS != nil {
					t.Fatalf("global/client view: %+v %+v", b.Global, b.Ollama.Client)
				}
			})
		}
	}
}

// With one document there are no pair batches, so overlap is ready at once.
// Source lexical readiness must still wait for every initial CPU task.
func TestSourceLexicalWaitsForEveryInitialCPUTask(t *testing.T) {
	dataset := analysis.Dataset{Documents: []analysis.Document{{ID: "a", Text: "Solar panels harvest sunlight."}}, Topics: fixture().Topics[:1]}
	config := analysis.DefaultWorkflowConfig()
	config.Executor = "masterWorker"
	config.Workers = 4
	_, s, b := measuredRun(t, dataset, parityModel(), config)
	var latest int64
	expected := map[string]bool{"prepare:a": true, "corpus": true, "vector:a": true, "overlap": true}
	for _, task := range s.Tasks {
		if expected[task.ID] {
			delete(expected, task.ID)
			latest = max(latest, *task.FinishedNS)
		}
		if strings.HasPrefix(task.ID, "pairs:") {
			t.Fatal("one-document fixture produced pair batches")
		}
	}
	if len(expected) != 0 || b.CPULexical.SourceLexicalReadyNS == nil || *b.CPULexical.SourceLexicalReadyNS != latest {
		t.Fatalf("source lexical readiness %v, want %d (missing %v)", b.CPULexical.SourceLexicalReadyNS, latest, expected)
	}
}

// Source lexical work can finish while classification is still running; the
// lexical report then waits for membership and per-topic terms.
func TestLexicalReportWaitsForMembership(t *testing.T) {
	slow := generatorFunc(func(ctx context.Context, prompt string, schema json.RawMessage) (string, error) {
		if schema != nil {
			time.Sleep(20 * time.Millisecond)
		}
		return parityModel().Generate(ctx, prompt, schema)
	})
	config := analysis.DefaultWorkflowConfig()
	config.Executor = "masterWorker"
	config.Workers = 4
	config.InferenceLimit = 1
	_, s, b := measuredRun(t, t2Fixture(), slow, config)
	var membership int64
	for _, task := range s.Tasks {
		if task.ID == "membership" {
			membership = *task.FinishedNS
		}
	}
	source, report := b.CPULexical.SourceLexicalReadyNS, b.CPULexical.LexicalReportReadyNS
	if source == nil || report == nil || *source >= membership || *report < membership {
		t.Fatalf("source=%v membership=%d report=%v", source, membership, report)
	}
}
