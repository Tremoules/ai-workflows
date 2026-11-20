package runrecord_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/metrics"
	"ai_workflows/internal/runrecord"
)

// The initial manifest and unmeasured runs carry breakdown: null. A measured
// failure carries the views for whatever was observed before shutdown, with
// success milestones left null while their expected tasks are unpublished.
func TestBreakdownLifecycle(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		input, dataset := corpus(t)
		cfg := config(t, "T1", input, t.TempDir())
		cfg.Fixed.Instrumentation = "disabled"
		writer, err := runrecord.Create(runrecord.Manifest{Config: cfg})
		if err != nil {
			t.Fatal(err)
		}
		result, runError := analysis.RunConfigured(context.Background(), dataset, fakeModel(nil), cfg.Lexical, cfg.Workflow, nil)
		if err := writer.Finalize(result, metrics.Snapshot{}, runError, 0); err != nil {
			t.Fatal(err)
		}
		if record := loadRecord(t, writer.Directory); record.Metrics.Breakdown != nil {
			t.Fatal("unmeasured run has a breakdown")
		}
	})
	for _, failure := range []error{errors.New("model unavailable"), context.Canceled} {
		for _, executor := range []string{"sequential", "masterWorker"} {
			t.Run(executor+"/"+failure.Error(), func(t *testing.T) {
				input, dataset := corpus(t)
				cfg := config(t, "T2", input, t.TempDir())
				if executor != "sequential" {
					cfg.Workflow.Executor = executor
					cfg.Workflow.Workers = 2
				}
				writer, err := runrecord.Create(runrecord.Manifest{Config: cfg})
				if err != nil {
					t.Fatal(err)
				}
				if initial := loadRecord(t, writer.Directory); initial.Metrics.Breakdown != nil {
					t.Fatal("initial manifest has a breakdown")
				}
				r := metrics.New(nil)
				result, runError := analysis.RunConfigured(metrics.WithRecorder(context.Background(), r), dataset, fakeModel(failure), cfg.Lexical, cfg.Workflow, nil)
				if err := writer.Finalize(result, r.Snapshot(), runError, 0); !errors.Is(err, failure) {
					t.Fatalf("lost failure: %v", err)
				}
				record := loadRecord(t, writer.Directory)
				b, m := record.Metrics.Breakdown, record.Metrics
				if b == nil || b.Global.TimeToFailureNS == nil || *b.Global.TimeToFailureNS != *m.TimeToFailureNS || b.Global.WorkflowMakespanNS != nil {
					t.Fatalf("failure breakdown: %+v", b)
				}
				if b.CPULexical.LexicalReportReadyNS != nil || b.Global.TopicSummariesReadyNS != nil {
					t.Fatal("unpublished milestone reported as ready")
				}
				inference := b.Ollama.InferenceTasks.Total
				if inference.Failed+inference.Canceled == 0 || inference.RunNS.Samples < inference.Completed+1 {
					t.Fatalf("failed inference work missing: %+v", inference)
				}
				if b.Global.CanceledTasks != m.Canceled || b.Global.FailedTasks != m.Failed || b.Global.ValidatedAssignments != m.AssignmentCount {
					t.Fatal("global counts disagree with flat metrics")
				}
				prepare := b.CPULexical.Preparation[analysis.SpanLexicalPrepare]
				if prepare.ElapsedNS.Samples == 0 {
					t.Fatal("partial run lost preparation spans")
				}
			})
		}
	}
}

// The pilot and docs read these exact JSON paths; tag changes must be deliberate.
func TestBreakdownJSONPaths(t *testing.T) {
	data, err := json.Marshal(runrecord.BuildBreakdown(runrecord.Measurements{}))
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(data, &document); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		"version",
		"cpu_lexical.tasks.total.run_ns.p95_ns",
		"cpu_lexical.tasks.total.ready_to_dispatch_ns.samples",
		"cpu_lexical.tasks.total.dispatch_to_start_ns.sum_ns",
		"cpu_lexical.tasks.total.run_finish_to_terminal_ns.p50_ns",
		"cpu_lexical.tasks.by_family",
		"cpu_lexical.task_run_wall_sum_ns",
		"cpu_lexical.task_run_active_wall_ns",
		"cpu_lexical.first_task_start_ns",
		"cpu_lexical.last_task_run_finish_ns",
		"cpu_lexical.task_run_span_ns",
		"cpu_lexical.peak_concurrent_tasks",
		"cpu_lexical.source_lexical_ready_ns",
		"cpu_lexical.lexical_report_ready_ns",
		"cpu_lexical.preparation_detail",
		"ollama.inference_tasks.total.inference_capacity_wait_ns.sum_ns",
		"ollama.client.total.calls",
		"ollama.client.total.http_attempts",
		"ollama.client.total.local_rejections",
		"ollama.client.total.accepted_responses",
		"ollama.client.total.unsuccessful_attempts",
		"ollama.client.total.client_elapsed_ns.p95_ns",
		"ollama.client.total.http_elapsed_ns.p95_ns",
		"ollama.client.by_task_family",
		"ollama.client.http_intervals.active_wall_ns",
		"ollama.client.http_intervals.peak_concurrent",
		"ollama.client.http_intervals.span_ns",
		"ollama.backend",
		"global.workflow_makespan_ns",
		"global.time_to_failure_ns",
		"global.setup_ns",
		"global.artifact_save_ns",
		"global.workers_joined_ns",
		"global.topic_summaries_ready_ns",
		"global.compared_pairs",
		"global.validated_assignments",
		"global.cpu_task_active_wall_ns",
		"global.http_active_wall_ns",
	} {
		var node any = document
		for _, key := range strings.Split(path, ".") {
			object, ok := node.(map[string]any)
			if !ok {
				t.Fatalf("%s: %q is not an object", path, key)
			}
			if node, ok = object[key]; !ok {
				t.Fatalf("missing JSON path %s", path)
			}
		}
	}
	// With no observations, timings are null rather than zero.
	if cpu := document["cpu_lexical"].(map[string]any); cpu["task_run_active_wall_ns"] != nil || cpu["source_lexical_ready_ns"] != nil {
		t.Fatal("empty observations serialized as numbers")
	}
}
