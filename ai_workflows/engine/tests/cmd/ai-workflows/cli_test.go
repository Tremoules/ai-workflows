package main_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/runrecord"
)

// Run the real CLI against a controlled HTTP backend. This checks the complete
// wiring: resolved defaults/overrides, one run directory, request correlation,
// domain-vs-transport failures, and the three-file success contract.
func TestCLIRecords(t *testing.T) {
	module, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	// A subprocess build is invisible to Go's test-result cache. Read the CLI
	// sources here so changes to main invalidate this integration test as well.
	cliDirectory := filepath.Join(module, "cmd", "ai-workflows")
	entries, err := os.ReadDir(cliDirectory)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".go") {
			if _, err := os.ReadFile(filepath.Join(cliDirectory, entry.Name())); err != nil {
				t.Fatal(err)
			}
		}
	}
	suffix := ""
	if runtime.GOOS == "windows" {
		suffix = ".exe"
	}
	binary := filepath.Join(t.TempDir(), "ai-workflows"+suffix)
	goTool := filepath.Join(runtime.GOROOT(), "bin", "go"+suffix)
	build := exec.Command(goTool, "build", "-o", binary, "./cmd/ai-workflows")
	build.Dir = module
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, output)
	}
	for _, mode := range []string{"default", "metrics-false", "T1", "T2", "pool-T1", "pool-T2", "fork-T1", "fork-T2", "fork-critical-T1", "fork-critical-T2", "map-T1", "map-T2", "map-critical-T1", "map-critical-T2", "pool-critical-T1", "pool-critical-T2", "pool-think-T1", "http-failure", "invalid-classification", "local-budget"} {
		t.Run(mode, func(t *testing.T) {
			input := t.TempDir()
			output := t.TempDir()
			if err := os.Mkdir(filepath.Join(input, "documents"), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(input, "topics.json"), []byte(`{"topics":[{"id":"x","name":"Energy","description":"Renewables"}]}`), 0644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(input, "documents", "a.txt"), []byte(strings.Repeat("Solar panels supply electricity. ", 12)), 0644); err != nil {
				t.Fatal(err)
			}
			var thinkFields []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					switch r.URL.Path {
					case "/api/version":
						_, _ = w.Write([]byte(`{"version":"fake-version"}`))
					case "/api/tags":
						_, _ = w.Write([]byte(`{"models":[{"name":"fake:latest","digest":"fake-digest"}]}`))
					case "/api/ps":
						_, _ = w.Write([]byte(`{"models":[]}`))
					default:
						w.WriteHeader(404)
					}
					return
				}
				if mode == "http-failure" {
					w.WriteHeader(503)
					_, _ = w.Write([]byte("unavailable"))
					return
				}
				var request struct {
					Format json.RawMessage `json:"format"`
					Think  json.RawMessage `json:"think"`
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					w.WriteHeader(400)
					return
				}
				thinkFields = append(thinkFields, string(request.Think))
				answer := "Complete summary."
				if len(request.Format) > 0 {
					answer = `{"document_id":"a","topic_id":"x"}`
					if mode == "invalid-classification" {
						answer = `{"document_id":"a","topic_id":"wrong"}`
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"response": answer, "done": true, "total_duration": 100, "load_duration": 0, "prompt_eval_count": 20, "eval_count": 4})
			}))
			defer server.Close()
			topology := "T1"
			if strings.HasSuffix(mode, "-T2") || mode == "T2" || mode == "pool-T2" || mode == "fork-T2" || mode == "fork-critical-T2" || mode == "pool-critical-T2" {
				topology = "T2"
			}
			args := []string{"-executor", "sequential", "-topology", topology, "-dataset", input, "-output", output, "-ollama-url", server.URL, "-model", "fake", "-chunk-bytes", "80", "-classification-bytes", "64", "-top-terms", "7"}
			if strings.HasPrefix(mode, "pool-") {
				args = append(args, "-executor", "masterWorker", "-workers", "4", "-inference-limit", "2")
			}
			if strings.Contains(mode, "critical") {
				args = append(args, "-policy", "criticalPath", "-cost-profile", filepath.Join(module, "..", "data", "costs", "development.json"))
			}
			if strings.HasPrefix(mode, "fork-") {
				args = append(args, "-executor", "forkJoin", "-workers", "4", "-inference-limit", "2")
			}
			if strings.HasPrefix(mode, "map-") {
				args = append(args, "-executor", "mapReducer", "-workers", "4", "-inference-limit", "2")
			}
			if strings.Contains(mode, "think") {
				args = append(args, "-think", "false")
			}
			if mode == "local-budget" {
				args = append(args, "-context", "1024", "-max-tokens", "128")
			}
			measured := mode != "default" && mode != "metrics-false"
			if measured {
				args = append(args, "-metrics")
			} else if mode == "metrics-false" {
				args = append(args, "-metrics=false")
			}
			command := exec.Command(binary, args...)
			command.Dir = module
			console, runError := command.CombinedOutput()
			success := !measured || strings.HasPrefix(mode, "map-") || strings.HasPrefix(mode, "fork-") || mode == "T1" || strings.HasSuffix(mode, "-T2") || mode == "T2" || strings.HasPrefix(mode, "pool-")
			if (runError == nil) != success {
				t.Fatalf("CLI status %v\n%s", runError, console)
			}
			hasProgress := false
			for _, line := range strings.Split(string(console), "\n") {
				if strings.HasPrefix(line, "Running ") {
					hasProgress = true
					break
				}
			}
			if hasProgress == measured {
				t.Fatalf("live task output = %t with -metrics=%t\n%s", hasProgress, measured, console)
			}
			folders, err := filepath.Glob(filepath.Join(output, "run-*"))
			if err != nil || len(folders) != 1 {
				t.Fatalf("run directories: %v %v", folders, err)
			}
			data, err := os.ReadFile(filepath.Join(folders[0], "run.json"))
			if err != nil {
				t.Fatal(err)
			}
			var record runrecord.Manifest
			if err := analysis.DecodeJSON(data, &record); err != nil {
				t.Fatal(err)
			}
			if !measured {
				if record.Config.Fixed.Instrumentation != "disabled" || record.Config.Fixed.Progress != "per-task-stdout" {
					t.Fatal("unmeasured run modes were not recorded")
				}
				m := record.Metrics
				if m.SetupNS != nil || m.WorkflowMakespanNS != nil || m.TimeToFailureNS != nil || m.ArtifactSaveNS != nil || len(m.Tasks) != 0 || len(m.Requests) != 0 || m.Breakdown != nil || len(m.Spans) != 0 {
					t.Fatal("unmeasured run recorded timing or trace data")
				}
				if record.Outcome.Workflow != "success" || record.Outcome.Persistence != "complete" || record.Artifacts.Results == nil || record.Artifacts.Report == nil {
					t.Fatal("unmeasured run did not save its artifacts")
				}
				return
			}
			if record.Config.Fixed.Instrumentation != "task-and-request-wall-events-v2" || record.Config.Fixed.Progress != "disabled" || record.Metrics.SetupNS == nil {
				t.Fatal("measured run modes or setup timing were not recorded")
			}
			if record.Config.Workflow.Topology != topology || (record.Config.Workflow.Executor != "mapReducer" && record.Config.Workflow.Executor != "sequential" && record.Config.Workflow.Executor != "masterWorker" && record.Config.Workflow.Executor != "forkJoin") || record.Config.Lexical.TopTerms != 7 || record.Config.Inference.Model != "fake" || record.Config.Fixed.Temperature != 0 || record.Backend.Digest == nil || *record.Backend.Digest != "fake-digest" {
				t.Fatal("CLI snapshot lost defaults, overrides, or metadata")
			}
			if record.Metrics.ArtifactSaveNS != nil && !success {
				t.Fatal("failed CLI saved domain artifacts")
			}
			// -think is sent exactly as given and omitted when unset.
			wantThink := ""
			if strings.Contains(mode, "think") {
				wantThink = "false"
				if record.Config.Inference.Think == nil || *record.Config.Inference.Think {
					t.Fatal("-think false was not recorded")
				}
			} else if record.Config.Inference.Think != nil {
				t.Fatal("unset -think was recorded as a value")
			}
			for _, field := range thinkFields {
				if field != wantThink {
					t.Fatalf("request think field = %q, want %q", field, wantThink)
				}
			}
			if strings.HasPrefix(mode, "pool-") {
				if record.Config.Workers != 4 || record.Config.InferenceLimit == nil || *record.Config.InferenceLimit != 2 || record.Config.SchedulerPolicy == nil {
					t.Fatal("pool configuration was not recorded")
				}
				for _, task := range record.Metrics.Tasks {
					if task.ReadyNS == nil || task.DispatchedNS == nil || task.WorkerID == nil || *task.WorkerID < 1 || *task.WorkerID > 4 {
						t.Fatalf("missing pool observations: %+v", task)
					}
				}
			}
			expectedPolicy := "critical-path-conservative-tails-v1"
			if strings.HasPrefix(mode, "fork-") {
				expectedPolicy = "fifo-static-regions-v1"
				if strings.Contains(mode, "critical") {
					expectedPolicy = "critical-path-static-regions-conservative-tails-v1"
				}
			}
			if strings.HasPrefix(mode, "map-") {
				expectedPolicy = "fifo-map-reduce-stages-v1"
				if strings.Contains(mode, "critical") {
					expectedPolicy = "critical-path-map-reduce-stages-conservative-tails-v1"
				}
			}
			if strings.Contains(mode, "critical") {
				if record.Config.Workflow.CostProfile.SHA256 == "" || len(record.Metrics.RankUpdates) == 0 || *record.Config.SchedulerPolicy != expectedPolicy {
					t.Fatal("missing critical-path audit/config")
				}
				if len(record.Metrics.RankUpdates[0].FutureTails) == 0 || len(record.Metrics.RankUpdates[len(record.Metrics.RankUpdates)-1].FutureTails) != 0 {
					t.Fatal("routing forecasts did not transition to actual graph")
				}
			}
			if strings.HasPrefix(mode, "fork-") {
				if record.Metrics.WorkersJoinedNS == nil || len(record.Metrics.Regions) != 4 || record.Config.Fixed.TimingBoundary != "workflow-joined-v2" || *record.Config.SchedulerPolicy != expectedPolicy {
					t.Fatal("missing fork/join configuration or lifecycle")
				}
				for i, event := range record.Metrics.Regions {
					if event.Status != "completed" || event.FinishedNS == nil {
						t.Fatal("unjoined region")
					}
					if i > 0 && *record.Metrics.Regions[i-1].FinishedNS > event.StartedNS {
						t.Fatal("overlapping regions")
					}
				}
				for _, task := range record.Metrics.Tasks {
					if task.RegionID == nil || task.PartitionID == nil || task.WorkerID == nil || *task.PartitionID != *task.WorkerID {
						t.Fatal("work migrated between partitions")
					}
				}
			}
			if strings.HasPrefix(mode, "map-") {
				if record.Config.Fixed.StagePlan != "keyed-bulk-stages-v1" || *record.Config.SchedulerPolicy != expectedPolicy || len(record.Metrics.Shuffles) != 1 || len(record.Metrics.Stages) < 6 || record.Metrics.WorkersJoinedNS == nil {
					t.Fatal("missing map-reduce identity or stage/shuffle observations")
				}
				for i, event := range record.Metrics.Stages {
					if event.Status != "completed" || event.FinishedNS == nil {
						t.Fatal("incomplete stage")
					}
					if i > 0 && *record.Metrics.Stages[i-1].FinishedNS > event.StartedNS {
						t.Fatal("stage barrier bypassed")
					}
				}
				for _, task := range record.Metrics.Tasks {
					if task.StageID == nil || task.MapReduceKey == nil || task.PartitionID != nil || task.RegionID != nil {
						t.Fatal("invalid map-reduce task observations")
					}
				}
			}
			if success {
				if record.Outcome.Workflow != "success" || record.Outcome.Persistence != "complete" || record.Metrics.Completed != record.Metrics.Registered || record.Metrics.AcceptedResponses != record.Metrics.HTTPAttempts || record.Metrics.WorkflowMakespanNS == nil {
					t.Fatal("successful run incomplete")
				}
				if _, err := os.Stat(filepath.Join(folders[0], "report.md")); err != nil {
					t.Fatal(err)
				}
			} else {
				if record.Outcome.Workflow != "failed" || record.Metrics.TimeToFailureNS == nil || record.Metrics.WorkflowMakespanNS != nil {
					t.Fatal("failure treated as successful timing")
				}
				if _, err := os.Stat(filepath.Join(folders[0], "results.json")); !os.IsNotExist(err) {
					t.Fatal("failed CLI published domain results")
				}
			}
			checkBreakdown(t, mode, topology, success, record)
			if mode == "invalid-classification" && record.Metrics.AcceptedResponses != 1 {
				t.Fatal("domain rejection erased successful transport response")
			}
			if mode == "local-budget" && (record.Metrics.HTTPAttempts != 0 || record.Metrics.LocalRejections != 1) {
				t.Fatal("local rejection counted as HTTP attempt")
			}
			for _, request := range record.Metrics.Requests {
				if request.TaskID == "" {
					t.Fatal("request has no task correlation")
				}
			}
		})
	}
}

// checkBreakdown verifies that the derived views agree with the flat metrics
// they summarize and keep missing observations null rather than zero.
func checkBreakdown(t *testing.T, mode, topology string, success bool, record runrecord.Manifest) {
	t.Helper()
	b, m := record.Metrics.Breakdown, record.Metrics
	if b == nil || b.Version != 1 {
		t.Fatal("measured run has no breakdown")
	}
	same := func(a, b *int64) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }
	if !same(b.Global.WorkflowMakespanNS, m.WorkflowMakespanNS) || !same(b.Global.TimeToFailureNS, m.TimeToFailureNS) || !same(b.Global.SetupNS, m.SetupNS) {
		t.Fatal("global makespan disagrees with flat metric")
	}
	if b.Global.RegisteredTasks != m.Registered || b.Global.ValidatedAssignments != m.AssignmentCount || b.Ollama.Client.Total.HTTPAttempts != m.HTTPAttempts || b.Ollama.Client.Total.LocalRejections != m.LocalRejections || b.Ollama.Client.Total.AcceptedResponses != m.AcceptedResponses {
		t.Fatal("breakdown counts disagree with flat metrics")
	}
	if sum := b.CPULexical.TaskRunWallSumNS; sum == nil || *sum != m.RunNSByResource["cpu"] {
		t.Fatal("CPU run sum disagrees with task_wall_ns_by_resource")
	}
	plan, hasPlan := b.CPULexical.Preparation["t2_document_plan"]
	if prepare := b.CPULexical.Preparation["lexical_prepare"]; prepare.ElapsedNS.Samples != 1 || hasPlan != (topology == "T2") || (hasPlan && plan.ElapsedNS.Samples != 1) {
		t.Fatalf("preparation detail: %+v", b.CPULexical.Preparation)
	}
	if success {
		if b.CPULexical.SourceLexicalReadyNS == nil || b.CPULexical.LexicalReportReadyNS == nil || *b.CPULexical.LexicalReportReadyNS < *b.CPULexical.SourceLexicalReadyNS || b.Ollama.Client.HTTP.ActiveWallNS == nil {
			t.Fatal("successful milestones or HTTP intervals missing")
		}
	} else if b.CPULexical.LexicalReportReadyNS != nil || b.Global.TimeToFailureNS == nil {
		t.Fatal("failed run reported lexical-report readiness")
	}
	// The fake backend reports tokens but never prompt/eval durations: missing
	// fields stay null with zero coverage instead of becoming zero totals.
	if missing := b.Ollama.Backend["prompt_duration_ns"]; missing.Sum != nil || missing.Reported != 0 || missing.Requests != m.HTTPAttempts+m.LocalRejections {
		t.Fatalf("missing backend field: %+v", missing)
	}
	if tokens := b.Ollama.Backend["prompt_tokens"]; tokens.Reported != m.AcceptedResponses || (tokens.Reported > 0) != (tokens.Sum != nil) {
		t.Fatalf("token coverage: %+v", tokens)
	}
	switch mode {
	case "local-budget":
		if b.Ollama.Client.Total.LocalRejections != 1 || b.Ollama.Client.HTTP.Intervals != 0 || b.Ollama.Client.HTTP.ActiveWallNS != nil || b.Ollama.Client.Total.HTTPElapsedNS.SumNS != nil {
			t.Fatal("local rejection entered HTTP intervals")
		}
	case "http-failure":
		if b.Ollama.Client.Total.UnsuccessfulAttempts != 1 || b.Ollama.Client.HTTP.Intervals != 1 {
			t.Fatal("failed HTTP attempt not kept in HTTP intervals")
		}
	case "invalid-classification":
		if b.Ollama.Client.Total.AcceptedResponses != 1 || b.Ollama.InferenceTasks.Total.Failed != 1 {
			t.Fatal("accepted response and failed domain task not separated")
		}
	}
	if record.Config.Workflow.Executor == "sequential" && b.CPULexical.Tasks.Total.ReadyToDispatchNS.Samples != 0 {
		t.Fatal("sequential run reported dispatch latency")
	}
}
