package runrecord

import (
	"ai_workflows/internal/analysis"
	"ai_workflows/internal/metrics"
)

// BreakdownVersion identifies the derived-view schema inside metrics.breakdown.
const BreakdownVersion = 1

// Breakdown answers three independent questions from one run's observations.
// The views can overlap in time; none of them is a slice of makespan.
type Breakdown struct {
	Version    int        `json:"version"`
	CPULexical CPULexical `json:"cpu_lexical"`
	Ollama     Ollama     `json:"ollama"`
	Global     Global     `json:"global"`
}

// CPULexical covers tasks with resource "cpu". All values are wall time in ns
// and include any time the OS deschedules a worker.
type CPULexical struct {
	Tasks                metrics.TaskSummary          `json:"tasks"`
	TaskRunWallSumNS     *int64                       `json:"task_run_wall_sum_ns"`
	TaskRunActiveWallNS  *int64                       `json:"task_run_active_wall_ns"`
	FirstTaskStartNS     *int64                       `json:"first_task_start_ns"`
	LastTaskRunFinishNS  *int64                       `json:"last_task_run_finish_ns"`
	TaskRunSpanNS        *int64                       `json:"task_run_span_ns"`
	PeakConcurrentTasks  int                          `json:"peak_concurrent_tasks"`
	SourceLexicalReadyNS *int64                       `json:"source_lexical_ready_ns"`
	LexicalReportReadyNS *int64                       `json:"lexical_report_ready_ns"`
	Preparation          map[string]metrics.SpanGroup `json:"preparation_detail"`
}

// Ollama keeps inference scheduling, client/HTTP observations, and backend-
// reported work separate. An accepted response is not a completed domain task.
type Ollama struct {
	InferenceTasks metrics.TaskSummary          `json:"inference_tasks"`
	Client         metrics.RequestSummary       `json:"client"`
	Backend        map[string]metrics.Aggregate `json:"backend"`
}

// Global repeats whole-run boundaries and completed-work counts so comparisons
// can see how much work a timing covers. CPU and HTTP active wall times are
// independent measurements shown next to makespan, not additive parts of it.
type Global struct {
	WorkflowMakespanNS    *int64 `json:"workflow_makespan_ns"`
	TimeToFailureNS       *int64 `json:"time_to_failure_ns"`
	WorkflowCanceled      bool   `json:"workflow_canceled"`
	SetupNS               *int64 `json:"setup_ns"`
	ArtifactSaveNS        *int64 `json:"artifact_save_ns"`
	WorkersJoinedNS       *int64 `json:"workers_joined_ns"`
	TopicSummariesReadyNS *int64 `json:"topic_summaries_ready_ns"`
	RegisteredTasks       int    `json:"registered_tasks"`
	CompletedTasks        int    `json:"completed_tasks"`
	FailedTasks           int    `json:"failed_tasks"`
	CanceledTasks         int    `json:"canceled_tasks"`
	ComparedPairs         *int   `json:"compared_pairs"`
	ValidatedAssignments  int    `json:"validated_assignments"`
	CPUTaskActiveWallNS   *int64 `json:"cpu_task_active_wall_ns"`
	HTTPActiveWallNS      *int64 `json:"http_active_wall_ns"`
}

// BuildBreakdown derives the views after the workflow ends, from the same
// snapshot and measurements that populate the flat metrics fields.
func BuildBreakdown(m Measurements) *Breakdown {
	s := m.Snapshot
	isCPU := func(t metrics.Task) bool { return t.Resource == analysis.CPUResource }
	isInference := func(t metrics.Task) bool { return t.Resource == analysis.InferenceResource }

	cpu := CPULexical{
		Tasks:                metrics.SummarizeTasks(s.Tasks, isCPU, false),
		SourceLexicalReadyNS: s.MilestonesNS[analysis.MilestoneSourceLexical],
		LexicalReportReadyNS: s.MilestonesNS[analysis.MilestoneLexicalReport],
		Preparation:          metrics.SummarizeSpans(s.Spans),
	}
	cpu.TaskRunWallSumNS = cpu.Tasks.Total.RunNS.SumNS
	run := metrics.Intervals(metrics.TaskRunIntervals(s.Tasks, isCPU))
	cpu.TaskRunActiveWallNS = run.ActiveWallNS
	cpu.FirstTaskStartNS = run.FirstStartNS
	cpu.LastTaskRunFinishNS = run.LastEndNS
	cpu.TaskRunSpanNS = run.SpanNS
	cpu.PeakConcurrentTasks = run.PeakConcurrent

	ollama := Ollama{
		InferenceTasks: metrics.SummarizeTasks(s.Tasks, isInference, true),
		Client:         metrics.SummarizeRequests(s.Requests),
		Backend:        s.BackendTotals,
	}

	global := Global{
		WorkflowMakespanNS:    s.WorkflowMakespanNS,
		TimeToFailureNS:       s.TimeToFailureNS,
		WorkflowCanceled:      s.WorkflowCanceled,
		SetupNS:               m.SetupNS,
		ArtifactSaveNS:        m.ArtifactSaveNS,
		WorkersJoinedNS:       s.WorkersJoinedNS,
		TopicSummariesReadyNS: m.TopicSummariesReadyNS,
		RegisteredTasks:       s.Registered,
		CompletedTasks:        s.Completed,
		FailedTasks:           s.Failed,
		CanceledTasks:         s.Canceled,
		ComparedPairs:         m.ComparedPairs,
		ValidatedAssignments:  m.AssignmentCount,
		CPUTaskActiveWallNS:   cpu.TaskRunActiveWallNS,
		HTTPActiveWallNS:      ollama.Client.HTTP.ActiveWallNS,
	}
	return &Breakdown{Version: BreakdownVersion, CPULexical: cpu, Ollama: ollama, Global: global}
}
