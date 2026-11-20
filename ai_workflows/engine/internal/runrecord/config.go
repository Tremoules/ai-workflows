package runrecord

import (
	"os"
	"path/filepath"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/ollama"
)

// Config is the single resolved snapshot used by the CLI and successful domain
// artifacts. Null parallel controls mean not applicable/not implemented today.
type Config struct {
	Workflow               analysis.WorkflowConfig    `json:"workflow"`
	Lexical                lexical.Config             `json:"lexical"`
	Inference              analysis.InferenceSettings `json:"inference"`
	Dataset                string                     `json:"dataset"`
	Output                 string                     `json:"output"`
	WorkingDirectory       string                     `json:"working_directory"`
	Arguments              []string                   `json:"arguments"`
	Fixed                  FixedConfig                `json:"fixed"`
	SchedulerPolicy        *string                    `json:"scheduler_policy"`
	Workers                int                        `json:"workers"`
	InferenceLimit         *int                       `json:"application_inference_limit"`
	ServerParallelism      *int                       `json:"declared_server_parallelism"`
	T2ParametersApplicable bool                       `json:"t2_parameters_applicable"`
}

// FixedConfig records resolved run modes and fixed application choices.
// Unsent model options remain backend defaults, not fabricated explicit settings.
type FixedConfig struct {
	StagePlan            string  `json:"stage_plan"`
	TimingBoundary       string  `json:"timing_boundary"`
	PartitionRule        string  `json:"partition_rule"`
	Temperature          float64 `json:"temperature"`
	Stream               bool    `json:"stream"`
	Retries              int     `json:"retries"`
	TemplateReserve      int     `json:"template_reserve"`
	InputBudget          string  `json:"input_budget"`
	SystemPromptSHA256   string  `json:"system_prompt_sha256"`
	PromptVersion        string  `json:"prompt_version"`
	ClassificationSchema string  `json:"classification_schema"`
	LexicalVersion       string  `json:"lexical_version"`
	NormalizationVersion string  `json:"normalization_version"`
	ChunkingVersion      string  `json:"chunking_version"`
	Grouping             string  `json:"grouping"`
	Residency            string  `json:"residency_protocol"`
	Progress             string  `json:"progress_logging"`
	Instrumentation      string  `json:"instrumentation"`
	UnsentOptions        string  `json:"unsent_model_options"`
}

const disabledInstrumentation = "disabled"

// MeasuredInstrumentation is versioned because v2 adds preparation spans inside
// the timed workflow. Records with v1 lack spans and metrics.breakdown.
const MeasuredInstrumentation = "task-and-request-wall-events-v2"

// Resolve creates owned absolute paths and includes implicit choices. Generation
// values are copied from the exact configuration used to construct the client.
func Resolve(workflow analysis.WorkflowConfig, lexicalConfig lexical.Config, inference analysis.InferenceSettings, dataset, output string, arguments []string, measure bool) (Config, error) {
	wd, err := os.Getwd()
	if err != nil {
		return Config{}, err
	}
	dataset, err = filepath.Abs(dataset)
	if err != nil {
		return Config{}, err
	}
	output, err = filepath.Abs(output)
	if err != nil {
		return Config{}, err
	}
	config := Config{
		Workflow:               workflow,
		Lexical:                lexicalConfig,
		Inference:              inference,
		Dataset:                dataset,
		Output:                 output,
		WorkingDirectory:       wd,
		Arguments:              append([]string{}, arguments...),
		Workers:                workflow.Workers,
		T2ParametersApplicable: workflow.Topology == "T2",
		Fixed: FixedConfig{
			StagePlan:            "not-applicable",
			TimingBoundary:       "workflow-report-v1",
			PartitionRule:        "not-applicable",
			Temperature:          0,
			Stream:               false,
			Retries:              0,
			TemplateReserve:      ollama.TemplateReserve,
			InputBudget:          "utf8-prompt-and-system-bytes <= context-max_tokens-template_reserve",
			SystemPromptSHA256:   ollama.SystemPromptSHA256(),
			PromptVersion:        analysis.PromptVersion,
			ClassificationSchema: "single-document-enumerated-ids-v1",
			LexicalVersion:       lexical.Version,
			NormalizationVersion: lexical.NormalizationVersion,
			ChunkingVersion:      analysis.ChunkingVersion,
			Grouping:             "canonical-consecutive-bounded-fan-in-v1",
			Residency:            "uncontrolled",
			Progress:             "per-task-stdout",
			Instrumentation:      disabledInstrumentation,
			UnsentOptions:        "backend defaults; effective values unknown",
		},
	}
	if measure {
		config.Fixed.Progress = "disabled"
		config.Fixed.Instrumentation = MeasuredInstrumentation
	}
	if workflow.Executor != "sequential" {
		config.Fixed.TimingBoundary = "workflow-joined-v2"
		policy := "fifo-admissible-v1"
		if workflow.Policy == "criticalPath" {
			policy = "critical-path-conservative-tails-v1"
		}
		if workflow.Executor == "forkJoin" {
			policy = "fifo-static-regions-v1"
			if workflow.Policy == "criticalPath" {
				policy = "critical-path-static-regions-conservative-tails-v1"
			}
			config.Fixed.PartitionRule = "canonical-doc-topic-round-robin-pairs-round-robin-joins-lane1-v1"
		}
		if workflow.Executor == "mapReducer" {
			policy = "fifo-map-reduce-stages-v1"
			if workflow.Policy == "criticalPath" {
				policy = "critical-path-map-reduce-stages-conservative-tails-v1"
			}
			config.Fixed.StagePlan = "keyed-bulk-stages-v1"
			config.Fixed.PartitionRule = "keyed-topic-groups-no-worker-affinity-v1"
		}
		limit := workflow.InferenceLimit
		config.SchedulerPolicy = &policy
		config.InferenceLimit = &limit
	}
	return config, nil
}
