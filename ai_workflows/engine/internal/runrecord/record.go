// Package runrecord owns run-level configuration, identity, and persistence.
// Scheduling and request observations come from the domain-independent metrics
// package; no file writes or metadata probes occur on worker task paths.
package runrecord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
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

// FixedConfig records application choices that are not currently CLI options.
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

// Resolve creates owned absolute paths and includes implicit choices. Generation
// values are copied from the exact configuration used to construct the client.
func Resolve(workflow analysis.WorkflowConfig, lexicalConfig lexical.Config, inference analysis.InferenceSettings, dataset, output string, arguments []string) (Config, error) {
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
	config := Config{Workflow: workflow, Lexical: lexicalConfig, Inference: inference, Dataset: dataset, Output: output, WorkingDirectory: wd, Arguments: append([]string{}, arguments...), Workers: workflow.Workers, T2ParametersApplicable: workflow.Topology == "T2", Fixed: FixedConfig{
		StagePlan: "not-applicable", TimingBoundary: "workflow-report-v1", PartitionRule: "not-applicable", Temperature: 0, Stream: false, Retries: 0, TemplateReserve: ollama.TemplateReserve,
		InputBudget:        "utf8-prompt-and-system-bytes <= context-max_tokens-template_reserve",
		SystemPromptSHA256: ollama.SystemPromptSHA256(), PromptVersion: analysis.PromptVersion,
		ClassificationSchema: "single-document-enumerated-ids-v1", LexicalVersion: lexical.Version,
		NormalizationVersion: lexical.NormalizationVersion, ChunkingVersion: analysis.ChunkingVersion,
		Grouping: "canonical-consecutive-bounded-fan-in-v1", Residency: "uncontrolled", Progress: "per-task-stdout",
		Instrumentation: "task-and-request-wall-events-v1", UnsentOptions: "backend defaults; effective values unknown",
	}}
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

type Identity struct {
	RunID        string     `json:"run_id"`
	StartedAt    time.Time  `json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at"`
	Purpose      string     `json:"purpose"`
	ExperimentID *string    `json:"experiment_id"`
	Repetition   *int       `json:"repetition"`
}

// Outcome keeps execution and persistence independent. Semantic quality remains
// unevaluated even when all transport/schema checks and report generation pass.
type Outcome struct {
	Workflow         string  `json:"workflow"`
	Persistence      string  `json:"persistence"`
	Error            *string `json:"error"`
	PersistenceError *string `json:"persistence_error"`
	Quality          string  `json:"quality"`
}

type Artifacts struct {
	Record  string  `json:"run_record"`
	Results *string `json:"results"`
	Report  *string `json:"report"`
}

type Measurements struct {
	SetupNS        int64  `json:"setup_ns"`
	ArtifactSaveNS *int64 `json:"artifact_save_ns"`
	metrics.Snapshot
	TopicSummariesReadyNS *int64 `json:"topic_summaries_ready_ns"`
	// Pair comparison counts are null if the overlap merge never completed.
	ComparedPairs   *int `json:"compared_pairs"`
	AssignmentCount int  `json:"validated_assignments"`
}

// Manifest has its own schema, independent of analysis.Result's schema version.
type Manifest struct {
	SchemaVersion int             `json:"schema_version"`
	Identity      Identity        `json:"identity"`
	Config        Config          `json:"config"`
	Inputs        Inputs          `json:"inputs"`
	Software      Software        `json:"software"`
	Environment   Environment     `json:"environment"`
	Backend       ollama.Metadata `json:"backend"`
	Outcome       Outcome         `json:"outcome"`
	Metrics       Measurements    `json:"metrics"`
	Artifacts     Artifacts       `json:"artifacts"`
}

// Writer owns one unique run directory. Initial/final writes are outside primary
// timing. A failed replacement leaves the previous manifest readable as running.
type Writer struct {
	Directory string
	record    Manifest
	finalized bool
}

// Create reserves a run after preflight. Metadata discovery has already finished.
// Initial write time is setup time and is included in the final setup measurement.
func Create(record Manifest) (*Writer, error) {
	if err := os.MkdirAll(record.Config.Output, 0755); err != nil {
		return nil, err
	}
	directory, err := os.MkdirTemp(record.Config.Output, "run-")
	if err != nil {
		return nil, err
	}
	record.SchemaVersion = 1
	if record.Identity.StartedAt.IsZero() {
		record.Identity.StartedAt = time.Now().UTC()
	}
	record.Identity.FinishedAt = nil
	record.Config.Arguments = append([]string{}, record.Config.Arguments...)
	record.Identity.RunID = filepath.Base(directory)
	record.Identity.Purpose = "development"
	record.Outcome = Outcome{Workflow: "running", Persistence: "pending", Quality: "not_evaluated"}
	record.Artifacts = Artifacts{Record: "run.json"}
	w := &Writer{Directory: directory, record: record}
	if err := w.write(); err != nil {
		return nil, fmt.Errorf("initial run record in %s: %w", directory, err)
	}
	return w, nil
}

// Finalize saves successful domain artifacts, then finalizes the manifest even
// when the workflow fails or is canceled. No domain artifacts are saved on failure.
// Returns both workflow and persistence errors without masking either cause.
func (w *Writer) Finalize(result analysis.Result, snapshot metrics.Snapshot, workflowError error, setup time.Duration) error {
	if w.finalized {
		return fmt.Errorf("run record already finalized")
	}
	w.finalized = true
	w.record.Metrics.SetupNS = setup.Nanoseconds()
	w.record.Metrics.Snapshot = snapshot
	w.record.Metrics.TopicSummariesReadyNS = snapshot.MilestonesNS["topic_summaries"]
	for _, output := range result.Tasks {
		if output.Assignment != nil {
			w.record.Metrics.AssignmentCount++
		}
	}
	if output, ok := result.Tasks["overlap"]; ok && output.Pairs != nil {
		count := output.Pairs.Compared
		w.record.Metrics.ComparedPairs = &count
	}
	w.record.Outcome.Workflow = "success"
	w.record.Outcome.Persistence = "complete"
	if workflowError != nil {
		w.record.Outcome.Workflow = "failed"
		if errors.Is(workflowError, context.Canceled) || snapshot.WorkflowCanceled {
			w.record.Outcome.Workflow = "canceled"
		}
		message := workflowError.Error()
		w.record.Outcome.Error = &message
	}
	var persistenceError error
	if workflowError == nil {
		// The manifest and results always share these exact configuration values.
		result.Inference = &w.record.Config.Inference
		if result.WorkflowConfig != w.record.Config.Workflow || result.LexicalConfig != w.record.Config.Lexical {
			persistenceError = fmt.Errorf("result configuration differs from run snapshot")
		} else {
			start := time.Now()
			persistenceError = analysis.SaveTo(w.Directory, result)
			elapsed := time.Since(start).Nanoseconds()
			w.record.Metrics.ArtifactSaveNS = &elapsed
		}
		// Partial persistence is explicit; these paths describe only files present.
		for name, target := range map[string]**string{"results.json": &w.record.Artifacts.Results, "report.md": &w.record.Artifacts.Report} {
			if info, err := os.Stat(filepath.Join(w.Directory, name)); err == nil && info.Mode().IsRegular() {
				value := name
				*target = &value
			}
		}
	}
	if persistenceError != nil {
		w.record.Outcome.Persistence = "failed"
		message := persistenceError.Error()
		w.record.Outcome.PersistenceError = &message
	}
	end := time.Now().UTC()
	w.record.Identity.FinishedAt = &end
	if err := w.write(); err != nil {
		persistenceError = errors.Join(persistenceError, fmt.Errorf("finalize run.json in %s: %w", w.Directory, err))
	}
	return errors.Join(workflowError, persistenceError)
}

// write uses a synced sibling temporary file and rename. Replacement behavior is
// checked on supported hosts; it does not claim power-loss durability everywhere.
func (w *Writer) write() (writeError error) {
	data, err := json.MarshalIndent(w.record, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(w.Directory, ".run-*.tmp")
	if err != nil {
		return err
	}
	name := file.Name()
	defer os.Remove(name)
	if _, err = file.Write(append(data, '\n')); err != nil {
		file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	return os.Rename(name, filepath.Join(w.Directory, "run.json"))
}
