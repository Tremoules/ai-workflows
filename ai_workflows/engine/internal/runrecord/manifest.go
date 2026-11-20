package runrecord

import (
	"time"

	"ai_workflows/internal/metrics"
	"ai_workflows/internal/ollama"
)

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
	SetupNS        *int64 `json:"setup_ns"`
	ArtifactSaveNS *int64 `json:"artifact_save_ns"`
	metrics.Snapshot
	TopicSummariesReadyNS *int64 `json:"topic_summaries_ready_ns"`
	// Pair comparison counts are null if the overlap merge never completed.
	ComparedPairs   *int `json:"compared_pairs"`
	AssignmentCount int  `json:"validated_assignments"`
	// Breakdown is null on the initial manifest and when metrics are disabled.
	Breakdown *Breakdown `json:"breakdown"`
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
