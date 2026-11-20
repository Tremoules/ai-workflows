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
	"ai_workflows/internal/metrics"
)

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
	measured := w.record.Config.Fixed.Instrumentation != disabledInstrumentation
	if measured {
		elapsed := setup.Nanoseconds()
		w.record.Metrics.SetupNS = &elapsed
	}
	w.record.Metrics.Snapshot = snapshot
	w.record.Metrics.TopicSummariesReadyNS = snapshot.MilestonesNS[analysis.MilestoneTopicSummaries]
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
			var start time.Time
			if measured {
				start = time.Now()
			}
			persistenceError = analysis.SaveTo(w.Directory, result)
			if measured {
				elapsed := time.Since(start).Nanoseconds()
				w.record.Metrics.ArtifactSaveNS = &elapsed
			}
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
	if measured {
		// Derived after the workflow and artifact save, outside every timed interval.
		w.record.Metrics.Breakdown = BuildBreakdown(w.record.Metrics)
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
