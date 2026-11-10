package analysis

import (
	"fmt"
	"unicode/utf8"
)

// WorkflowConfig selects the executor independently of the topology. T2 limits are
// workload parameters and must be identical across its future executor comparisons.
type WorkflowConfig struct {
	Policy              string      `json:"policy"`
	CostProfile         CostProfile `json:"cost_profile"`
	Workers             int         `json:"workers"`
	InferenceLimit      int         `json:"inference_limit"`
	Executor            string      `json:"executor"`
	Topology            string      `json:"topology"`
	ChunkBytes          int         `json:"chunk_bytes"`
	ClassificationBytes int         `json:"classification_bytes"`
	GroupSize           int         `json:"group_size"`
}

// DefaultWorkflowConfig preserves T1 as the default; byte/group settings apply to T2.
func DefaultWorkflowConfig() WorkflowConfig {
	return WorkflowConfig{
		Policy:              "fifo",
		Workers:             1,
		InferenceLimit:      1,
		Executor:            "sequential",
		Topology:            "T1",
		ChunkBytes:          1800,
		ClassificationBytes: 2400,
		GroupSize:           2,
	}
}

// Validate rejects impossible chunking, nonshrinking reductions, and unknown DAGs.
func (c WorkflowConfig) Validate() error {
	if c.Policy != "fifo" && c.Policy != "criticalPath" {
		return fmt.Errorf("policy must be fifo or criticalPath")
	}
	if c.Policy == "criticalPath" {
		if c.Executor != "masterWorker" && c.Executor != "forkJoin" && c.Executor != "mapReducer" {
			return fmt.Errorf("criticalPath requires a concurrent executor")
		}
		if err := c.CostProfile.Validate(); err != nil {
			return err
		}
	} else if c.CostProfile != (CostProfile{}) {
		return fmt.Errorf("cost profile requires criticalPath policy")
	}
	// Keep agreed CLI names explicit without silently running another executor.
	switch c.Executor {
	case "sequential", "masterWorker", "forkJoin", "mapReducer":
	default:
		return fmt.Errorf("executor must be sequential, masterWorker, forkJoin, or mapReducer")
	}
	if c.Workers < 1 || c.InferenceLimit < 1 {
		return fmt.Errorf("workers and inference limit must be positive")
	}
	if c.Executor == "sequential" && (c.Workers != 1 || c.InferenceLimit != 1) {
		return fmt.Errorf("sequential requires workers=1 and inference-limit=1")
	}
	if c.Topology != "T1" && c.Topology != "T2" {
		return fmt.Errorf("topology must be T1 or T2")
	}
	if c.ChunkBytes < utf8.UTFMax {
		return fmt.Errorf("chunk bytes must be at least %d", utf8.UTFMax)
	}
	if c.ClassificationBytes < 64 {
		return fmt.Errorf("classification bytes must be at least 64")
	}
	if c.GroupSize < 2 {
		return fmt.Errorf("group size must be at least 2 so reductions shrink")
	}
	return nil
}
