package lexical

import (
	"fmt"
	"math"
)

// Config controls lexical work and report limits. These are development defaults,
// not validated duplicate-detection thresholds or selected experiment parameters.
type Config struct {
	TopTerms           int     `json:"top_terms"`
	OverlapThreshold   float64 `json:"overlap_threshold"`
	DuplicateThreshold float64 `json:"duplicate_threshold"`
	PairBatchSize      int     `json:"pair_batch_size"`
	MaxReportedPairs   int     `json:"max_reported_pairs"`
}

// DefaultConfig supplies a modest initial source-analysis workload.
func DefaultConfig() Config {
	return Config{TopTerms: 10, OverlapThreshold: 0.3, DuplicateThreshold: 0.9, PairBatchSize: 64, MaxReportedPairs: 20}
}

// Validate rejects invalid caps and thresholds before model or CPU work starts.
func (c Config) Validate() error {
	if c.TopTerms <= 0 || c.PairBatchSize <= 0 || c.MaxReportedPairs <= 0 {
		return fmt.Errorf("lexical counts and batch/report limits must be positive")
	}
	if math.IsNaN(c.OverlapThreshold) || math.IsNaN(c.DuplicateThreshold) || c.OverlapThreshold < 0 || c.OverlapThreshold > 1 || c.DuplicateThreshold < c.OverlapThreshold || c.DuplicateThreshold > 1 {
		return fmt.Errorf("thresholds must satisfy 0 <= overlap <= duplicate <= 1")
	}
	return nil
}
