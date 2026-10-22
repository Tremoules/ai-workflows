package lexical

import (
	"context"
	"fmt"
	"math"
	"sort"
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

// Pair identifies a canonical unordered pair of distinct document IDs.
type Pair struct {
	Left  string `json:"left"`
	Right string `json:"right"`
}

// PairScore is lexical similarity, never a definitive duplicate judgement.
type PairScore struct {
	Pair
	Score float64 `json:"score"`
}

// PairBatch keeps exact counts but only the highest scoring report candidates.
// This bounds stored scores per task rather than saving a dense similarity matrix.
type PairBatch struct {
	Compared       int         `json:"compared"`
	OverlapCount   int         `json:"overlap_count"`
	DuplicateCount int         `json:"duplicate_candidate_count"`
	Pairs          []PairScore `json:"retained_pairs"`
}

// PairBatches walks sorted IDs in i<j order. Batch boundaries depend only on the
// corpus and configuration, not completion order or the executor.
func PairBatches(ids []string, size int) [][]Pair {
	var batches [][]Pair
	var batch []Pair
	for i := 0; i < len(ids); i++ {
		for j := i + 1; j < len(ids); j++ {
			batch = append(batch, Pair{ids[i], ids[j]})
			if len(batch) == size {
				batches = append(batches, batch)
				batch = nil
			}
		}
	}
	if len(batch) > 0 {
		batches = append(batches, batch)
	}
	return batches
}

// rankPairs orders scores by descending similarity, then canonical document IDs.
func rankPairs(pairs []PairScore) {
	sort.Slice(pairs, func(i, j int) bool {
		a, b := pairs[i], pairs[j]
		if a.Score != b.Score {
			return a.Score > b.Score
		}
		if a.Left != b.Left {
			return a.Left < b.Left
		}
		return a.Right < b.Right
	})
}

// Compare computes each specified pair once and retains a bounded top list.
// Vectors belong only to declared task dependencies, not a global mutable index.
func Compare(ctx context.Context, pairs []Pair, vectors map[string]Vector, config Config) (PairBatch, error) {
	result := PairBatch{Pairs: []PairScore{}}
	for _, pair := range pairs {
		if err := ctx.Err(); err != nil {
			return PairBatch{}, err
		}
		a, ok := vectors[pair.Left]
		if !ok {
			return PairBatch{}, fmt.Errorf("missing vector %q", pair.Left)
		}
		b, ok := vectors[pair.Right]
		if !ok {
			return PairBatch{}, fmt.Errorf("missing vector %q", pair.Right)
		}
		score, err := Cosine(ctx, a, b)
		if err != nil {
			return PairBatch{}, err
		}
		result.Compared++
		if score >= config.OverlapThreshold {
			result.OverlapCount++
			result.Pairs = append(result.Pairs, PairScore{pair, score})
			rankPairs(result.Pairs)
			if len(result.Pairs) > config.MaxReportedPairs {
				result.Pairs = result.Pairs[:config.MaxReportedPairs]
			}
		}
		if score >= config.DuplicateThreshold {
			result.DuplicateCount++
		}
	}
	return result, nil
}

// Merge reduces batches in canonical order, preserving exact counts and global
// top-K findings. Per-batch top-K is sufficient to recover global top-K.
func Merge(ctx context.Context, batches []PairBatch, config Config) (PairBatch, error) {
	result := PairBatch{Pairs: []PairScore{}}
	for _, batch := range batches {
		if err := ctx.Err(); err != nil {
			return PairBatch{}, err
		}
		result.Compared += batch.Compared
		result.OverlapCount += batch.OverlapCount
		result.DuplicateCount += batch.DuplicateCount
		result.Pairs = append(result.Pairs, batch.Pairs...)
		rankPairs(result.Pairs)
		if len(result.Pairs) > config.MaxReportedPairs {
			result.Pairs = result.Pairs[:config.MaxReportedPairs]
		}
	}
	return result, nil
}
