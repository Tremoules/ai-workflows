package analysis

import (
	"context"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ChunkingVersion is recorded with every plan and resolved run configuration.
const ChunkingVersion = "utf8-byte-chunks-v1"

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
	return WorkflowConfig{Policy: "fifo", Workers: 1, InferenceLimit: 1, Executor: "sequential", Topology: "T1", ChunkBytes: 1800, ClassificationBytes: 2400, GroupSize: 2}
}

// Validate rejects impossible chunking, nonshrinking reductions, and unknown DAGs.
func (c WorkflowConfig) Validate() error {
	if c.Policy != "fifo" && c.Policy != "criticalPath" {
		return fmt.Errorf("policy must be fifo or criticalPath")
	}
	if c.Policy == "criticalPath" {
		if c.Executor != "masterWorker" && c.Executor != "forkJoin" {
			return fmt.Errorf("criticalPath requires masterWorker or forkJoin")
		}
		if err := c.CostProfile.Validate(); err != nil {
			return err
		}
	} else if c.CostProfile != (CostProfile{}) {
		return fmt.Errorf("cost profile requires criticalPath policy")
	}
	// Reserve the agreed CLI names without silently running another executor.
	switch c.Executor {
	case "sequential", "masterWorker", "forkJoin":
	case "mapReducer":
		return fmt.Errorf("executor %q is not implemented yet; use -executor sequential", c.Executor)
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

// TextRange indexes UTF-8 bytes in the prepared source; end is exclusive.
type TextRange struct {
	Start int `json:"start_byte"`
	End   int `json:"end_byte"`
}

// Chunk preserves an exact contiguous source range, including boundary whitespace.
type Chunk struct {
	Index int `json:"index"`
	TextRange
	Text string `json:"text,omitempty"`
}

// ClassificationSource makes bounded classification explicit rather than silently
// truncating a model request. Summarization still covers the complete source.
type ClassificationSource struct {
	Method        string      `json:"method"`
	OriginalBytes int         `json:"original_bytes"`
	Ranges        []TextRange `json:"ranges"`
	Text          string      `json:"text,omitempty"`
}

// DocumentPlan is produced inside the CPU preparation task, not during loading.
// Chunk boundaries do not depend on model outputs or completion order.
type DocumentPlan struct {
	Chunking       string               `json:"chunking"`
	Chunks         []Chunk              `json:"chunks"`
	Classification ClassificationSource `json:"classification"`
}

// planDocument keeps every prepared byte in nonoverlapping chunks. It prefers the
// last whitespace boundary in the latter half of a window, otherwise a rune edge.
// This is a deterministic byte/whitespace rule, not sentence or token segmentation.
func planDocument(ctx context.Context, text string, config WorkflowConfig) (DocumentPlan, error) {
	plan := DocumentPlan{Chunking: ChunkingVersion, Chunks: []Chunk{}}
	for start := 0; start < len(text); {
		if err := ctx.Err(); err != nil {
			return DocumentPlan{}, err
		}
		end := start + min(config.ChunkBytes, len(text)-start)
		for end < len(text) && !utf8.RuneStart(text[end]) {
			end--
		}
		if end < len(text) {
			boundary := 0
			for offset, r := range text[start:end] {
				if unicode.IsSpace(r) && offset >= config.ChunkBytes/2 {
					boundary = start + offset + utf8.RuneLen(r)
				}
			}
			if boundary > start {
				end = boundary
			}
		}
		plan.Chunks = append(plan.Chunks, Chunk{Index: len(plan.Chunks) + 1, TextRange: TextRange{start, end}, Text: text[start:end]})
		start = end
	}
	plan.Classification = classificationSource(text, config.ClassificationBytes)
	return plan, ctx.Err()
}

// classificationSource samples head/middle/tail only when full text exceeds the
// configured byte cap. Omission markers and exact source ranges are saved, and
// supplied to the model. Sampling may miss topic evidence and needs quality pilots.
func classificationSource(text string, limit int) ClassificationSource {
	result := ClassificationSource{Method: "full", OriginalBytes: len(text), Ranges: []TextRange{{0, len(text)}}, Text: text}
	if len(text) <= limit {
		return result
	}
	const marker = "\n[...]\n"
	available := limit - 2*len(marker)
	first, second := available/3, available/3
	third := available - first - second
	result.Method = "head-middle-tail-v1"
	result.Ranges = []TextRange{
		sourceWindow(text, 0, first),
		sourceWindow(text, len(text)/2-second/2, second),
		sourceWindow(text, len(text)-third, third),
	}
	excerpts := make([]string, 0, 3)
	for _, span := range result.Ranges {
		excerpts = append(excerpts, text[span.Start:span.End])
	}
	result.Text = strings.Join(excerpts, marker)
	return result
}

// sourceWindow aligns both offsets to UTF-8 rune boundaries without exceeding size.
func sourceWindow(text string, start, size int) TextRange {
	for start < len(text) && !utf8.RuneStart(text[start]) {
		start++
	}
	end := start + min(size, len(text)-start)
	for end < len(text) && !utf8.RuneStart(text[end]) {
		end--
	}
	return TextRange{start, end}
}
