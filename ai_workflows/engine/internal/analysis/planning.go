package analysis

import (
	"context"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ChunkingVersion is recorded with every plan and resolved run configuration.
const ChunkingVersion = "utf8-byte-chunks-v1"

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
		plan.Chunks = append(plan.Chunks, Chunk{
			Index:     len(plan.Chunks) + 1,
			TextRange: TextRange{start, end},
			Text:      text[start:end],
		})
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
