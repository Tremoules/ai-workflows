// Package lexical performs deterministic, model-free source-text analysis.
// Results are immutable after publication by a workflow task.
package lexical

import (
	"context"
	"math"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Version identifies tokenization/weighting rules in saved run artifacts.
const Version = "english-tfidf-v1"

// NormalizationVersion identifies source-only normalization, independent of the
// lexical tokenizer. Fingerprinting may reuse it without computing CPU features.
const NormalizationVersion = "bom-crlf-trim-v1"

func NormalizeText(text string) string {
	return strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(strings.TrimPrefix(text, "\ufeff"), "\r\n", "\n"), "\r", "\n"))
}

// Features preserves model-readable text separately from filtered lexical counts.
type Features struct {
	Text   string         `json:"text"`
	Counts map[string]int `json:"counts"`
	Tokens int            `json:"retained_tokens"`
}

// Corpus records document frequencies, including zero-vector documents in N.
type Corpus struct {
	Documents   int            `json:"documents"`
	Frequencies map[string]int `json:"document_frequencies"`
}

// Weight is one term in a sparse, lexicographically sorted normalized vector.
type Weight struct {
	Term  string  `json:"term"`
	Score float64 `json:"score"`
}

// Vector uses sorted slices to make iteration and floating-point sums reproducible.
// Empty weights represent a document with no retained lexical tokens.
type Vector struct {
	Weights []Weight `json:"weights"`
}

// stopWords is a fixed English list, independent of corpus/model outputs. Unicode
// words are accepted, but no stemming, accent folding, or language detection occurs.
var stopWords = func() map[string]bool {
	words := "a an and are as at be been being but by can could did do does doing for from had has have having he her here hers herself him himself his how i if in into is it its itself may me might more most must my myself no nor not of off on once only or other our ours ourselves out over own same she should so some such than that the their theirs them themselves then there these they this those through to too under until up us very was we were what when where which while who whom why will with would you your yours yourself yourselves"
	result := map[string]bool{}
	for _, word := range strings.Fields(words) {
		result[word] = true
	}
	return result
}()

// Prepare normalizes BOM/line endings and tokenizes contiguous Unicode letters or
// numbers, lowercases, drops tokens shorter than two runes, and filters stop words.
// The normalized Text retains case and punctuation for inference.
func Prepare(ctx context.Context, text string) (Features, error) {
	text = NormalizeText(text)
	result := Features{Text: text, Counts: map[string]int{}}
	// Scan rather than materializing every token, checking cancellation regularly.
	var token strings.Builder
	flush := func() {
		word := strings.ToLower(token.String())
		token.Reset()
		if utf8.RuneCountInString(word) < 2 || stopWords[word] {
			return
		}
		result.Counts[word]++
		result.Tokens++
	}
	for i, r := range text {
		if i%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return Features{}, err
			}
		}
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			token.WriteRune(r)
		} else if token.Len() > 0 {
			flush()
		}
	}
	if token.Len() > 0 {
		flush()
	}
	return result, ctx.Err()
}

// Statistics counts presence once per source document, never token frequency.
func Statistics(ctx context.Context, documents []Features) (Corpus, error) {
	result := Corpus{Documents: len(documents), Frequencies: map[string]int{}}
	for _, document := range documents {
		if err := ctx.Err(); err != nil {
			return Corpus{}, err
		}
		for term := range document.Counts {
			result.Frequencies[term]++
		}
	}
	return result, ctx.Err()
}

// BuildVector uses raw term frequency * (ln((N+1)/(df+1))+1), then L2 normalizes.
// Sorted accumulation makes weights independent of Go map iteration order.
func BuildVector(ctx context.Context, features Features, corpus Corpus) (Vector, error) {
	terms := make([]string, 0, len(features.Counts))
	for term := range features.Counts {
		terms = append(terms, term)
	}
	sort.Strings(terms)
	result := Vector{Weights: make([]Weight, 0, len(terms))}
	norm := 0.0
	for i, term := range terms {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return Vector{}, err
			}
		}
		idf := math.Log(float64(corpus.Documents+1)/float64(corpus.Frequencies[term]+1)) + 1
		score := float64(features.Counts[term]) * idf
		result.Weights = append(result.Weights, Weight{term, score})
		norm += score * score
	}
	if norm > 0 {
		norm = math.Sqrt(norm)
		for i := range result.Weights {
			result.Weights[i].Score /= norm
		}
	}
	return result, ctx.Err()
}

// Cosine computes a sparse merge dot product of normalized vectors. Empty vectors
// score zero; small floating-point excursions are clamped to the valid [0,1] range.
func Cosine(ctx context.Context, a, b Vector) (float64, error) {
	score := 0.0
	for i, j := 0, 0; i < len(a.Weights) && j < len(b.Weights); {
		if (i+j)%256 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		x, y := a.Weights[i], b.Weights[j]
		switch {
		case x.Term < y.Term:
			i++
		case x.Term > y.Term:
			j++
		default:
			score += x.Score * y.Score
			i++
			j++
		}
	}
	return math.Max(0, math.Min(1, score)), ctx.Err()
}

// ImportantTerms sums normalized source-vector weights across a topic's documents.
// Callers pass documents in stable ID order; ties are resolved by term text.
func ImportantTerms(ctx context.Context, vectors []Vector, limit int) ([]Weight, error) {
	scores := map[string]float64{}
	for _, vector := range vectors {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, weight := range vector.Weights {
			scores[weight.Term] += weight.Score
		}
	}
	result := make([]Weight, 0, len(scores))
	for term, score := range scores {
		result = append(result, Weight{term, score})
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Score == result[j].Score {
			return result[i].Term < result[j].Term
		}
		return result[i].Score > result[j].Score
	})
	if len(result) > limit {
		result = result[:limit]
	}
	return result, ctx.Err()
}
