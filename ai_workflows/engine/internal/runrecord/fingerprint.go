package runrecord

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
)

type InputFile struct {
	ID               string  `json:"document_id"`
	Filename         *string `json:"filename"`
	OriginalBytes    *int    `json:"original_bytes"`
	OriginalSHA256   *string `json:"original_sha256"`
	NormalizedSHA256 string  `json:"normalized_sha256"`
}

// Inputs hashes exact raw inventory separately from canonical normalized inputs.
// Topic ordering is preserved because it controls presentation. Source ordering is
// sorted by document ID, matching the workflow rather than caller slice order.
type Inputs struct {
	CorpusSHA256           *string          `json:"corpus_sha256"`
	NormalizedCorpusSHA256 string           `json:"normalized_corpus_sha256"`
	TopicsSHA256           *string          `json:"topics_file_sha256"`
	Topics                 []analysis.Topic `json:"topics"`
	Files                  []InputFile      `json:"files"`
	Documents              int              `json:"documents"`
	TopicCount             int              `json:"topic_count"`
	SourceBytes            *int             `json:"original_source_bytes"`
	Normalization          string           `json:"normalization"`
	Provenance             string           `json:"provenance"`
}

func hash(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func hashJSON(value any) string { data, _ := json.Marshal(value); return hash(data) }

// Fingerprint does not tokenize or chunk documents. Raw identity comes from the
// same reads as Load; programmatic datasets explicitly lack raw file provenance.
func Fingerprint(dataset analysis.Dataset) Inputs {
	inputs := Inputs{
		Documents:     len(dataset.Documents),
		TopicCount:    len(dataset.Topics),
		Topics:        append([]analysis.Topic{}, dataset.Topics...),
		Files:         []InputFile{},
		Normalization: lexical.NormalizationVersion,
		Provenance:    "programmatic dataset; original files unavailable",
	}
	sources := map[string]analysis.SourceFile{}
	for _, source := range dataset.Sources {
		sources[source.DocumentID] = source
	}
	documents := append([]analysis.Document{}, dataset.Documents...)
	sort.Slice(documents, func(i, j int) bool { return documents[i].ID < documents[j].ID })
	var total int
	complete := len(sources) == len(documents) && dataset.TopicsSHA256 != ""
	normalized := []struct {
		ID     string
		SHA256 string
	}{}
	for _, document := range documents {
		file := InputFile{ID: document.ID, NormalizedSHA256: hash([]byte(lexical.NormalizeText(document.Text)))}
		if source, ok := sources[document.ID]; ok {
			file.Filename = &source.Filename
			file.OriginalBytes = &source.Bytes
			file.OriginalSHA256 = &source.SHA256
			total += source.Bytes
		} else {
			complete = false
		}
		inputs.Files = append(inputs.Files, file)
		normalized = append(normalized, struct {
			ID     string
			SHA256 string
		}{document.ID, file.NormalizedSHA256})
	}
	inputs.NormalizedCorpusSHA256 = hashJSON(struct {
		Topics        []analysis.Topic
		Documents     any
		Normalization string
	}{inputs.Topics, normalized, inputs.Normalization})
	if complete {
		inputs.Provenance = "analysis.Load: exact original file reads"
		inputs.SourceBytes = &total
		topicsHash := dataset.TopicsSHA256
		inputs.TopicsSHA256 = &topicsHash
		corpus := hashJSON(struct {
			Files            []InputFile
			Topics           []analysis.Topic
			TopicsFileSHA256 string
		}{inputs.Files, inputs.Topics, topicsHash})
		inputs.CorpusSHA256 = &corpus
	}
	return inputs
}
