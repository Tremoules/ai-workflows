// Package analysis builds mixed T1/T2 classification, summaries, and CPU analysis.
// It separates domain rules from both the scheduler and the inference backend.
package analysis

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

// Document is a UTF-8 text input; ID is the filename without its extension.
type Document struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

// Topic defines an allowed classification label and its meaning.
type Topic struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

// Dataset contains source documents and allowed topics, never the answer key.
type Dataset struct {
	Documents    []Document
	Topics       []Topic
	Sources      []SourceFile
	TopicsSHA256 string
}

// SourceFile captures original input identity at the same read used by Load.
// The answer key is deliberately excluded, and normalized hashes are separate.
type SourceFile struct {
	DocumentID string `json:"document_id"`
	Filename   string `json:"filename"`
	Bytes      int    `json:"bytes"`
	SHA256     string `json:"sha256"`
}

// Assignment links one known document to one allowed topic.
type Assignment struct {
	DocumentID string `json:"document_id"`
	TopicID    string `json:"topic_id"`
}

// Classification collects validated per-document assignments at the membership join.
type Classification struct {
	Assignments []Assignment `json:"assignments"`
}

// DecodeJSON rejects unknown fields and trailing JSON values so malformed input
// does not silently become an apparently valid configuration or classification.
func DecodeJSON(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		if err == nil {
			return fmt.Errorf("unexpected trailing JSON value")
		}
		return err
	}
	return nil
}

// Load reads only direct .txt children, sorted by filename by os.ReadDir.
// README files and the expected-assignment answer key never enter model inputs.
func Load(directory string) (Dataset, error) {
	var dataset Dataset
	data, err := os.ReadFile(filepath.Join(directory, "topics.json"))
	if err != nil {
		return dataset, fmt.Errorf("read topics: %w", err)
	}
	var config struct {
		Topics []Topic `json:"topics"`
	}
	if err := DecodeJSON(data, &config); err != nil {
		return dataset, fmt.Errorf("decode topics: %w", err)
	}
	dataset.Topics = config.Topics
	dataset.TopicsSHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
	entries, err := os.ReadDir(filepath.Join(directory, "documents"))
	if err != nil {
		return dataset, fmt.Errorf("read document directory: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.EqualFold(filepath.Ext(entry.Name()), ".txt") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(directory, "documents", entry.Name()))
		if err != nil {
			return dataset, fmt.Errorf("read %s: %w", entry.Name(), err)
		}
		if !utf8.Valid(data) {
			return dataset, fmt.Errorf("document %s is not UTF-8", entry.Name())
		}
		text := strings.TrimSpace(strings.TrimPrefix(string(data), "\ufeff"))
		id := strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))
		dataset.Documents = append(dataset.Documents, Document{ID: id, Text: text})
		dataset.Sources = append(dataset.Sources, SourceFile{
			DocumentID: id,
			Filename:   filepath.ToSlash(filepath.Join("documents", entry.Name())),
			Bytes:      len(data),
			SHA256:     fmt.Sprintf("%x", sha256.Sum256(data)),
		})
	}
	return dataset, dataset.Validate()
}

// Validate checks all source data before inference. Topic sizes are unrestricted.
func (d Dataset) Validate() error {
	if len(d.Topics) == 0 || len(d.Documents) == 0 {
		return fmt.Errorf("dataset needs at least one topic and one document")
	}
	topics, documents := map[string]bool{}, map[string]bool{}
	for _, topic := range d.Topics {
		if strings.TrimSpace(topic.ID) == "" || strings.TrimSpace(topic.Name) == "" || strings.TrimSpace(topic.Description) == "" {
			return fmt.Errorf("topic ID, name, and description must be nonempty")
		}
		if topics[topic.ID] {
			return fmt.Errorf("duplicate topic ID %q", topic.ID)
		}
		topics[topic.ID] = true
	}
	for _, document := range d.Documents {
		if !utf8.ValidString(document.Text) {
			return fmt.Errorf("document %q is not UTF-8", document.ID)
		}
		if strings.TrimSpace(document.ID) == "" || strings.TrimSpace(document.Text) == "" {
			return fmt.Errorf("document ID and text must be nonempty")
		}
		if documents[document.ID] {
			return fmt.Errorf("duplicate document ID %q", document.ID)
		}
		documents[document.ID] = true
	}
	return nil
}

// ValidateClassification checks coverage and membership independently of the
// backend's JSON schema. Empty topics are valid and get an explicit report entry.
func (d Dataset) ValidateClassification(c Classification) error {
	documents, topics, seen := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, document := range d.Documents {
		documents[document.ID] = true
	}
	for _, topic := range d.Topics {
		topics[topic.ID] = true
	}
	for _, assignment := range c.Assignments {
		if !documents[assignment.DocumentID] {
			return fmt.Errorf("unknown document %q", assignment.DocumentID)
		}
		if !topics[assignment.TopicID] {
			return fmt.Errorf("unknown topic %q", assignment.TopicID)
		}
		if seen[assignment.DocumentID] {
			return fmt.Errorf("duplicate assignment for %q", assignment.DocumentID)
		}
		seen[assignment.DocumentID] = true
	}
	for _, document := range d.Documents {
		if !seen[document.ID] {
			return fmt.Errorf("missing assignment for %q", document.ID)
		}
	}
	return nil
}
