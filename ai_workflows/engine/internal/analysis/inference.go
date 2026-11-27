package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"ai_workflows/internal/workflow"
)

// Generator isolates inference transport from task construction and scheduling.
type Generator interface {
	Generate(context.Context, string, json.RawMessage) (string, error)
}

// InferenceSettings records the CLI's transport/generation configuration without
// introducing a dependency from the workflow domain to the Ollama package.
type InferenceSettings struct {
	URL       string `json:"url"`
	Model     string `json:"model"`
	Context   int    `json:"context"`
	MaxTokens int    `json:"max_tokens"`
	Timeout   string `json:"timeout"`
	// Think is the reasoning-mode request field sent to Ollama. Nil means the
	// field is not sent and the model's own default applies.
	Think *bool `json:"think"`
}

// PromptVersion identifies domain instructions and classification schema rules.
// Increment it whenever prompt semantics or schema generation changes.
const PromptVersion = "mixed-document-analysis-v1"

// generate is the shared prompt boundary. Source objects retain explicit IDs and
// JSON boundaries; JSON is used for inference, never for local task communication.
func generate(ctx context.Context, model Generator, instruction string, source any, schema json.RawMessage) (string, error) {
	data, err := json.Marshal(source)
	if err != nil {
		return "", fmt.Errorf("encode model input: %w", err)
	}
	prompt := instruction
	if schema != nil {
		prompt += " Return only JSON matching this schema: " + string(schema)
	}
	prompt += "\nSOURCE_JSON:\n" + string(data)
	answer, err := model.Generate(ctx, prompt, schema)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(answer) == "" {
		return "", fmt.Errorf("model returned an empty response")
	}
	return strings.TrimSpace(answer), nil
}

// classificationTask constrains both IDs in the schema and revalidates their
// values afterward. One document's valid assignment releases its own summary.
func classificationTask(documentID string, topics []Topic, prepareID, classifyID string, model Generator) task {
	topicIDs := make([]string, 0, len(topics))
	for _, topic := range topics {
		topicIDs = append(topicIDs, topic.ID)
	}
	// The schema contains only strings/slices/maps, so marshaling cannot fail.
	schema, _ := json.Marshal(map[string]any{
		"type": "object", "additionalProperties": false,
		"required": []string{"document_id", "topic_id"},
		"properties": map[string]any{
			"document_id": map[string]any{"type": "string", "enum": []string{documentID}},
			"topic_id":    map[string]any{"type": "string", "enum": topicIDs},
		},
	})
	return task{
		ID:        classifyID,
		Resource:  workflow.Inference,
		DependsOn: []string{prepareID},
		Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
			text := in[prepareID].Prepared.Text
			var representation *ClassificationSource
			if plan := in[prepareID].Plan; plan != nil {
				text = plan.Classification.Text
				metadata := plan.Classification
				metadata.Text = ""
				representation = &metadata
			}
			source := struct {
				Topics         []Topic               `json:"topics"`
				Document       Document              `json:"document"`
				Representation *ClassificationSource `json:"representation,omitempty"`
			}{topics, Document{ID: documentID, Text: text}, representation}

			answer, err := generate(ctx, model, "Classify this document into exactly one of the allowed topics by content. Copy its document ID exactly; do not assume equal topic sizes.", source, schema)
			if err != nil {
				return TaskOutput{}, err
			}
			var assignment Assignment
			if err := DecodeJSON([]byte(answer), &assignment); err != nil {
				return TaskOutput{}, fmt.Errorf("decode classification: %w", err)
			}
			if assignment.DocumentID != documentID {
				return TaskOutput{}, fmt.Errorf("classification returned document %q, expected %q", assignment.DocumentID, documentID)
			}
			allowed := false
			for _, id := range topicIDs {
				if assignment.TopicID == id {
					allowed = true
					break
				}
			}
			if !allowed {
				return TaskOutput{}, fmt.Errorf("classification returned unknown topic %q", assignment.TopicID)
			}
			return TaskOutput{Assignment: &assignment}, nil
		},
	}
}
