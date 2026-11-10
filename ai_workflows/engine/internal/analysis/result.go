package analysis

import (
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/workflow"
)

// Summary is a document or topic summary, identified by its source entity.
type Summary struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

// TopicTerms contains important source terms for one topic, including empty topics.
type TopicTerms struct {
	TopicID string           `json:"topic_id"`
	Terms   []lexical.Weight `json:"terms"`
}

// LexicalReport joins CPU findings without modifying source membership or AI input.
type LexicalReport struct {
	Algorithm           string              `json:"algorithm"`
	Topics              []TopicTerms        `json:"topics"`
	Findings            lexical.PairBatch   `json:"findings"`
	DuplicateCandidates []lexical.PairScore `json:"duplicate_candidates"`
}

// Result is schema version 2: typed task outputs, resolved dependencies, lexical
// configuration, and both report branches. Execution is an order, not a timeline.
type Result struct {
	SchemaVersion     int                          `json:"schema_version"`
	Topology          string                       `json:"topology"`
	LexicalConfig     lexical.Config               `json:"lexical_config"`
	WorkflowConfig    WorkflowConfig               `json:"workflow_config"`
	Inference         *InferenceSettings           `json:"inference,omitempty"`
	Classification    Classification               `json:"classification"`
	DocumentSummaries []Summary                    `json:"document_summaries"`
	TopicSummaries    []Summary                    `json:"topic_summaries"`
	Lexical           LexicalReport                `json:"lexical"`
	Tasks             workflow.Results[TaskOutput] `json:"tasks"`
	Execution         []workflow.Descriptor        `json:"execution_order"`
	Report            string                       `json:"report"`
}
