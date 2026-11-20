package analysis

import "ai_workflows/internal/workflow"

// Metric definitions owned by the domain. The metrics package aggregates generic
// intervals; run records select these names to build CPU/lexical and Ollama views.
const (
	// MilestoneTopicSummaries completes when every topic root publishes.
	MilestoneTopicSummaries = "topic_summaries"
	// MilestoneSourceLexical completes when every initially scheduled CPU task
	// (prepare, corpus, vector, pairs, overlap) has successfully published.
	MilestoneSourceLexical = "source_lexical"
	// MilestoneLexicalReport completes when lexical-report publishes; it can wait
	// for membership because per-topic terms tasks depend on classification.
	MilestoneLexicalReport = "lexical_report"

	// SpanLexicalPrepare times lexical.Prepare inside prepare:<id> (T1 and T2).
	SpanLexicalPrepare = "lexical_prepare"
	// SpanDocumentPlan times T2 chunk planning inside prepare:<id>.
	SpanDocumentPlan = "t2_document_plan"

	// CPUResource and InferenceResource select view membership by task resource.
	CPUResource       = string(workflow.CPU)
	InferenceResource = string(workflow.Inference)
)

// milestones lists expected IDs from the initial graph, so an early-finishing
// branch (for example overlap with no pair batches) cannot mark readiness.
func milestones(initial []task, topicRoots []string) map[string][]string {
	source := []string{}
	for _, t := range initial {
		if workflow.Describe(t).Resource == workflow.CPU {
			source = append(source, t.ID)
		}
	}
	return map[string][]string{
		MilestoneTopicSummaries: topicRoots,
		MilestoneSourceLexical:  source,
		MilestoneLexicalReport:  {"lexical-report"},
	}
}
