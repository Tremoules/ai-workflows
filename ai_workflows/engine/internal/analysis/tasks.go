package analysis

import (
	"context"

	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
	"ai_workflows/internal/workflow"
)

// TaskOutput is a typed union of the domain outputs. Each task populates its
// documented field; consumers read only their declared dependency snapshots.
// No JSON encoding/decoding is used for communication between local tasks.
type TaskOutput struct {
	Prepared   *lexical.Features  `json:"prepared,omitempty"`
	Plan       *DocumentPlan      `json:"document_plan,omitempty"`
	Assignment *Assignment        `json:"assignment,omitempty"`
	Membership *Classification    `json:"membership,omitempty"`
	Summary    *Summary           `json:"summary,omitempty"`
	Corpus     *lexical.Corpus    `json:"corpus,omitempty"`
	Vector     *lexical.Vector    `json:"vector,omitempty"`
	Pairs      *lexical.PairBatch `json:"pairs,omitempty"`
	Terms      *TopicTerms        `json:"topic_terms,omitempty"`
	Lexical    *LexicalReport     `json:"lexical,omitempty"`
	Report     string             `json:"report,omitempty"`
}

// These aliases keep domain graph construction readable without losing typed outputs.
type task = workflow.Task[TaskOutput]

type inputs = workflow.Results[TaskOutput]

// buildInitialTasks exposes all source and lexical work before classification.
// A document summary depends on its own classification, never the membership gate.
func buildInitialTasks(dataset Dataset, model Generator, config lexical.Config, workflowConfig WorkflowConfig) []task {
	tasks := []task{}
	classifyIDs := []string{}
	for _, document := range dataset.Documents {
		prepareID, classifyID, summaryID := "prepare:"+document.ID, "classify:"+document.ID, "summarize:"+document.ID
		classifyIDs = append(classifyIDs, classifyID)
		preparation := task{ID: prepareID, Resource: workflow.CPU, Run: func(ctx context.Context, _ inputs) (TaskOutput, error) {
			// Optional spans separate lexical preparation from T2 chunk planning
			// inside one task; they are no-ops when metrics are disabled.
			end := metrics.StartSpan(ctx, SpanLexicalPrepare)
			prepared, err := lexical.Prepare(ctx, document.Text)
			end(err)
			if err != nil {
				return TaskOutput{}, err
			}
			output := TaskOutput{Prepared: &prepared}
			if workflowConfig.Topology == "T2" {
				end := metrics.StartSpan(ctx, SpanDocumentPlan)
				plan, err := planDocument(ctx, prepared.Text, workflowConfig)
				end(err)
				if err != nil {
					return TaskOutput{}, err
				}
				output.Plan = &plan
			}
			return output, nil
		}}
		if workflowConfig.Topology == "T2" {
			preparation.Expand = func(output TaskOutput) ([]task, error) {
				return buildDocumentTasks(document.ID, *output.Plan, workflowConfig, model), nil
			}
		}
		tasks = append(tasks, preparation)
		tasks = append(tasks, classificationTask(document.ID, dataset.Topics, prepareID, classifyID, model))
		if workflowConfig.Topology == "T1" {
			tasks = append(tasks, task{
				ID:        summaryID,
				Resource:  workflow.Inference,
				DependsOn: []string{prepareID, classifyID},
				Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
					source := Document{ID: document.ID, Text: in[prepareID].Prepared.Text}
					text, err := generate(ctx, model, "Summarize the document in 80-120 English words. Preserve important facts and limitations. Return plain prose without a heading.", source, nil)
					return TaskOutput{Summary: &Summary{document.ID, text}}, err
				},
			})
		}
	}
	tasks = append(tasks, buildSourceAnalysisTasks(dataset, config)...)
	tasks = append(tasks, task{
		ID:        "membership",
		Resource:  workflow.Coordination,
		DependsOn: classifyIDs,
		Run: func(_ context.Context, in inputs) (TaskOutput, error) {
			membership := Classification{Assignments: make([]Assignment, 0, len(classifyIDs))}
			for _, id := range classifyIDs {
				membership.Assignments = append(membership.Assignments, *in[id].Assignment)
			}
			if err := dataset.ValidateClassification(membership); err != nil {
				return TaskOutput{}, err
			}
			return TaskOutput{Membership: &membership}, nil
		},
		Expand: func(output TaskOutput) ([]task, error) {
			return buildTopicTasks(dataset, *output.Membership, model, config, workflowConfig), nil
		},
	})
	return tasks
}
