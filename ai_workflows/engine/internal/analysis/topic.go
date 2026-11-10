package analysis

import (
	"context"

	"ai_workflows/internal/lexical"
	"ai_workflows/internal/workflow"
)

// buildTopicTasks is called by the coordinator after membership validation. Its
// complete batch is validated before any new task executes. Only a topic's own
// summaries/vectors become its dependencies, preserving future parallel overlap.
func buildTopicTasks(dataset Dataset, membership Classification, model Generator, config lexical.Config, workflowConfig WorkflowConfig) []task {
	groups := groupDocuments(dataset, membership)
	tasks := []task{}
	termIDs, combineIDs := []string{}, []string{}
	for _, topic := range dataset.Topics {
		ids := groups[topic.ID]
		summaryDependencies, vectorDependencies := []string{"membership"}, []string{"membership"}
		for _, id := range ids {
			summaryDependencies = append(summaryDependencies, "summarize:"+id)
			vectorDependencies = append(vectorDependencies, "vector:"+id)
		}
		combineID, termsID := "combine:"+topic.ID, "terms:"+topic.ID
		combineIDs = append(combineIDs, combineID)
		termIDs = append(termIDs, termsID)
		resource := workflow.Inference
		if len(ids) == 0 {
			resource = workflow.Coordination
		}
		if workflowConfig.Topology == "T2" {
			children := append([]string{}, summaryDependencies[1:]...)
			tasks = append(tasks, buildReductionTree("topic-group:"+topic.ID, combineID, children, reductionSubject{
				Kind:  "topic",
				ID:    topic.ID,
				Topic: &topic,
			}, workflowConfig.GroupSize, []string{"membership"}, model)...)
		} else {
			tasks = append(tasks, task{
				ID:        combineID,
				Resource:  resource,
				DependsOn: summaryDependencies,
				Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
					text := "No documents were assigned to this topic."
					if len(ids) > 0 {
						summaries := make([]Summary, 0, len(ids))
						for _, id := range ids {
							summaries = append(summaries, *in["summarize:"+id].Summary)
						}
						source := struct {
							Topic     Topic     `json:"topic"`
							Summaries []Summary `json:"summaries"`
						}{topic, summaries}
						var err error
						text, err = generate(ctx, model, "Combine the document summaries into one coherent topic summary of 150-200 English words. Explain connections and differences using only supplied facts. Return plain prose without a heading.", source, nil)
						if err != nil {
							return TaskOutput{}, err
						}
					}
					return TaskOutput{Summary: &Summary{topic.ID, text}}, nil
				},
			})
		}
		tasks = append(tasks, task{
			ID:        termsID,
			Resource:  workflow.CPU,
			DependsOn: vectorDependencies,
			Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
				vectors := make([]lexical.Vector, 0, len(ids))
				for _, id := range ids {
					vectors = append(vectors, *in["vector:"+id].Vector)
				}
				terms, err := lexical.ImportantTerms(ctx, vectors, config.TopTerms)
				return TaskOutput{Terms: &TopicTerms{topic.ID, terms}}, err
			},
		})
	}
	lexicalDependencies := append([]string{"overlap"}, termIDs...)
	tasks = append(tasks, task{
		ID:        "lexical-report",
		Resource:  workflow.Coordination,
		DependsOn: lexicalDependencies,
		Run: func(_ context.Context, in inputs) (TaskOutput, error) {
			report := LexicalReport{
				Algorithm:           lexical.Version,
				Topics:              []TopicTerms{},
				Findings:            *in["overlap"].Pairs,
				DuplicateCandidates: []lexical.PairScore{},
			}
			for _, id := range termIDs {
				report.Topics = append(report.Topics, *in[id].Terms)
			}
			for _, pair := range report.Findings.Pairs {
				if pair.Score >= config.DuplicateThreshold {
					report.DuplicateCandidates = append(report.DuplicateCandidates, pair)
				}
			}
			return TaskOutput{Lexical: &report}, nil
		},
	})
	reportDependencies := append([]string{"lexical-report"}, combineIDs...)
	tasks = append(tasks, task{
		ID:        "report",
		Resource:  workflow.Coordination,
		DependsOn: reportDependencies,
		Run: func(_ context.Context, in inputs) (TaskOutput, error) {
			summaries := make([]Summary, 0, len(combineIDs))
			for _, id := range combineIDs {
				summaries = append(summaries, *in[id].Summary)
			}
			return TaskOutput{Report: renderReport(dataset.Topics, summaries, *in["lexical-report"].Lexical, config)}, nil
		},
	})
	return tasks
}

// groupDocuments preserves configured topic keys (including empty topics) and
// canonical document order, independently of classification completion arrival.
func groupDocuments(dataset Dataset, membership Classification) map[string][]string {
	routing := map[string]string{}
	for _, assignment := range membership.Assignments {
		routing[assignment.DocumentID] = assignment.TopicID
	}
	groups := map[string][]string{}
	for _, topic := range dataset.Topics {
		groups[topic.ID] = []string{}
	}
	for _, document := range dataset.Documents {
		key := routing[document.ID]
		groups[key] = append(groups[key], document.ID)
	}
	return groups
}
