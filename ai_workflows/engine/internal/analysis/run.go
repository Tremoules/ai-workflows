package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
	"ai_workflows/internal/workflow"
)

// Generator isolates inference transport from task construction and scheduling.
type Generator interface {
	Generate(context.Context, string, json.RawMessage) (string, error)
}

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

// InferenceSettings records the CLI's transport/generation configuration without
// introducing a dependency from the workflow domain to the Ollama package.
type InferenceSettings struct {
	URL       string `json:"url"`
	Model     string `json:"model"`
	Context   int    `json:"context"`
	MaxTokens int    `json:"max_tokens"`
	Timeout   string `json:"timeout"`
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

// These aliases keep domain graph construction readable without losing typed outputs.
type task = workflow.Task[TaskOutput]
type inputs = workflow.Results[TaskOutput]

// Run uses development lexical defaults. RunWithConfig exposes explicit settings.
func Run(ctx context.Context, dataset Dataset, model Generator, onStart func(string)) (Result, error) {
	return RunWithConfig(ctx, dataset, model, lexical.DefaultConfig(), onStart)
}

// RunWithConfig preserves the mixed T1 API for existing callers.
func RunWithConfig(ctx context.Context, dataset Dataset, model Generator, config lexical.Config, onStart func(string)) (Result, error) {
	return RunConfigured(ctx, dataset, model, config, DefaultWorkflowConfig(), onStart)
}

// RunConfigured selects sequential, pooled, fixed fork-join or MapReduce execution. Both topologies share CPU work,
// typed results, membership validation, and reports. Only inference aggregation
// and T2's explicit classification representation/chunk plan differ.
func RunConfigured(ctx context.Context, dataset Dataset, model Generator, config lexical.Config, workflowConfig WorkflowConfig, onStart func(string)) (result Result, runError error) {
	// CLI preflight is complete. Include repeated validation, canonicalization,
	// graph construction, and all scheduled work in the execution interval.
	recorder := metrics.FromContext(ctx)
	recorder.Begin()
	defer func() { recorder.Finish(ctx, runError) }()
	workflowConfig.Topology = strings.ToUpper(strings.TrimSpace(workflowConfig.Topology))
	result = Result{SchemaVersion: 2, Topology: workflowConfig.Topology, LexicalConfig: config, WorkflowConfig: workflowConfig}
	if err := workflowConfig.Validate(); err != nil {
		return result, err
	}
	if err := dataset.Validate(); err != nil {
		return result, err
	}
	if err := config.Validate(); err != nil {
		return result, err
	}
	if model == nil {
		return result, fmt.Errorf("model generator is required")
	}
	// Canonicalize a copy; callers retain ownership of their dataset ordering.
	dataset.Documents = append([]Document{}, dataset.Documents...)
	sort.Slice(dataset.Documents, func(i, j int) bool { return dataset.Documents[i].ID < dataset.Documents[j].ID })
	topicRoots := make([]string, 0, len(dataset.Topics))
	for _, topic := range dataset.Topics {
		topicRoots = append(topicRoots, "combine:"+topic.ID)
	}
	recorder.Configure("report", map[string][]string{"topic_summaries": topicRoots})
	tasks := buildInitialTasks(dataset, model, config, workflowConfig)
	onDispatch := func(descriptor workflow.Descriptor) {
		result.Execution = append(result.Execution, descriptor)
		if onStart != nil {
			onStart(descriptor.ID)
		}
	}
	var outputs inputs
	var err error
	// All concurrent executors receive the same frozen policy and forecast.
	// Each executor separately restricts which ready tasks it can dispatch.
	policy := workflow.ReadyPolicy[TaskOutput]{Name: workflowConfig.Policy, Costs: workflowConfig.CostProfile.Costs}
	if workflowConfig.Policy == "criticalPath" {
		policy.FutureTails = priorityForecast(dataset, workflowConfig)
	}
	if workflowConfig.Executor == "masterWorker" {
		outputs, err = workflow.ExecutePoolWithPolicy(ctx, tasks, workflowConfig.Workers, workflowConfig.InferenceLimit, policy, onDispatch)
	} else if workflowConfig.Executor == "forkJoin" {
		outputs, err = workflow.ExecuteForkJoinWithPolicy(ctx, tasks, workflowConfig.Workers, workflowConfig.InferenceLimit, fixedForkPlan(dataset, workflowConfig.Workers), policy, onDispatch)
	} else if workflowConfig.Executor == "mapReducer" {
		outputs, err = workflow.ExecuteMapReduceWithPolicy(ctx, tasks, workflowConfig.Workers, workflowConfig.InferenceLimit, mapReducePlan(dataset, workflowConfig), policy, onDispatch)
	} else {
		outputs, err = workflow.Execute(ctx, tasks, onDispatch)
	}
	if err == nil && workflowConfig.Executor != "sequential" {
		recorder.Joined()
	}
	result.Tasks = outputs
	if membership, ok := outputs["membership"]; ok {
		result.Classification = *membership.Membership
	}
	if err != nil {
		return result, err
	}
	for _, document := range dataset.Documents {
		result.DocumentSummaries = append(result.DocumentSummaries, *outputs["summarize:"+document.ID].Summary)
	}
	for _, topic := range dataset.Topics {
		result.TopicSummaries = append(result.TopicSummaries, *outputs["combine:"+topic.ID].Summary)
	}
	result.Lexical = *outputs["lexical-report"].Lexical
	result.Report = outputs["report"].Report
	return result, nil
}

// buildInitialTasks exposes all source and lexical work before classification.
// A document summary depends on its own classification, never the membership gate.
func buildInitialTasks(dataset Dataset, model Generator, config lexical.Config, workflowConfig WorkflowConfig) []task {
	tasks := []task{}
	classifyIDs := []string{}
	for _, document := range dataset.Documents {
		prepareID, classifyID, summaryID := "prepare:"+document.ID, "classify:"+document.ID, "summarize:"+document.ID
		classifyIDs = append(classifyIDs, classifyID)
		preparation := task{ID: prepareID, Resource: workflow.CPU, Run: func(ctx context.Context, _ inputs) (TaskOutput, error) {
			prepared, err := lexical.Prepare(ctx, document.Text)
			if err != nil {
				return TaskOutput{}, err
			}
			output := TaskOutput{Prepared: &prepared}
			if workflowConfig.Topology == "T2" {
				plan, err := planDocument(ctx, prepared.Text, workflowConfig)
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
			tasks = append(tasks, task{ID: summaryID, Resource: workflow.Inference, DependsOn: []string{prepareID, classifyID}, Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
				source := Document{ID: document.ID, Text: in[prepareID].Prepared.Text}
				text, err := generate(ctx, model, "Summarize the document in 80-120 English words. Preserve important facts and limitations. Return plain prose without a heading.", source, nil)
				return TaskOutput{Summary: &Summary{document.ID, text}}, err
			}})
		}
	}
	tasks = append(tasks, buildSourceAnalysisTasks(dataset, config)...)
	tasks = append(tasks, task{ID: "membership", Resource: workflow.Coordination, DependsOn: classifyIDs, Run: func(_ context.Context, in inputs) (TaskOutput, error) {
		membership := Classification{Assignments: make([]Assignment, 0, len(classifyIDs))}
		for _, id := range classifyIDs {
			membership.Assignments = append(membership.Assignments, *in[id].Assignment)
		}
		if err := dataset.ValidateClassification(membership); err != nil {
			return TaskOutput{}, err
		}
		return TaskOutput{Membership: &membership}, nil
	}, Expand: func(output TaskOutput) ([]task, error) {
		return buildTopicTasks(dataset, *output.Membership, model, config, workflowConfig), nil
	}})
	return tasks
}
