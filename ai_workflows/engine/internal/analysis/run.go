package analysis

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
	"ai_workflows/internal/workflow"
)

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
