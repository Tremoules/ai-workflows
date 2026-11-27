package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
	"ai_workflows/internal/metrics"
	"ai_workflows/internal/ollama"
	"ai_workflows/internal/runrecord"
)

// run configures one execution and run record. Relative paths are resolved
// against the current directory; examples assume the ai_workflows/engine module root.
func run() error {
	datasetPath := flag.String("dataset", "../data/examples/document-analysis", "Directory containing topics.json and documents/*.txt")
	outputPath := flag.String("output", "../output/runs", "Parent directory for successful run artifacts")

	baseURL := flag.String("ollama-url", "http://localhost:11434", "Ollama server URL")
	modelName := flag.String("model", "qwen3:4b-instruct", "Local Ollama model")
	contextSize := flag.Int("context", 8192, "Context window in tokens, including source text and output")
	maxTokens := flag.Int("max-tokens", 1024, "Maximum generated tokens per model call")
	timeout := flag.Duration("timeout", 5*time.Minute, "Timeout per model request, for example 5m")
	thinkMode := flag.String("think", "", "Reasoning mode sent to Ollama: true or false; empty omits the field (model default)")

	lexicalDefaults := lexical.DefaultConfig()
	workflowDefaults := analysis.DefaultWorkflowConfig()
	policyName := flag.String("policy", workflowDefaults.Policy, "Ready policy: fifo or criticalPath (concurrent executors)")
	costPath := flag.String("cost-profile", "", "Frozen JSON family estimates required for criticalPath")
	executor := flag.String("executor", workflowDefaults.Executor, "Executor: sequential, masterWorker, forkJoin, or mapReducer (all support T1 and T2)")
	workers := flag.Int("workers", workflowDefaults.Workers, "Concurrent task worker goroutines (sequential requires 1)")
	inferenceLimit := flag.Int("inference-limit", workflowDefaults.InferenceLimit, "Maximum concurrently admitted inference tasks (separate from Ollama server parallelism)")
	topology := flag.String("topology", workflowDefaults.Topology, "Workload topology: T1 or T2")
	chunkBytes := flag.Int("chunk-bytes", workflowDefaults.ChunkBytes, "T2 maximum UTF-8 source bytes per chunk")
	classificationBytes := flag.Int("classification-bytes", workflowDefaults.ClassificationBytes, "T2 maximum classification representation bytes")
	groupSize := flag.Int("group-size", workflowDefaults.GroupSize, "T2 maximum summaries per aggregation task (at least 2)")

	topTerms := flag.Int("top-terms", lexicalDefaults.TopTerms, "Maximum important terms per topic")
	overlap := flag.Float64("overlap-threshold", lexicalDefaults.OverlapThreshold, "Minimum cosine score for lexical overlap")
	duplicate := flag.Float64("duplicate-threshold", lexicalDefaults.DuplicateThreshold, "Minimum cosine score for potential duplicate candidates")
	pairBatch := flag.Int("pair-batch-size", lexicalDefaults.PairBatchSize, "Unique document comparisons per CPU task")
	maxPairs := flag.Int("max-pairs", lexicalDefaults.MaxReportedPairs, "Maximum highest-scoring pairs retained in reports")

	measure := flag.Bool("metrics", false, "Collect workflow metrics and suppress live task output")

	flag.Parse()

	setupStart := time.Now()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flag.Args())
	}
	think, err := parseThink(*thinkMode)
	if err != nil {
		return err
	}
	if *maxTokens >= *contextSize {
		return fmt.Errorf("-max-tokens must be smaller than -context to leave room for input")
	}

	lexicalConfig := lexical.Config{
		TopTerms:           *topTerms,
		OverlapThreshold:   *overlap,
		DuplicateThreshold: *duplicate,
		PairBatchSize:      *pairBatch,
		MaxReportedPairs:   *maxPairs,
	}
	if err := lexicalConfig.Validate(); err != nil {
		return err
	}
	workflowConfig := analysis.WorkflowConfig{
		Policy:              *policyName,
		Workers:             *workers,
		InferenceLimit:      *inferenceLimit,
		Executor:            *executor,
		Topology:            strings.ToUpper(strings.TrimSpace(*topology)),
		ChunkBytes:          *chunkBytes,
		ClassificationBytes: *classificationBytes,
		GroupSize:           *groupSize,
	}
	if *costPath != "" {
		profile, err := analysis.LoadCostProfile(*costPath)
		if err != nil {
			return err
		}
		workflowConfig.CostProfile = profile
	}
	if err := workflowConfig.Validate(); err != nil {
		return err
	}

	client, err := ollama.New(*baseURL, *modelName, *contextSize, *maxTokens, *timeout)
	if err != nil {
		return err
	}
	client.WithThink(think)
	dataset, err := analysis.Load(*datasetPath)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	inference := analysis.InferenceSettings{
		URL:       *baseURL,
		Model:     *modelName,
		Context:   *contextSize,
		MaxTokens: *maxTokens,
		Timeout:   timeout.String(),
		Think:     think,
	}
	config, err := runrecord.Resolve(workflowConfig, lexicalConfig, inference, *datasetPath, *outputPath, os.Args[1:], *measure)
	if err != nil {
		return err
	}
	software, environment := runrecord.LocalMetadata(ctx)
	backend := client.Metadata(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	writer, err := runrecord.Create(runrecord.Manifest{
		Identity:    runrecord.Identity{StartedAt: setupStart.UTC()},
		Config:      config,
		Inputs:      runrecord.Fingerprint(dataset),
		Software:    software,
		Environment: environment,
		Backend:     backend,
	})
	if err != nil {
		return err
	}

	var recorder *metrics.Recorder
	var progress func(string)
	var setupElapsed time.Duration
	if *measure {
		recorder = metrics.New(nil)
		ctx = metrics.WithRecorder(ctx, recorder)
		setupElapsed = time.Since(setupStart)
	} else {
		progress = func(id string) { fmt.Println("Running", id) }
	}
	result, workflowError := analysis.RunConfigured(ctx, dataset, client, config.Lexical, config.Workflow, progress)
	var snapshot metrics.Snapshot
	if recorder != nil {
		snapshot = recorder.Snapshot()
	}
	finalError := writer.Finalize(result, snapshot, workflowError, setupElapsed)

	// Print after the setup, workflow, and artifact-save intervals have ended.
	fmt.Printf("Mixed %s workflow, executor %s: %d documents, %d topics, model %s\n", workflowConfig.Topology, workflowConfig.Executor, len(dataset.Documents), len(dataset.Topics), *modelName)
	fmt.Printf("Execution: workers=%d inference-limit=%d\n", config.Workflow.Workers, config.Workflow.InferenceLimit)
	fmt.Printf("Policy: %s; cost profile: %s\n", config.Workflow.Policy, config.Workflow.CostProfile.Name)
	fmt.Printf("Inference: context=%d max-tokens=%d timeout=%s think=%s temperature=0 residency=uncontrolled\n", config.Inference.Context, config.Inference.MaxTokens, config.Inference.Timeout, describeThink(config.Inference.Think))
	fmt.Printf("T2 parameters (applicable=%t): chunk-bytes=%d classification-bytes=%d group-size=%d\n", config.T2ParametersApplicable, config.Workflow.ChunkBytes, config.Workflow.ClassificationBytes, config.Workflow.GroupSize)
	fmt.Printf("CPU: top-terms=%d overlap=%.3f duplicate=%.3f pair-batch=%d max-pairs=%d\n", config.Lexical.TopTerms, config.Lexical.OverlapThreshold, config.Lexical.DuplicateThreshold, config.Lexical.PairBatchSize, config.Lexical.MaxReportedPairs)
	fmt.Printf("Run directory: %s\n", writer.Directory)

	duration := snapshot.WorkflowMakespanNS
	if workflowError != nil {
		duration = snapshot.TimeToFailureNS
	}
	if duration != nil {
		fmt.Printf("Workflow elapsed: %s; completed=%d registered=%d HTTP attempts=%d accepted=%d\n", time.Duration(*duration), snapshot.Completed, snapshot.Registered, snapshot.HTTPAttempts, snapshot.AcceptedResponses)
	}
	if finalError == nil {
		fmt.Printf("Saved run.json, results.json, report.md in %s\n", writer.Directory)
	}
	return finalError
}

// parseThink maps the -think flag to the request field: "" omits it.
func parseThink(value string) (*bool, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "":
		return nil, nil
	case "true":
		think := true
		return &think, nil
	case "false":
		think := false
		return &think, nil
	}
	return nil, fmt.Errorf("-think must be true, false, or empty, got %q", value)
}

// describeThink prints the recorded mode for the console summary.
func describeThink(think *bool) string {
	if think == nil {
		return "model-default"
	}
	return fmt.Sprintf("%t", *think)
}
