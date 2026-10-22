// Command ai-workflows runs the document analysis case study sequentially.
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
	"ai_workflows/internal/ollama"
)

// main keeps process exit handling separate from run so deferred cleanup runs.
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

// run configures a single sequential execution. Relative paths are resolved
// against the current directory; examples assume the ai_workflows/engine module root.
func run() error {
	datasetPath := flag.String("dataset", "../data/examples/document-analysis", "Directory containing topics.json and documents/*.txt")
	outputPath := flag.String("output", "../output/runs", "Parent directory for successful run artifacts")
	baseURL := flag.String("ollama-url", "http://localhost:11434", "Ollama server URL")
	modelName := flag.String("model", "qwen3:4b-instruct", "Local Ollama model")
	contextSize := flag.Int("context", 8192, "Context window in tokens, including source text and output")
	maxTokens := flag.Int("max-tokens", 1024, "Maximum generated tokens per model call")
	timeout := flag.Duration("timeout", 5*time.Minute, "Timeout per model request, for example 5m")
	lexicalDefaults := lexical.DefaultConfig()
	workflowDefaults := analysis.DefaultWorkflowConfig()
	executor := flag.String("executor", workflowDefaults.Executor, "Executor: sequential, masterWorker, forkJoin, or mapReducer (only sequential is implemented)")
	topology := flag.String("topology", workflowDefaults.Topology, "Workload topology: T1 or T2")
	chunkBytes := flag.Int("chunk-bytes", workflowDefaults.ChunkBytes, "T2 maximum UTF-8 source bytes per chunk")
	classificationBytes := flag.Int("classification-bytes", workflowDefaults.ClassificationBytes, "T2 maximum classification representation bytes")
	groupSize := flag.Int("group-size", workflowDefaults.GroupSize, "T2 maximum summaries per aggregation task (at least 2)")
	topTerms := flag.Int("top-terms", lexicalDefaults.TopTerms, "Maximum important terms per topic")
	overlap := flag.Float64("overlap-threshold", lexicalDefaults.OverlapThreshold, "Minimum cosine score for lexical overlap")
	duplicate := flag.Float64("duplicate-threshold", lexicalDefaults.DuplicateThreshold, "Minimum cosine score for potential duplicate candidates")
	pairBatch := flag.Int("pair-batch-size", lexicalDefaults.PairBatchSize, "Unique document comparisons per CPU task")
	maxPairs := flag.Int("max-pairs", lexicalDefaults.MaxReportedPairs, "Maximum highest-scoring pairs retained in reports")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flag.Args())
	}
	if *maxTokens >= *contextSize {
		return fmt.Errorf("-max-tokens must be smaller than -context to leave room for input")
	}
	lexicalConfig := lexical.Config{TopTerms: *topTerms, OverlapThreshold: *overlap, DuplicateThreshold: *duplicate, PairBatchSize: *pairBatch, MaxReportedPairs: *maxPairs}
	if err := lexicalConfig.Validate(); err != nil {
		return err
	}
	workflowConfig := analysis.WorkflowConfig{Executor: *executor, Topology: strings.ToUpper(strings.TrimSpace(*topology)), ChunkBytes: *chunkBytes, ClassificationBytes: *classificationBytes, GroupSize: *groupSize}
	if err := workflowConfig.Validate(); err != nil {
		return err
	}
	client, err := ollama.New(*baseURL, *modelName, *contextSize, *maxTokens, *timeout)
	if err != nil {
		return err
	}
	dataset, err := analysis.Load(*datasetPath)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	fmt.Printf("Mixed %s workflow, executor %s: %d documents, %d topics, model %s\n", workflowConfig.Topology, workflowConfig.Executor, len(dataset.Documents), len(dataset.Topics), *modelName)
	result, err := analysis.RunConfigured(ctx, dataset, client, lexicalConfig, workflowConfig, func(id string) { fmt.Println("Running", id) })
	if err != nil {
		return err
	}
	result.Inference = &analysis.InferenceSettings{URL: *baseURL, Model: *modelName, Context: *contextSize, MaxTokens: *maxTokens, Timeout: timeout.String()}
	directory, err := analysis.Save(*outputPath, result)
	if err != nil {
		return err
	}
	fmt.Printf("Completed %d tasks. Outputs: %s\n", len(result.Tasks), directory)
	return nil
}
