// Command ai-workflows runs the document analysis case study sequentially.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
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
// against the current directory; examples assume the ai_workflows module root.
func run() error {
	datasetPath := flag.String("dataset", "examples/document-analysis", "Directory containing topics.json and documents/*.txt")
	outputPath := flag.String("output", "output", "Parent directory for successful run artifacts")
	baseURL := flag.String("ollama-url", "http://localhost:11434", "Ollama server URL")
	modelName := flag.String("model", "qwen3:4b-instruct", "Local Ollama model")
	contextSize := flag.Int("context", 8192, "Context window in tokens, including source text and output")
	maxTokens := flag.Int("max-tokens", 1024, "Maximum generated tokens per model call")
	timeout := flag.Duration("timeout", 5*time.Minute, "Timeout per model request, for example 5m")
	lexicalDefaults := lexical.DefaultConfig()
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
	fmt.Printf("Mixed T1 sequential workflow: %d documents, %d topics, model %s\n", len(dataset.Documents), len(dataset.Topics), *modelName)
	result, err := analysis.RunWithConfig(ctx, dataset, client, lexicalConfig, func(id string) { fmt.Println("Running", id) })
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
