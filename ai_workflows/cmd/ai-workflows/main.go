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
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flag.Args())
	}
	if *maxTokens >= *contextSize {
		return fmt.Errorf("-max-tokens must be smaller than -context to leave room for input")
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
	fmt.Printf("Sequential workflow: %d documents, %d topics, model %s\n", len(dataset.Documents), len(dataset.Topics), *modelName)
	result, err := analysis.Run(ctx, dataset, client, func(id string) { fmt.Println("Running", id) })
	if err != nil {
		return err
	}
	directory, err := analysis.Save(*outputPath, result)
	if err != nil {
		return err
	}
	fmt.Printf("Completed %d tasks. Outputs: %s\n", len(result.Tasks), directory)
	return nil
}
