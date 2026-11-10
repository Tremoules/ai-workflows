package analysis

import (
	"context"
	"fmt"
	"strings"

	"ai_workflows/internal/lexical"
	"ai_workflows/internal/workflow"
)

// buildSourceAnalysisTasks is the reusable CPU side graph for T1 and
// T2. It consumes per-document preparation, independently of model summaries and
// topic routing. Input documents are already in canonical ID order.
func buildSourceAnalysisTasks(dataset Dataset, config lexical.Config) []task {
	tasks := []task{}
	prepareIDs, vectorIDs, documents := []string{}, []string{}, []string{}
	for _, document := range dataset.Documents {
		prepareIDs = append(prepareIDs, "prepare:"+document.ID)
		vectorIDs = append(vectorIDs, "vector:"+document.ID)
		documents = append(documents, document.ID)
	}
	tasks = append(tasks, task{
		ID:        "corpus",
		Resource:  workflow.CPU,
		DependsOn: prepareIDs,
		Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
			features := make([]lexical.Features, 0, len(prepareIDs))
			for _, id := range prepareIDs {
				features = append(features, *in[id].Prepared)
			}
			corpus, err := lexical.Statistics(ctx, features)
			return TaskOutput{Corpus: &corpus}, err
		},
	})
	for _, document := range dataset.Documents {
		prepareID := "prepare:" + document.ID
		tasks = append(tasks, task{
			ID:        "vector:" + document.ID,
			Resource:  workflow.CPU,
			DependsOn: []string{prepareID, "corpus"},
			Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
				vector, err := lexical.BuildVector(ctx, *in[prepareID].Prepared, *in["corpus"].Corpus)
				return TaskOutput{Vector: &vector}, err
			},
		})
	}
	batchIDs := []string{}
	for number, pairs := range lexical.PairBatches(documents, config.PairBatchSize) {
		id := fmt.Sprintf("pairs:%06d", number+1)
		batchIDs = append(batchIDs, id)
		needed := map[string]bool{}
		for _, pair := range pairs {
			needed["vector:"+pair.Left] = true
			needed["vector:"+pair.Right] = true
		}
		dependencies := []string{}
		for _, id := range vectorIDs {
			if needed[id] {
				dependencies = append(dependencies, id)
			}
		}
		tasks = append(tasks, task{
			ID:        id,
			Resource:  workflow.CPU,
			DependsOn: dependencies,
			Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
				vectors := map[string]lexical.Vector{}
				for id, output := range in {
					vectors[strings.TrimPrefix(id, "vector:")] = *output.Vector
				}
				batch, err := lexical.Compare(ctx, pairs, vectors, config)
				return TaskOutput{Pairs: &batch}, err
			},
		})
	}
	tasks = append(tasks, task{
		ID:        "overlap",
		Resource:  workflow.CPU,
		DependsOn: batchIDs,
		Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
			batches := make([]lexical.PairBatch, 0, len(batchIDs))
			for _, id := range batchIDs {
				batches = append(batches, *in[id].Pairs)
			}
			merged, err := lexical.Merge(ctx, batches, config)
			return TaskOutput{Pairs: &merged}, err
		},
	})
	return tasks
}
