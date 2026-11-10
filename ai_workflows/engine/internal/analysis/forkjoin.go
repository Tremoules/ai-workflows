package analysis

import (
	"fmt"
	"strconv"
	"strings"

	"ai_workflows/internal/workflow"
)

// fixedForkPlan freezes lane ownership from canonical IDs, not observed costs,
// live classifications, completion order, or an answer key. Within a document or
// topic, every descendant stays on its branch lane even when other lanes are idle.
func fixedForkPlan(dataset Dataset, workers int) workflow.ForkPlan {
	documents, topics := map[string]int{}, map[string]int{}
	for index, document := range dataset.Documents {
		documents[document.ID] = index % workers
	}
	for index, topic := range dataset.Topics {
		topics[topic.ID] = index % workers
	}
	return workflow.ForkPlan{
		Regions: []string{"documents", "source-analysis-and-membership", "topics", "report"},
		Locate: func(task workflow.Descriptor) (workflow.Placement, error) {
			family, id, _ := strings.Cut(task.ID, ":")
			lookup := func(region int, owners map[string]int, id string) (workflow.Placement, error) {
				lane, ok := owners[id]
				if !ok {
					return workflow.Placement{}, fmt.Errorf("unknown fixed branch for %q", task.ID)
				}
				return workflow.Placement{Region: region, Partition: lane}, nil
			}
			switch family {
			case "prepare", "classify", "summarize":
				return lookup(0, documents, id)
			case "chunk":
				offset := strings.LastIndex(id, ":")
				if offset < 0 {
					break
				}
				return lookup(0, documents, id[:offset])
			case "document-group":
				offset := strings.LastIndex(id, ":level:")
				if offset < 0 {
					break
				}
				return lookup(0, documents, id[:offset])
			case "vector":
				return lookup(1, documents, id)
			case "pairs":
				index, err := strconv.Atoi(id)
				if err != nil || index < 1 {
					break
				}
				return workflow.Placement{Region: 1, Partition: (index - 1) % workers}, nil
			case "corpus", "overlap", "membership":
				return workflow.Placement{Region: 1, Partition: 0}, nil
			case "combine", "terms":
				return lookup(2, topics, id)
			case "topic-group":
				offset := strings.LastIndex(id, ":level:")
				if offset < 0 {
					break
				}
				return lookup(2, topics, id[:offset])
			case "lexical-report", "report":
				return workflow.Placement{Region: 3, Partition: 0}, nil
			}
			return workflow.Placement{}, fmt.Errorf("no fixed fork placement for %q", task.ID)
		},
	}
}
