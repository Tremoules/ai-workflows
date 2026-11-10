package analysis

import (
	"fmt"
	"strconv"
	"strings"

	"ai_workflows/internal/workflow"
)

// mapReducePlan interprets shared task identities, without precomputing chunks,
// changing reduction groups, reading answer keys or using measured task costs.
func mapReducePlan(dataset Dataset, config WorkflowConfig) workflow.MapReducePlan[TaskOutput] {
	locate := func(task workflow.Descriptor) (workflow.MapPlacement, error) {
		family, id, _ := strings.Cut(task.ID, ":")
		place := func(phase, round int, name, kind, key string, routed bool) (workflow.MapPlacement, error) {
			return workflow.MapPlacement{
				Stage: workflow.Stage{
					Phase: phase,
					Round: round,
					Name:  name,
					Kind:  kind,
				},
				Key:    key,
				Routed: routed,
			}, nil
		}
		group := func(phase int, name string, routed bool) (workflow.MapPlacement, error) {
			offset := strings.LastIndex(id, ":level:")
			if offset < 0 {
				return workflow.MapPlacement{}, fmt.Errorf("invalid reduction identity %q", task.ID)
			}
			suffix := id[offset+len(":level:"):]
			levelText, _, _ := strings.Cut(suffix, ":")
			level, err := strconv.Atoi(levelText)
			if err != nil || level < 1 {
				return workflow.MapPlacement{}, fmt.Errorf("invalid reduction level %q", task.ID)
			}
			return place(phase, level, fmt.Sprintf("%s-%03d", name, level), "reduce", id[:offset], routed)
		}
		switch family {
		case "prepare", "classify":
			return place(0, 0, "document-map", "map", id, false)
		case "chunk":
			offset := strings.LastIndex(id, ":")
			if offset < 0 {
				break
			}
			return place(0, 0, "document-map", "map", id[:offset], false)
		case "summarize":
			if config.Topology == "T1" {
				return place(0, 0, "document-map", "map", id, false)
			}
			return place(2, 0, "document-roots", "reduce", id, false)
		case "document-group":
			return group(1, "document-reduce", false)
		case "membership", "corpus":
			return place(3, 0, "shuffle-and-corpus", "shuffle", "corpus", false)
		case "vector":
			return place(4, 0, "vector-map", "map", id, false)
		case "pairs":
			return place(5, 0, "pair-map", "map", id, false)
		case "terms":
			return place(6, 0, "lexical-reduce", "reduce", id, false)
		case "overlap":
			return place(6, 0, "lexical-reduce", "reduce", "corpus", false)
		case "topic-group":
			return group(6, "topic-reduce", true)
		case "combine":
			return place(7, 0, "topic-roots", "reduce", id, true)
		case "lexical-report", "report":
			return place(8, 0, "presentation", "presentation", "report", false)
		}
		return workflow.MapPlacement{}, fmt.Errorf("no map-reduce placement for %q", task.ID)
	}
	return workflow.MapReducePlan[TaskOutput]{
		Locate:      locate,
		ShuffleTask: "membership",
		Shuffle: func(output TaskOutput) ([]workflow.KeyGroup, error) {
			if output.Membership == nil {
				return nil, fmt.Errorf("shuffle requires validated membership")
			}
			if err := dataset.ValidateClassification(*output.Membership); err != nil {
				return nil, err
			}
			groups := groupDocuments(dataset, *output.Membership)
			shuffled := make([]workflow.KeyGroup, 0, len(dataset.Topics))
			for _, topic := range dataset.Topics {
				inputs := []string{}
				for _, document := range groups[topic.ID] {
					inputs = append(inputs, "summarize:"+document)
				}
				shuffled = append(shuffled, workflow.KeyGroup{Key: topic.ID, Inputs: inputs})
			}
			return shuffled, nil
		},
	}
}
