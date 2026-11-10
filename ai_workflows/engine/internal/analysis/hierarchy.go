package analysis

import (
	"context"
	"fmt"
	"strings"

	"ai_workflows/internal/workflow"
)

// reductionSubject distinguishes source hierarchy semantics without coupling the
// tree builder to execution policy. Topic metadata is absent for document reduction.
type reductionSubject struct {
	Kind  string `json:"kind"`
	ID    string `json:"id"`
	Topic *Topic `json:"topic,omitempty"`
}

// buildReductionTree creates deterministic consecutive groups with bounded fan-in.
// Its input IDs are canonically ordered. All grouping is planned before execution;
// no adaptive regrouping or combination of whichever results finish first occurs.
func buildReductionTree(prefix, rootID string, leaves []string, subject reductionSubject, groupSize int, gate []string, model Generator) []task {
	tasks := []task{}
	current := append([]string{}, leaves...)
	for level := 1; len(current) > groupSize; level++ {
		next := []string{}
		for start := 0; start < len(current); {
			end := start + min(groupSize, len(current)-start)
			id := fmt.Sprintf("%s:level:%03d:group:%06d", prefix, level, len(next)+1)
			group := append([]string{}, current[start:end]...)
			tasks = append(tasks, reductionTask(id, id, group, subject, gate, false, model))
			next = append(next, id)
			start = end
		}
		current = next
	}
	tasks = append(tasks, reductionTask(rootID, subject.ID, current, subject, gate, true, model))
	return tasks
}

// reductionTask is a local join. Single-input nodes pass through in Go; an empty
// topic emits the same explanation as T1. Other nodes call the model using only
// their assigned summaries. Group names and order are preserved in artifacts.
func reductionTask(id, outputID string, children []string, subject reductionSubject, gate []string, final bool, model Generator) task {
	dependencies := append(append([]string{}, gate...), children...)
	resource := workflow.Inference
	if len(children) < 2 {
		resource = workflow.Coordination
	}
	return task{
		ID:        id,
		Resource:  resource,
		DependsOn: dependencies,
		Run: func(ctx context.Context, in inputs) (TaskOutput, error) {
			text := "No documents were assigned to this topic."
			switch len(children) {
			case 0:
			case 1:
				text = in[children[0]].Summary.Text
			default:
				summaries := make([]Summary, 0, len(children))
				for _, child := range children {
					summaries = append(summaries, *in[child].Summary)
				}
				source := struct {
					Subject   reductionSubject `json:"subject"`
					Summaries []Summary        `json:"summaries"`
				}{subject, summaries}
				length := "80-120"
				if final && subject.Kind == "topic" {
					length = "150-200"
				}
				instruction := "Combine these " + subject.Kind + " source summaries into one coherent summary of " + length + " English words. Preserve important facts and limitations without inventing facts. Return plain prose without a heading."
				var err error
				text, err = generate(ctx, model, instruction, source, nil)
				if err != nil {
					return TaskOutput{}, err
				}
			}
			return TaskOutput{Summary: &Summary{outputID, text}}, nil
		},
	}
}

// buildDocumentTasks is the preparation expansion for T2. Each chunk waits only
// for its own document's classification. The final document root uses the same
// summarize:<id> identity consumed by topic builders and result collection in T1.
func buildDocumentTasks(documentID string, plan DocumentPlan, config WorkflowConfig, model Generator) []task {
	tasks := []task{}
	leaves := make([]string, 0, len(plan.Chunks))
	for _, chunk := range plan.Chunks {
		id := fmt.Sprintf("chunk:%s:%06d", documentID, chunk.Index)
		leaves = append(leaves, id)
		resource := workflow.Inference
		if strings.TrimSpace(chunk.Text) == "" {
			resource = workflow.Coordination
		}
		tasks = append(tasks, task{
			ID:        id,
			Resource:  resource,
			DependsOn: []string{"classify:" + documentID},
			Run: func(ctx context.Context, _ inputs) (TaskOutput, error) {
				// Whitespace-only chunks preserve exact source coverage but need no model call.
				text := ""
				if strings.TrimSpace(chunk.Text) != "" {
					source := struct {
						DocumentID string `json:"document_id"`
						Chunk      Chunk  `json:"chunk"`
					}{documentID, chunk}
					var err error
					text, err = generate(ctx, model, "Summarize this document chunk in 60-100 English words using only its content. Preserve important facts and limitations. Return plain prose without a heading.", source, nil)
					if err != nil {
						return TaskOutput{}, err
					}
				}
				return TaskOutput{Summary: &Summary{id, text}}, nil
			},
		})
	}
	return append(tasks, buildReductionTree("document-group:"+documentID, "summarize:"+documentID, leaves, reductionSubject{Kind: "document", ID: documentID}, config.GroupSize, nil, model)...)
}
