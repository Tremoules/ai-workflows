package analysis

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"

	"ai_workflows/internal/workflow"
)

// CostProfile is a frozen estimate snapshot, not live-run timing feedback.
type CostProfile struct {
	Name   string         `json:"name"`
	Units  string         `json:"units"`
	Costs  workflow.Costs `json:"costs"`
	Source string         `json:"source"`
	SHA256 string         `json:"sha256"`
}

// LoadCostProfile reads strict JSON in preflight and preserves exact byte identity.
func LoadCostProfile(path string) (CostProfile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return CostProfile{}, err
	}
	var input struct {
		Name  string         `json:"name"`
		Units string         `json:"units"`
		Costs workflow.Costs `json:"costs"`
	}
	if err := DecodeJSON(data, &input); err != nil {
		return CostProfile{}, err
	}
	profile := CostProfile{
		Name:   input.Name,
		Units:  input.Units,
		Costs:  input.Costs,
		SHA256: fmt.Sprintf("%x", sha256.Sum256(data)),
	}
	profile.Source, err = filepath.Abs(path)
	if err != nil {
		return CostProfile{}, err
	}
	return profile, profile.Validate()
}

func (p CostProfile) Validate() error {
	if p.Name == "" || p.Units != "ns" {
		return fmt.Errorf("cost profile needs a name and units=ns")
	}
	return p.Costs.Validate()
}

// priorityForecast models unresolved continuations without execution dependencies,
// answer-key access, eager chunking, or learning costs from measured durations.
func priorityForecast(dataset Dataset, config WorkflowConfig) func(inputs) map[string]int64 {
	c := config.CostProfile.Costs
	// One intermediate per level plus the root bounds any reduction path. Fixed
	// family costs also apply to coordination singletons/empty roots (an estimate).
	reduction := func(n int, groupCost, rootCost int64) int64 {
		cost := rootCost
		for n > config.GroupSize {
			n = 1 + (n-1)/config.GroupSize
			cost += groupCost
		}
		return cost
	}
	return func(outputs inputs) map[string]int64 {
		if _, completeGraph := outputs["membership"]; completeGraph {
			return map[string]int64{}
		}
		known := map[string]string{}
		populations := map[string]int{}
		for _, document := range dataset.Documents {
			if output, ok := outputs["classify:"+document.ID]; ok {
				known[document.ID] = output.Assignment.TopicID
				populations[output.Assignment.TopicID]++
			}
		}
		unknown := len(dataset.Documents) - len(known)
		greatest := 0
		for _, topic := range dataset.Topics {
			greatest = max(greatest, populations[topic.ID]+unknown)
		}
		topicCost := func(n int) int64 {
			if config.Topology == "T1" {
				return c.Combine
			}
			return reduction(n, c.TopicGroup, c.Combine)
		}
		tails := map[string]int64{"membership": max(topicCost(greatest)+c.Report, c.Terms+c.LexicalReport+c.Report), "overlap": c.LexicalReport + c.Report}
		for _, document := range dataset.Documents {
			n := greatest
			if topic, ok := known[document.ID]; ok {
				n = populations[topic] + unknown
			}
			continuation := topicCost(n) + c.Report
			tails["vector:"+document.ID] = c.Terms + c.LexicalReport + c.Report
			if config.Topology == "T1" {
				tails["summarize:"+document.ID] = continuation
				continue
			}
			if output, ok := outputs["prepare:"+document.ID]; ok && output.Plan != nil {
				tails["summarize:"+document.ID] = continuation
			} else {
				// Each source chunk has at least one byte, so source length is a
				// safe loose bound until scheduled preparation publishes its plan.
				maxChunks := max(1, len(document.Text))
				tails["classify:"+document.ID] = c.Chunk + reduction(maxChunks, c.DocumentGroup, c.Summarize) + continuation
			}
		}
		return tails
	}
}
