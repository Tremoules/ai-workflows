package analysis

import (
	"fmt"
	"strings"

	"ai_workflows/internal/lexical"
)

// tableText protects generated Markdown tables from source IDs containing pipes
// or line breaks. Source IDs are displayed, never interpreted as filesystem paths.
func tableText(text string) string {
	text = strings.Join(strings.Fields(text), " ")
	text = strings.ReplaceAll(text, "\\", "\\\\")
	for _, symbol := range []string{"|", "*", "_", "`", "[", "]", "<", ">"} {
		text = strings.ReplaceAll(text, symbol, "\\"+symbol)
	}
	return text
}

// renderReport assembles both branches deterministically without another model
// call. Scores/counts make the report's bounded findings inspectable.
func renderReport(topics []Topic, summaries []Summary, report LexicalReport, config lexical.Config) string {
	var out strings.Builder
	out.WriteString("# Document analysis\n\n## AI-generated topic summaries\n\n")
	for i, topic := range topics {
		fmt.Fprintf(&out, "### %s\n\n%s\n\n", tableText(topic.Name), summaries[i].Text)
	}
	out.WriteString("## Important terms per topic\n\nComputed from original source text using " + report.Algorithm + "; these are lexical weights, not model confidence.\n\n")
	for i, topic := range topics {
		fmt.Fprintf(&out, "### %s\n\n", tableText(topic.Name))
		terms := report.Topics[i].Terms
		if len(terms) == 0 {
			out.WriteString("No retained lexical terms for this topic.\n\n")
			continue
		}
		out.WriteString("| Term | Aggregate weight |\n| --- | ---: |\n")
		for _, term := range terms {
			fmt.Fprintf(&out, "| %s | %.6f |\n", tableText(term.Term), term.Score)
		}
		out.WriteString("\n")
	}
	out.WriteString("## Document lexical overlap\n\n")
	fmt.Fprintf(&out, "Compared %d unique document pairs across the whole corpus, including cross-topic pairs. %d met the overlap threshold %.3f. Showing at most %d highest-scoring pairs.\n\n", report.Findings.Compared, report.Findings.OverlapCount, config.OverlapThreshold, config.MaxReportedPairs)
	writePairs(&out, report.Findings.Pairs)
	out.WriteString("## Potential duplicate content for inspection\n\n")
	fmt.Fprintf(&out, "%d pairs met the candidate threshold %.3f. This is a lexical similarity flag, not proof of duplication, plagiarism, semantic equivalence, or factual accuracy. No documents were removed or reassigned.\n\n", report.Findings.DuplicateCount, config.DuplicateThreshold)
	writePairs(&out, report.DuplicateCandidates)
	return out.String()
}

// writePairs formats a stable, already-ranked top list, including an empty state.
func writePairs(out *strings.Builder, pairs []lexical.PairScore) {
	if len(pairs) == 0 {
		out.WriteString("No pairs met this threshold.\n\n")
		return
	}
	out.WriteString("| Document A | Document B | Cosine similarity |\n| --- | --- | ---: |\n")
	for _, pair := range pairs {
		fmt.Fprintf(out, "| %s | %s | %.6f |\n", tableText(pair.Left), tableText(pair.Right), pair.Score)
	}
	out.WriteString("\n")
}
