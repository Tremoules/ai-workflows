# Synthetic document analysis dataset

Six original English texts for developing the sequential workflow. These texts
were generated with Codex for this project; they are not sourced articles or
research evidence. Replace or supplement them with sourced documents for the
later case study. They deliberately use clear topics and similar lengths, rather
than difficult or ambiguous classification examples.

## Files and topics

`documents/` contains only UTF-8 plain-text inputs with neutral filenames. Each
document has a descriptive title and approximately 400-700 words. The title is
part of the input; filenames do not encode topic membership.

`topics.json` defines the three allowed topic IDs, names, and descriptions. It is
intended as input to classification. `expected_assignments.json` is a separate
answer key for evaluation: do not include it in classification prompts or infer
assignments from it during execution. JSON files have no comments so that Go's
standard JSON decoder can read them directly.

| Document | Subject | Expected topic |
| --- | --- | --- |
| doc01.txt | Solar energy | renewable_energy |
| doc02.txt | TCP | computer_networks |
| doc03.txt | The heart | human_biology |
| doc04.txt | Wind energy | renewable_energy |
| doc05.txt | UDP | computer_networks |
| doc06.txt | The lungs | human_biology |

The table is documentation for developers and is also excluded from model input.
Interleaving topics makes their order less suggestive of the intended grouping.

## Intended workflow

1. Load the six text files and allowed topics.
2. Classify each document into exactly one allowed topic.
3. Validate the classification and compare it with the separate answer key.
4. Summarize each document independently.
5. Combine document summaries into one summary per topic.
6. Assemble the topic summaries into a Markdown report in Go.

Suggested initial output lengths are 80-120 words per document summary and
150-200 words per topic summary. Configure generation limits to allow these
lengths: the initial client smoke test's 128-token output cap may be too small.
Check the full prompt against the configured context budget; word counts are
not token counts. These are development suggestions, not benchmark settings.

## Provenance

- Created: 2026-10-18.
- Authoring: original synthetic text generated with Codex for the PPC project.
- External sources: none used to author these development fixtures.
- Purpose: classification, dependency handling, summarization, and report assembly.
- Limitations: simplified educational descriptions, no citations, no images,
  no extraction issues, and no deliberately adversarial content. The biology
  texts describe general physiology and are not medical guidance.
