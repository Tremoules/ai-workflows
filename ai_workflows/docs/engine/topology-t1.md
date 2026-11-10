# T1 topology: direct document and topic analysis

Back to the [general engine overview](../engine.md).

For the complete startup-to-persistence path and package internals, see the
[full code walkthrough](code-walkthrough.md).

This guide describes the T1 task graph shared by all four executors.
[T2](topology-t2.md) uses explicit chunks and reduction trees instead of direct
summary aggregation. The original all-document classification phase has been
replaced by per-document inference, a CPU lexical branch and coordinator-side
topic registration. Source links below identify the implementing functions.

## Entry point and configuration

From `ai_workflows/engine/`:

```sh
go run ./cmd/ai-workflows -executor sequential -topology T1
go run ./cmd/ai-workflows -executor masterWorker -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -help
```

[CLI run](../../engine/cmd/ai-workflows/run.go#L21) parses transport/generation, executor, topology, and lexical settings, validates
configuration, loads the dataset, attaches Ctrl+C cancellation, runs mixed T1, and
saves a successful result. The [README](../../README.md#configuration) lists defaults.
The client does not download models, alter server parallelism, or warm up a model.
`sequential` is the default executor and T1 is the default topology; use `-topology T1` explicitly or `-topology T2` for the other
reference. Concurrent executors use `-workers` and `-inference-limit`; sequential requires both to be 1. See the [strategy and policy matrix](code-walkthrough.md#reading-map-and-terminology) for all supported combinations.

[Load](../../engine/internal/analysis/dataset.go#L77) reads `topics.json` and direct UTF-8 `.txt` children of `documents/`.
Unknown JSON fields, trailing values, empty datasets/fields, duplicate IDs, and
invalid source UTF-8 are rejected. The answer key is never loaded by the program.
[RunConfigured](../../engine/internal/analysis/run.go#L27) copies and sorts documents by ID; configured topic order remains the
presentation order. CPU preparation happens in tasks, not eagerly during loading.

## Shared engine contracts

All executors use the [task/result contracts](../engine.md#task-and-result-contracts)
and [dependency management](../engine.md#dependency-management). The payload is
`analysis.TaskOutput`: prepared features, assignments, membership, summaries,
corpus/vector data, pair findings, topic terms, lexical report and Markdown.

After membership, coordinator-side expansion atomically registers topic and
report work. The [sequential guide](sequential.md) describes definition-order
traversal; [pool](persistent-pool.md), [fork-join](fixed-fork-join.md) and
[MapReduce](map-reduce.md) describe their own scheduling. The graph, dependency
inputs and task bodies in this guide are shared across them.

## Initial graph

[buildInitialTasks](../../engine/internal/analysis/tasks.go#L34) registers these task families:

| ID | Resource | Dependencies |
| --- | --- | --- |
| `prepare:d` | CPU | Loaded document, captured as source input |
| `classify:d` | Inference | `prepare:d` |
| `summarize:d` | Inference | `prepare:d`, `classify:d` |
| `corpus` | CPU | Every `prepare:*` |
| `vector:d` | CPU | `prepare:d`, `corpus` |
| `pairs:NNNNNN` | CPU | Only vectors used by that batch |
| `overlap` | CPU | Every pair batch; no batches for one document |
| `membership` | Coordination | Every `classify:*` |

Definitions put preparation, classification, and summary consecutively for each
sorted document. This makes the sequential order `prepare:doc01`,
`classify:doc01`, `summarize:doc01`, then the next document. There is no global
classification-to-summary barrier. Future dispatchers can overlap ready branches.

[classificationTask](../../engine/internal/analysis/inference.go#L55) sends one document plus allowed topics. Its JSON schema enumerates the
exact document ID and valid topic IDs. Returned JSON is independently decoded and
validated; missing/wrong IDs or extra fields fail before that document summary.
Summary prompts request 80-120 words and receive only that document's prepared text.
The same model tag is used across all inference tasks in a run.

The `membership` join validates total coverage and registers topic-specific work.
The registered graph follows actual classifications, without consulting expected
labels or assuming two documents per topic.

## Late-bound topic and report tasks

[buildTopicTasks](../../engine/internal/analysis/topic.go#L13) registers one atomic batch after membership finalization:

| ID | Resource | Dependencies and output |
| --- | --- | --- |
| `combine:t` | Inference, or coordination when empty | Membership plus that topic's document summaries; 150-200-word topic prose or fixed empty-topic explanation |
| `terms:t` | CPU | Membership plus that topic's source vectors; top important terms |
| `lexical-report` | Coordination | Overlap findings and all topic-term results |
| `report` | Coordination | Lexical report and all topic summaries |

A topic never receives another topic's summary. Combining uses summaries rather
than original full documents. Empty topics still have explicit tasks and report
sections, but make no model request. Presentation order is independent of model
assignment response order or future completion order.

## CPU source analysis

[Prepare](../../engine/internal/lexical/features.go#L64) preserves model-readable case/punctuation and separately produces filtered
lexical counts. [Statistics](../../engine/internal/lexical/features.go#L97) reduces per-document presence into corpus document
frequencies. [BuildVector](../../engine/internal/lexical/features.go#L112) computes smoothed TF-IDF and L2-normalized sparse vectors.
[Compare](../../engine/internal/lexical/pairs.go#L66) handles canonical pairs in fixed batches; [Merge](../../engine/internal/lexical/pairs.go#L102) retains exact counts
and bounded global top-K findings. Topic terms sum normalized source weights.

The reusable [CPU task builder](../../engine/internal/analysis/cpu.go#L15) keeps this side
graph independent of inference, shared with T2.

The [lexical README](../../engine/internal/lexical/README.md) fixes the versioned algorithms,
stop-word behavior, zero-vector rules, score ties, and storage limitations. CPU
corpus-statistics synchronization does not block the model branch. Source analysis
uses no embeddings/model calls and never removes documents from summarization.

[renderReport](../../engine/internal/analysis/report.go#L23) joins the four report sections: AI topic summaries, important terms,
lexical overlap, and potential duplicate candidates. Similarity scores are lexical
heuristics for inspection, not proof of duplication or summary correctness.

## Input budgeting and transport

[Generate](../../engine/internal/ollama/generate.go#L28) uses reusable HTTP transport, a per-request timeout, and request context.
It sends `/api/generate` with streaming disabled, temperature zero, explicit
context/output limits, and a schema for classification. Blank, incomplete, malformed,
HTTP/backend-error, and output-limit responses fail the task.

Before HTTP, the client checks UTF-8 bytes of the task/system prompts against
`context - max_tokens - 512`. The reserve is template headroom; this conservative
proxy is not an exact tokenizer or a guarantee for every model/backend template.
T1 does not truncate or chunk sources, silently omit topic inputs, or retry requests.
Oversized inputs fail with a budget message. Requested word counts remain prompt
instructions, not enforced output lengths.

## Artifacts and task counts

[Result](../../engine/internal/analysis/result.go#L30) is schema version 2. The run-record
writer reserves a fresh `../output/runs/run-*` directory; the analysis saver writes
`results.json` and `report.md` there, rejecting an incomplete report. Standalone
[Save](../../engine/internal/analysis/save.go#L15) callers can still create a fresh
domain-output folder without a manifest. Results contain
classification, document/topic summaries, CPU findings/settings, inference settings
from the CLI, typed per-task outputs, and resolved dependency/resource descriptors
in execution order. Timing data lives in the separate schema-1 `run.json`. Saving
is not transactional across all three artifacts;
a filesystem error can leave partial artifacts, but older run folders are untouched.

For D documents, T topics, B pair batches, and U populated topics:

```text
tasks = 4D + B + 2T + 5
model calls = 2D + U
pairs = D(D - 1) / 2
```

The example's D=6, T=3, B=1 gives 36 tasks, 15 comparisons, and 15 model calls if
all three topics are populated. This replaces the original 11-task/10-call example.

## Tests and limits

Run `go test ./...`, `go vet ./...`, and `go build -o ../output/bin/ai-workflows ./cmd/ai-workflows` from the
module directory. Tests use fake inference and loopback servers, including graph
expansion validation, dependency isolation, cancellation, schema failures, exact
TF-IDF fixtures, sparse/zero-vector cases, unique pair coverage, top-K merging,
canonical ordering, report joins, and typed artifact round trips.

T1: its source inputs are not chunked. T2 is available separately.
The [sequential executor](sequential.md) has no worker queue. The [pool](persistent-pool.md), [fork-join](fixed-fork-join.md), and [MapReduce](map-reduce.md) executors support [FIFO](fifo.md) and [critical path](critical-path.md) on this graph. Common limits
include English lexical rules and no synthetic benchmark runner, no warm-ups or controlled measurement campaign, no tokenizer-specific input
budgeting, and O(D squared) materialized pair-batch planning. Live model quality
still needs inspection. The [strategy](../strategy.md) and [mixed-workload contract](../mixed-workload.md)
distinguish implemented T1/T2 behavior from planned experiments.

## Detailed T1 code trace

Use `-topology T1` with any executor. The sequence below follows the
sequential reference. Main builders are [buildInitialTasks](../../engine/internal/analysis/tasks.go#L34),
[buildSourceAnalysisTasks](../../engine/internal/analysis/cpu.go#L15), [classificationTask](../../engine/internal/analysis/inference.go#L55), and
[buildTopicTasks](../../engine/internal/analysis/topic.go#L13). The [shared CPU branch](code-walkthrough.md#5-shared-cpu-branch-lexical-analysis-package-by-package) is identical in T2.

### Construct the initial T1 graph

For each canonically sorted document, definitions are added in this order:

| Task | Resource | Dependencies | Output |
| --- | --- | --- | --- |
| `prepare:d` | CPU | None; loaded source is captured | `Prepared` |
| `classify:d` | Inference | `prepare:d` | `Assignment` |
| `summarize:d` | Inference | `prepare:d`, `classify:d` | `Summary` with document ID |

After all document branches, the builder adds `corpus`, vectors, pair batches,
`overlap`, and finally `membership`. These are definitions and dependency
declarations; construction does not perform their task bodies.

```mermaid
flowchart LR
    P1["prepare:d1"] --> C1["classify:d1"]
    P1 --> S1["summarize:d1"]
    C1 --> S1
    P2["prepare:d2"] --> C2["classify:d2"]
    P2 --> S2["summarize:d2"]
    C2 --> S2
    C1 --> M["membership: all classifications"]
    C2 --> M
    M --> T["combine:topic"]
    S1 --> T
    S2 --> T
```

The pictured documents are assumed to belong to the same topic. Other topics
have their own inputs and root; the real graph also contains the CPU branch.

### Prepare a document

`prepare:d` calls [Prepare](../../engine/internal/lexical/features.go#L64) with the captured loaded source. It
normalizes source text and computes filtered lexical counts in one scheduled CPU
task. T1 does not set `TaskOutput.Plan`. The prepared text remains readable source
text with case/punctuation, while `Counts` and `Tokens` describe filtered tokens.

This task is both the model-source preparation and the beginning of lexical
analysis. Corpus statistics, vectors, comparisons, and topic terms remain later
tasks rather than being calculated in loading or main.

### Classify exactly that document

[classificationTask](../../engine/internal/analysis/inference.go#L55) creates a schema requiring only `document_id`
and `topic_id`, enumerating the exact one document ID and all permitted topic IDs,
with additional properties forbidden. The request source contains topic metadata
and the full prepared document for T1.

The domain instruction asks for exactly one topic by content, preserves the ID,
and does not assume equal topic sizes. The schema is supplied both in the prompt
instructions and as the client's structured-output `format` value. After the
backend accepts generation, the domain strictly decodes the answer, checks the
document ID independently, and verifies the chosen topic is in the allowed list.
Only then is `Assignment` published. Transport/schema assistance is not accepted
as a substitute for these domain checks.

### Summarize the same document

`summarize:d` waits only for preparation and **its own** valid classification.
It supplies `Document{ID, prepared.Text}` to the model and requests 80–120 English
words of plain prose preserving facts/limitations. The assignment is a control
dependency; the summarization prompt does not consume the topic assignment or
include unrelated source documents.

There is no global classification-to-summary barrier. In the actual sequential
walk, one document's preparation/classification/summary completes before the next
document begins, because those definitions precede later document roots.

### Execute the CPU branch, then finalize membership

After all document branches in this stable sequential traversal, CPU definitions
run: corpus statistics, each vector, pair batches, and overlap merge. `membership`
is listed after them, although **its declared dependencies are only all
classifications**, not the CPU graph or all document summaries. This ordering is
an execution artifact of the current scanner, not an extra DAG dependency.

The membership body gathers assignments in canonical document order and calls
[Dataset.ValidateClassification](../../engine/internal/analysis/dataset.go#L151). That checks every assignment refers
to a known document/topic, each document appears once, and no document is missing.
Empty topics are permitted. It publishes a `Classification` and expands the graph
using actual routing, never the answer key.

### Build routed topic tasks after membership

[buildTopicTasks](../../engine/internal/analysis/topic.go#L13) builds a document-ID-to-topic map, visits configured
topics in presentation order, and finds each topic's documents by iterating the
already sorted document slice. Therefore summary/vector inputs are stable and
topic-specific even if assignment response/completion order changes later.

For every topic, T1 registers:

| Task | Resource | Dependencies | Behavior |
| --- | --- | --- | --- |
| `combine:t` | Inference if populated, otherwise coordination | `membership` plus only this topic's document summaries | One topic summary or empty-topic explanation |
| `terms:t` | CPU | `membership` plus only this topic's document vectors | Important terms from source vectors |

For a populated topic the model receives its `Topic` metadata and ordered document
summaries, requests 150–200 English words, and is asked to connect/contrast supplied
facts. It does not reread the full original sources. Even a **one-document T1
topic makes a combination model call**. An empty topic instead returns
`No documents were assigned to this topic.` in Go with no request.

`combine:t` is a local join over its own summaries plus the global classification
finalization gate. It does not depend on unrelated topics' summaries. Concurrent executors may exploit that eligibility; current sequential definition
order does not overlap the work.

### Join source findings and produce the final report

The same expansion adds `lexical-report` and `report` after topic tasks:

- `lexical-report` waits for `overlap` and all `terms:*` results, packages the
  algorithm/term/findings fields, and filters retained pairs above the duplicate
  threshold into `DuplicateCandidates`.
- `report` waits for `lexical-report` and all final `combine:*` outputs, orders
  summaries by configured topic order, and calls the deterministic renderer.

Neither task makes a model request. Report assembly and the return/persistence
path are detailed in section 10.

### T1 task and inference counts

Let `D` be documents, `T` configured topics (including empty ones),
`P = D(D-1)/2`, `B = ceil(P / pair_batch_size)` when `P > 0` and zero otherwise,
and `U` the number of populated topics:

```text
T1 tasks       = 4D + B + 2T + 5
T1 model calls = 2D + U
CPU tasks      = 2D + B + T + 2
Coordination   = 3 + (T - U)
```

The four per-document tasks counted overall are preparation, classification,
summary, and vector. Fixed tasks are corpus, overlap, membership, lexical report,
and final report. Every topic contributes combination and terms tasks.

For six documents, three populated topics, and one pair batch: 36 tasks = 18 CPU
+ 15 inference + 3 coordination, with 15 unique document comparisons.

## Example sequential T1 trace

The following table records one sequential reference run on the supplied corpus; concurrent order varies.

| Step | Task ID | Resource | Direct dependencies |
| ---: | --- | --- | --- |
| 1 | `prepare:doc01` | cpu | None (captured source/configuration may still apply) |
| 2 | `classify:doc01` | inference | `prepare:doc01` |
| 3 | `summarize:doc01` | inference | `prepare:doc01`, `classify:doc01` |
| 4 | `prepare:doc02` | cpu | None (captured source/configuration may still apply) |
| 5 | `classify:doc02` | inference | `prepare:doc02` |
| 6 | `summarize:doc02` | inference | `prepare:doc02`, `classify:doc02` |
| 7 | `prepare:doc03` | cpu | None (captured source/configuration may still apply) |
| 8 | `classify:doc03` | inference | `prepare:doc03` |
| 9 | `summarize:doc03` | inference | `prepare:doc03`, `classify:doc03` |
| 10 | `prepare:doc04` | cpu | None (captured source/configuration may still apply) |
| 11 | `classify:doc04` | inference | `prepare:doc04` |
| 12 | `summarize:doc04` | inference | `prepare:doc04`, `classify:doc04` |
| 13 | `prepare:doc05` | cpu | None (captured source/configuration may still apply) |
| 14 | `classify:doc05` | inference | `prepare:doc05` |
| 15 | `summarize:doc05` | inference | `prepare:doc05`, `classify:doc05` |
| 16 | `prepare:doc06` | cpu | None (captured source/configuration may still apply) |
| 17 | `classify:doc06` | inference | `prepare:doc06` |
| 18 | `summarize:doc06` | inference | `prepare:doc06`, `classify:doc06` |
| 19 | `corpus` | cpu | `prepare:doc01`, `prepare:doc02`, `prepare:doc03`, `prepare:doc04`, `prepare:doc05`, `prepare:doc06` |
| 20 | `vector:doc01` | cpu | `prepare:doc01`, `corpus` |
| 21 | `vector:doc02` | cpu | `prepare:doc02`, `corpus` |
| 22 | `vector:doc03` | cpu | `prepare:doc03`, `corpus` |
| 23 | `vector:doc04` | cpu | `prepare:doc04`, `corpus` |
| 24 | `vector:doc05` | cpu | `prepare:doc05`, `corpus` |
| 25 | `vector:doc06` | cpu | `prepare:doc06`, `corpus` |
| 26 | `pairs:000001` | cpu | `vector:doc01`, `vector:doc02`, `vector:doc03`, `vector:doc04`, `vector:doc05`, `vector:doc06` |
| 27 | `overlap` | cpu | `pairs:000001` |
| 28 | `membership` | coordination | `classify:doc01`, `classify:doc02`, `classify:doc03`, `classify:doc04`, `classify:doc05`, `classify:doc06` |
| 29 | `combine:renewable_energy` | inference | `membership`, `summarize:doc01`, `summarize:doc04` |
| 30 | `terms:renewable_energy` | cpu | `membership`, `vector:doc01`, `vector:doc04` |
| 31 | `combine:computer_networks` | inference | `membership`, `summarize:doc02`, `summarize:doc05` |
| 32 | `terms:computer_networks` | cpu | `membership`, `vector:doc02`, `vector:doc05` |
| 33 | `combine:human_biology` | inference | `membership`, `summarize:doc03`, `summarize:doc06` |
| 34 | `terms:human_biology` | cpu | `membership`, `vector:doc03`, `vector:doc06` |
| 35 | `lexical-report` | coordination | `overlap`, `terms:renewable_energy`, `terms:computer_networks`, `terms:human_biology` |
| 36 | `report` | coordination | `lexical-report`, `combine:renewable_energy`, `combine:computer_networks`, `combine:human_biology` |
