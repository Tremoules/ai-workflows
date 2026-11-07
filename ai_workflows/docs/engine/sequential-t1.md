# Sequential T1: mixed document analysis

Back to the [general engine overview](../engine.md).

For the complete startup-to-persistence path and package internals, see the
[full code walkthrough](code-walkthrough.md).

Implementation reviewed 2026-10-22. This guide describes current behavior, not the
parallel plans. [Sequential T2](sequential-t2.md) is documented separately. The original all-document classification phase has been
replaced by a mixed graph with per-document inference, CPU lexical tasks, and
coordinator-side registration of topic tasks. Source links below identify current
functions; update line anchors when the source moves.

## Entry point and configuration

From `ai_workflows/engine/`:

```sh
go run ./cmd/ai-workflows -executor sequential -topology T1
go run ./cmd/ai-workflows -help
```

[CLI run](../../engine/cmd/ai-workflows/main.go#L30) parses transport/generation, executor, topology, and lexical settings, validates
configuration, loads the dataset, attaches Ctrl+C cancellation, runs mixed T1, and
saves a successful result. The [README](../../README.md#configuration) lists defaults.
The client does not download models, alter server parallelism, or warm up a model.
`sequential` is the default executor and T1 is the default topology; use `-topology T1` explicitly or `-topology T2` for the other
reference. The pool uses -workers and -inference-limit; sequential requires both to be 1. Critical-path selection is available for the pool; see [policy guide](critical-path.md).

[Load](../../engine/internal/analysis/dataset.go#L77) reads `topics.json` and direct UTF-8 `.txt` children of `documents/`.
Unknown JSON fields, trailing values, empty datasets/fields, duplicate IDs, and
invalid source UTF-8 are rejected. The answer key is never loaded by the program.
[RunConfigured](../../engine/internal/analysis/run.go#L101) copies and sorts documents by ID; configured topic order remains the
presentation order. CPU preparation happens in tasks, not eagerly during loading.

## Shared engine contracts

This executor follows the [task/result contracts](../engine.md#task-and-result-contracts)
and [dependency management](../engine.md#dependency-management) defined in the
engine overview. Its concrete payload is `analysis.TaskOutput`, with fields for
prepared features, assignments, membership, summaries, corpus/vector data,
comparison findings, topic terms, lexical report, and Markdown.

The sequential executor validates the initial graph and repeatedly runs the first
eligible task in definition order. It starts no worker goroutines and applies no
concurrent FIFO or critical-path policy. After membership succeeds, its expansion
callback registers all topic/report tasks atomically, before further execution.
Cancellation and errors stop subsequent work; completed outputs remain available
to callers. The CLI saves complete domain results only on success and retains a
[run record](../run-records.md) with observations on failure/cancellation too.

## Initial graph

[buildInitialTasks](../../engine/internal/analysis/run.go#L172) registers these task families:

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

[classificationTask](../../engine/internal/analysis/inference.go#L40) sends one document plus allowed topics. Its JSON schema enumerates the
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
[Compare](../../engine/internal/lexical/pairs.go#L93) handles canonical pairs in fixed batches; [Merge](../../engine/internal/lexical/pairs.go#L129) retains exact counts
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

[Generate](../../engine/internal/ollama/client.go#L59) uses reusable HTTP transport, a per-request timeout, and request context.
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

[Result](../../engine/internal/analysis/run.go#L69) is schema version 2. The run-record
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

This guide covers T1: its source inputs are not chunked. T2 is available separately.
The sequential executor does not use workers or ready-queue policies; the pool
supports FIFO/criticalPath and inference admission separately. Common limits
include English lexical rules and no synthetic benchmark runner, no warm-ups or controlled measurement campaign, no tokenizer-specific input
budgeting, and O(D squared) materialized pair-batch planning. Live model quality
still needs inspection. The [strategy](../strategy.md) and [mixed-workload contract](../mixed-workload.md)
distinguish implemented T1/T2 behavior from planned experiments.
