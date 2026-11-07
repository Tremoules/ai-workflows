# Sequential T2: nested hierarchical document analysis

For shared main, every package, and the complete execution/recording lifecycle,
see the [full code walkthrough](code-walkthrough.md).

Implemented 2026-10-22. Back to the [engine overview](../engine.md). T2 runs the
same useful CPU source-analysis branch as [T1](sequential-t1.md), with a different
inference hierarchy. It remains entirely sequential: no worker pool, parallel
policy, inference semaphore, work stealing, or benchmark runner is introduced.

## Run and configuration

From `ai_workflows/engine/`:

```sh
go run ./cmd/ai-workflows -executor sequential -topology T2
go run ./cmd/ai-workflows -executor sequential -topology T2 -chunk-bytes 1800 -classification-bytes 2400 -group-size 2
```

`-executor sequential` selects the reference executor; masterWorker is implemented in the [pool guide](persistent-pool.md); forkJoin is implemented with FIFO and criticalPath in the [fixed guide](fixed-fork-join.md); mapReducer is implemented in the [MapReduce guide](map-reduce.md). T1 remains the default topology. Topology names are case-insensitive and saved as `T1` or
`T2`. Existing transport, generation, timeout, and lexical flags apply unchanged.
See the [configuration table](../../README.md#configuration).

| Setting | Default | Contract |
| --- | --- | --- |
| `-chunk-bytes` | `1800` | Maximum UTF-8 bytes in a source chunk; at least 4 |
| `-classification-bytes` | `2400` | Maximum UTF-8 bytes in the explicit classification representation; at least 64 |
| `-group-size` | `2` | Maximum input summaries per reduction; at least 2 so trees shrink |

These values define the workload, not the scheduler. T2 limits are ignored by T1's
work construction, but must still be valid configuration. They are development
settings pending resource/quality pilots, not final experimental parameters.

[RunConfigured](../../engine/internal/analysis/run.go#L101) selects the topology, canonicalizes document order, executes it, and collects
the same typed final result/report fields. `workflow_config` records the executor, topology
and byte/group parameters in the schema-v2 artifact. This is an additive artifact
field; chunk plans and intermediate summaries are also preserved in task outputs.

## Preparation and source coverage

T2's CPU preparation task computes the same full-source lexical features as T1,
then calls [planDocument](../../engine/internal/analysis/planning.go#L108). The plan stores chunking version, every chunk's 1-based index,
exact byte range, source text, and the classification representation/provenance.
Preparation happens inside the scheduled CPU task, not eagerly during loading.

Version `utf8-byte-chunks-v1` splits the normalized source into contiguous,
nonoverlapping ranges. Prefer the last whitespace boundary in the latter half of
the byte window; otherwise split at a UTF-8 rune boundary. No chunk exceeds the
byte cap. Concatenating the chunks reconstructs the complete prepared source,
including whitespace. This is not sentence-aware or tokenizer-based segmentation.

Every nonblank chunk receives its own model-summary task. Whitespace-only chunks
have explicit Go-only tasks returning empty text, without spending a model call.
The final document root transitively depends on all its chunks.

## Bounded per-document classification

[classificationSource](../../engine/internal/analysis/planning.go#L139) uses the full prepared document if it fits `classification-bytes`.
Otherwise it selects UTF-8-safe head, middle, and tail windows, joins them with
explicit `[...]` omission markers, and records method `head-middle-tail-v1`,
original byte count, and selected ranges. The complete representation including
markers stays within the cap.

The classification request sends the representation as document text, plus its
method/size/range metadata. Metadata does not repeat the excerpt text. The allowed
single-document/topic-ID schema and independent assignment validation are shared
with T1. Every document is still assigned exactly once.

This is an explicit workload choice, not hidden transport truncation. Sampling
can miss topic evidence; classification quality must be evaluated. The original
source remains intact for chunk summarization and CPU analysis. The byte guard in
the Ollama client still checks the complete serialized prompt including metadata
and topics; a representation cap alone cannot guarantee context fit.

## Document task expansion and early progress

Initial tasks include each preparation and classification, the shared CPU graph,
and membership joining. After preparation, its coordinator-side expansion calls
[buildDocumentTasks](../../engine/internal/analysis/hierarchy.go#L83) to register chunk summaries and the document reduction tree as one
validated batch. References to the already registered classification are valid.

```text
prepare:d
  -> classify:d
       -> chunk:d:000001 --+
       -> chunk:d:000002 --+-> document reduction tree -> summarize:d
       -> ...             |
```

Chunk tasks require only their own document classification. No all-classifications
summary barrier is added. The sequential executor inserts each expansion batch
immediately after its producer in definition order. Once the classification runs,
that document's ready chunks can advance before unrelated document roots. This
stable traversal is not a concurrent FIFO policy.

All chunk/source payloads are captured from the immutable preparation result.
Typed summaries and declared dependencies remain shared contracts. The document
root retains `summarize:<document ID>` so topic construction/result collection
reuse the T1 interfaces.

## Bounded document and topic reductions

[buildReductionTree](../../engine/internal/analysis/hierarchy.go#L22) groups canonically ordered child IDs into consecutive groups of at most
`group-size`. When there are more children than one final request can accept,
create an intermediate level, then repeat until the root fits. Group IDs and input
order are deterministic and recorded, independent of completion order and outputs.

[reductionTask](../../engine/internal/analysis/hierarchy.go#L44) distinguishes document and topic semantics. Nodes with multiple inputs
call Ollama using only those input summaries; intermediate/document nodes request
80-120 words, while a multi-input final topic root requests 150-200. Single-input
joins pass their text through in Go. Empty topics produce the T1 no-documents
explanation in Go. Singleton handling is explicit, so not every aggregation node
adds an inference call or changes the requested summary length.

Intermediate IDs are:

```text
chunk:<document ID>:<six-digit index>
document-group:<document ID>:level:<three-digit level>:group:<six-digit index>
topic-group:<topic ID>:level:<three-digit level>:group:<six-digit index>
```

Document roots are `summarize:<id>`; final topic roots are `combine:<id>`. No
intermediate level is created when the root's input count already fits. For a
four-document topic with group size two, however:

```text
summarize:a + summarize:b -> topic group 1 --+
                                           +-> combine:topic
summarize:c + summarize:d -> topic group 2 --+
```

[buildTopicTasks](../../engine/internal/analysis/topic.go#L13) builds topic trees only after all classifications pass membership
validation. Every topic-group task requires membership plus its own child inputs.
Group 1 need not wait for group 2's document summaries. The final topic root joins
its own group results, not other topics. A topic with one document simply passes
that document summary through; it has no separate topic inference call.

The same group bound applies to document and topic trees. Repeated summarization
can lose details; evaluate quality separately from performance. Do not silently
regroup a task when a live summary is longer than expected. Oversized requests
fail the shared input-budget check; adjust context/group/output settings explicitly.

## Shared CPU analysis, report, and artifacts

[buildSourceAnalysisTasks](../../engine/internal/analysis/cpu.go#L15) is unchanged between T1 and T2 for the same full source corpus. Vectors,
all unordered pair comparisons, important terms, overlap thresholds, and report
limits do not depend on classification excerpts or chunk boundaries. With identical
assignments, CPU report fields are identical across topologies; live classification
changes can still change per-topic term grouping and must be recorded.

The complete report joins final topic summaries and lexical findings. The same
report/saving code and schema-v2 typed result are reused. `execution_order` records
all resolved dependencies/resources; preparation outputs include full plans, and
intermediate task outputs retain each group summary. A separate schema-1
[run record](../run-records.md) captures the full configuration, identity, timings,
backend usage, and outcome using the same hooks as T1. Failures retain their record.

For the six supplied documents with defaults, each source fits two chunks. With
three populated topics of two documents each, this gives 48 tasks, 27 model calls,
and the same 15 CPU pair comparisons. These are example counts, not a universal
T2 formula: chunk counts, group levels, singletons, empty topics, and whitespace
all affect task/request totals. Inspect actual saved plans/descriptors.

## Verification and limits

Tests cover UTF-8/range preservation, bounded/provenance-recorded classification,
uneven chunk counts, several reduction levels, fixed group membership/local joins,
empty and singleton topics, early branch progress, model failures, and equality
of the CPU branch with T1. Common executor tests validate registration and
cancellation. Run the [standard checks](../../README.md#checks) without Ollama;
HTTP tests need loopback access only.

T2 uses byte-based chunks/excerpts rather than a model tokenizer. Chunk boundaries
can separate context across sentences, bounded classification can miss relevant
material, and aggregation can compound omissions. No adaptive semantic chunking,
model-driven task invention, source deduplication, or parallel execution is added.
T2-versus-T1 quality/work differences must be reported; parallel T2 speedups must
use sequential T2 with identical configuration as their reference.
