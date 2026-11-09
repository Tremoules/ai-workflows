# T2 topology: nested hierarchical document analysis

For shared main, every package, and the complete execution/recording lifecycle,
see the [full code walkthrough](code-walkthrough.md).

Implemented 2026-10-22. Back to the [engine overview](../engine.md). T2 runs the
same useful CPU source-analysis branch as [T1](topology-t1.md), with a different
inference hierarchy. The same graph runs under [sequential](sequential.md), [persistent pool](persistent-pool.md), [fixed fork-join](fixed-fork-join.md), and [MapReduce](map-reduce.md).

## Run and configuration

From `ai_workflows/engine/`:

```sh
go run ./cmd/ai-workflows -executor sequential -topology T2
go run ./cmd/ai-workflows -executor masterWorker -topology T2 -workers 4 -inference-limit 2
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
summary barrier is added. Every executor inserts each expansion batch immediately after its producer in
definition order. Once classification runs, that document's ready chunks can
advance before unrelated document roots. The sequential executor chooses the
first eligible definition; concurrent executors apply the selected policy within
their own admission scope.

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
material, and aggregation can compound omissions. No adaptive semantic chunking, model-driven task invention, or source deduplication is added.
T2-versus-T1 quality/work differences must be reported; parallel T2 speedups must
use sequential T2 with identical configuration as their reference.

## Detailed T2 code trace

Use `-topology T2` with any executor. The sequence below follows the
sequential reference through [Execute](../../engine/internal/workflow/sequential.go#L126).
All executors use the same CPU builder, classification validator, model adapter,
report assembler, metrics and run writer. T2 construction is in [planning.go](../../engine/internal/analysis/planning.go), [hierarchy.go](../../engine/internal/analysis/hierarchy.go),
the T2 branch of [buildInitialTasks](../../engine/internal/analysis/run.go#L176), and [buildTopicTasks](../../engine/internal/analysis/topic.go#L13).

### Initial graph: preparation and classification, without summary roots yet

For each document the initial T2 graph includes `prepare:d` and `classify:d`.
It does **not** initially include `summarize:d` because chunk counts and their
document reduction structure are produced by scheduled preparation. The same CPU
tasks and membership gate are initially defined as for T1.

The preparation `Run` calls lexical preparation and then [planDocument](../../engine/internal/analysis/planning.go#L108),
returning `Prepared` plus a `DocumentPlan`. Before publishing that result, the
preparation's `Expand` callback calls [buildDocumentTasks](../../engine/internal/analysis/hierarchy.go#L83) to register chunk and document
aggregation tasks as one validated batch. Planning is CPU task work; constructing
and validating the new task definitions is coordinator work after Run.

### Plan exact byte-covering source chunks

`DocumentPlan` contains a `Chunking` version, ordered `Chunks`, and a
`ClassificationSource`. Each `Chunk` has a 1-based index, source text, and embedded
`TextRange{Start, End}` where offsets are UTF-8 bytes and `End` is exclusive.
Offsets refer to the prepared normalized source, not the original file bytes.

For each chunk, `planDocument`:

1. Checks cancellation.
2. Sets a tentative end at at most `ChunkBytes` beyond the current start.
3. Moves the end backwards to a UTF-8 rune boundary if needed.
4. When not at source end, scans the window for the last whitespace whose start
   is in the latter half of the configured window; if found, ends after it.
5. Stores the exact source range/text and advances to that end.

For nonempty prepared text, chunks are contiguous, nonoverlapping, rune-safe,
and capped in bytes. Concatenating all chunk texts reconstructs **all prepared
bytes**, including internal whitespace. They are not tokenizer/sentence/semantic
chunks. The minimum four-byte cap permits progress over any valid UTF-8 rune.

The version is `utf8-byte-chunks-v1`. The source remains intact for lexical work
and full summarization coverage; chunk boundaries do not depend on model output,
classification labels, or completion order.

### Construct bounded classification text with provenance

[classificationSource](../../engine/internal/analysis/planning.go#L139) uses method `full` if the prepared text fits
`ClassificationBytes`. Otherwise it uses `head-middle-tail-v1`:

```text
marker = newline + "[...]" + newline
available = classification cap - 2 * marker byte length
head budget = floor(available / 3)
middle budget = floor(available / 3)
tail budget = available - head budget - middle budget
```

The head window starts at zero; the middle starts around the source midpoint;
the tail starts near source end. [sourceWindow](../../engine/internal/analysis/planning.go#L163) advances a start to a
rune boundary and retreats/clamps the end without exceeding its budget. Windows
are joined with the two omission markers. The stored method, original prepared
byte count, selected byte ranges, and representation text allow inspection of
what classification saw. The final text including markers remains capped.

`classificationTask` detects the plan and sends this representation as document
text, with method/range/size metadata in a separate `representation` object. It
clears that metadata object's `Text` to avoid duplicating the same excerpt in the
request. Classification still runs exactly once per document and uses the same
ID/topic schema and independent validation as T1.

This sampling is explicit workload design, not silent transport truncation.
It can miss topic evidence. The excerpt cap alone does not guarantee prompt fit:
topic definitions, schema, system instruction, source metadata, and JSON escaping
also contribute to the client's actual serialized prompt byte count.

### Register document work and preserve early progress

`buildDocumentTasks` adds a task for every chunk, then its document reduction tree.
The whole list is inserted immediately after `prepare:d` in definition order.
Chunk tasks depend on `classify:d`, which was already registered initially.
That classification transitively depends on preparation, so chunks need not list
`prepare:d` again. Their immutable source chunks are captured from the successful
preparation output passed to `Expand`, before that output is published.

At the next readiness scan, the newly inserted chunks are blocked on classification.
The scan reaches `classify:d`, executes it, restarts, and now finds that document's
chunks ready ahead of unrelated later roots. This permits classification-to-summary
pipelining without a staged all-classifications barrier, even in a one-at-a-time
reference traversal.

All preparations must precede their classifications. Therefore when membership
can complete, every document's preparation expansion has already registered its
summary root, making topic dependencies on those roots valid registered IDs.

### Summarize each source chunk

Chunk IDs use `chunk:<document ID>:<six-digit 1-based index>`. A nonblank chunk is
an inference task supplying `{document_id, chunk}` including source text/index/
byte range. It requests 60–100 English words, preserving facts/limitations using
only that chunk. Classification is a control dependency here too; the assigned
topic does not get inserted into the chunk-summary prompt.

A whitespace-only chunk is still an explicit task, but is labelled coordination
and returns an empty summary in Go without HTTP. It exists to retain exact source
coverage in the plan. Reduction does not generally filter empty child texts: a
multi-child join still uses the model based on child count, even if some texts
are empty.

### Build bounded document reduction levels

[buildReductionTree](../../engine/internal/analysis/hierarchy.go#L22) receives ordered child IDs, a prefix, root ID,
subject metadata, group size, optional gate IDs, and the model. While the current
child list is longer than `GroupSize`, it partitions consecutive children into
groups of at most that size, appends one task per group, and uses the new group
IDs as the next level. It then always appends a final root task.

For documents:

```text
prefix = document-group:<document ID>
intermediate ID = <prefix>:level:<three digits>:group:<six digits>
root task ID = summarize:<document ID>
root Summary.ID = original document ID
subject = {kind: document, id: original document ID}
gate = none
```

Intermediate `Summary.ID` values identify their group task. A root retains the
same document-level task/payload identity consumed by topic builders in T1.

For five chunks with `group-size=2`:

```text
level 1: (chunk1, chunk2) -> g1     (chunk3, chunk4) -> g2     (chunk5) -> g3
level 2: (g1, g2) -> h1            (g3) -> h2
root:    (h1, h2) -> summarize:document
```

The short groups are still explicit nodes. Group membership is decided from
ordered source structure, not whichever results happen to finish first.

### Execute reductionTask: model, pass-through, or empty case

[reductionTask](../../engine/internal/analysis/hierarchy.go#L44) declares dependencies as `gate IDs + children` and
chooses behavior by **number of child summaries**:

| Child count | Resource | Behavior |
| --- | --- | --- |
| 0 | Coordination | Fixed no-documents explanation; used for empty topic roots |
| 1 | Coordination | Copy the child's text, retaining this node's output ID |
| 2 or more | Inference | Combine only ordered assigned child summaries |

The shared helper's zero-child explanation is topic-oriented even if invoked
with a different subject. Normal loaded documents have nonempty prepared source;
the zero-input branch is primarily relevant to empty topics. The typed builders
do not add a separate post-normalization nonempty check for every programmatically
constructed dataset.

Multi-input document/intermediate nodes request 80–120 words. A multi-input final
topic root requests 150–200. Singleton nodes are pass-throughs, so they do not
enforce a new word-count range or consume a request. The root may therefore pass
through a 60–100-word chunk summary for a one-chunk document. Word counts remain
prompt instructions rather than parser-enforced limits.

### Route documents and build topic reduction trees

The same membership gate validates all classifications before topic membership
is final. `buildTopicTasks` chooses actual documents per topic, then T2 calls
`buildReductionTree` with document-summary task IDs as leaves:

```text
prefix = topic-group:<topic ID>
intermediate ID = <prefix>:level:<three digits>:group:<six digits>
root task ID = combine:<topic ID>
root Summary.ID = topic ID
subject = {kind: topic, id: topic ID, topic: configured topic metadata}
gate = [membership]
```

**Every topic aggregation node**, including intermediate ones, has the membership
gate plus only its own child dependencies. A four-document topic with group size
two creates two group nodes and one topic root:

```mermaid
flowchart LR
    M["membership: all classifications"] --> G1["topic group 1"]
    M --> G2["topic group 2"]
    M --> R["combine:topic"]
    A["summarize:a"] --> G1
    B["summarize:b"] --> G1
    C["summarize:c"] --> G2
    D["summarize:d"] --> G2
    G1 --> R
    G2 --> R
```

Group 1 requires the fixed documents a/b, not a percentage of arbitrary completed
documents. It need not wait for c/d summaries after membership is finalized.
The final root transitively covers all assigned documents via its children.
The membership gate remains necessary because an unclassified last document
could still belong to this topic.

Empty topics use the Go explanation; one-document T2 topics pass through the
document text with no combination call. This differs from populated singleton
handling in T1. `terms:t`, lexical report, final report, and CPU algorithms are
unchanged between topologies.

### Actual sequential traversal and context limits

The actual T2 reference completes one document's preparation, classification,
chunk summaries, and document aggregation before the next document branch.
It then executes the CPU side graph, membership, configured topic reductions/
terms, lexical report, and final report. That serial order is not evidence of
additional all-document summary dependencies in the DAG.

Grouping bounds the **number of summaries**, not their token/byte size. A larger
model output, long metadata, or a large configured group can still exceed context.
The client fails rather than silently dropping/regrouping inputs. Changing byte
caps, context/output limits, or group size is an explicit new workload setting.
Repeated summarization can lose information; throughput and semantic quality
must be assessed separately.

### General T2 task and call counts

Let `c_d` be each document's chunk count, `C = sum(c_d)`, `n_t` each topic's
document count, and `g` group size. Define the number of aggregation tasks:

```text
A(n,g) = 1                                      when n <= g (including 0/1)
A(n,g) = ceil(n/g) + A(ceil(n/g),g)             when n > g
Ad = sum over documents of A(c_d,g)
At = sum over configured topics of A(n_t,g)
T2 tasks = 3D + B + T + C + Ad + At + 5
```

The `3D` terms are preparation, classification, and vector tasks; chunk and
document aggregation nodes are counted separately. Topic aggregation already
includes each final root, including empty/singleton roots.

For multi-input aggregation call counts, define:

```text
I(n,g) = 0                                     when n <= 1
I(n,g) = 1                                     when 2 <= n <= g
I(n,g) = floor(n/g) + [n mod g > 1]
         + I(ceil(n/g),g)                      when n > g
T2 model calls = D + nonblank_chunk_count
                 + sum_d I(c_d,g) + sum_t I(n_t,g)
```

The bracket is one when true, zero otherwise. It accounts for a final partial
group of at least two children; a one-child partial group is Go-only.
Reduction calls depend on child counts, not whether generated child texts are
empty. All formulas describe valid successful execution, not partial failure.

With the supplied documents/default byte caps, each document has two nonblank
chunks, each topic has two documents, `g=2`, `C=12`, `Ad=6`, `At=3`, and `B=1`.
That gives 48 tasks: the same 18 CPU tasks, 27 inference tasks, and 3 coordination
tasks. The 27 calls are six classifications, twelve chunks, six document roots,
and three topic roots. Other corpora/assignments can produce deeper trees and
different Go-only/model task counts.

## Example sequential T2 trace

The following table records one sequential reference run on the supplied corpus; concurrent order varies.

| Step | Task ID | Resource | Direct dependencies |
| ---: | --- | --- | --- |
| 1 | `prepare:doc01` | cpu | None (captured source/configuration may still apply) |
| 2 | `classify:doc01` | inference | `prepare:doc01` |
| 3 | `chunk:doc01:000001` | inference | `classify:doc01` |
| 4 | `chunk:doc01:000002` | inference | `classify:doc01` |
| 5 | `summarize:doc01` | inference | `chunk:doc01:000001`, `chunk:doc01:000002` |
| 6 | `prepare:doc02` | cpu | None (captured source/configuration may still apply) |
| 7 | `classify:doc02` | inference | `prepare:doc02` |
| 8 | `chunk:doc02:000001` | inference | `classify:doc02` |
| 9 | `chunk:doc02:000002` | inference | `classify:doc02` |
| 10 | `summarize:doc02` | inference | `chunk:doc02:000001`, `chunk:doc02:000002` |
| 11 | `prepare:doc03` | cpu | None (captured source/configuration may still apply) |
| 12 | `classify:doc03` | inference | `prepare:doc03` |
| 13 | `chunk:doc03:000001` | inference | `classify:doc03` |
| 14 | `chunk:doc03:000002` | inference | `classify:doc03` |
| 15 | `summarize:doc03` | inference | `chunk:doc03:000001`, `chunk:doc03:000002` |
| 16 | `prepare:doc04` | cpu | None (captured source/configuration may still apply) |
| 17 | `classify:doc04` | inference | `prepare:doc04` |
| 18 | `chunk:doc04:000001` | inference | `classify:doc04` |
| 19 | `chunk:doc04:000002` | inference | `classify:doc04` |
| 20 | `summarize:doc04` | inference | `chunk:doc04:000001`, `chunk:doc04:000002` |
| 21 | `prepare:doc05` | cpu | None (captured source/configuration may still apply) |
| 22 | `classify:doc05` | inference | `prepare:doc05` |
| 23 | `chunk:doc05:000001` | inference | `classify:doc05` |
| 24 | `chunk:doc05:000002` | inference | `classify:doc05` |
| 25 | `summarize:doc05` | inference | `chunk:doc05:000001`, `chunk:doc05:000002` |
| 26 | `prepare:doc06` | cpu | None (captured source/configuration may still apply) |
| 27 | `classify:doc06` | inference | `prepare:doc06` |
| 28 | `chunk:doc06:000001` | inference | `classify:doc06` |
| 29 | `chunk:doc06:000002` | inference | `classify:doc06` |
| 30 | `summarize:doc06` | inference | `chunk:doc06:000001`, `chunk:doc06:000002` |
| 31 | `corpus` | cpu | `prepare:doc01`, `prepare:doc02`, `prepare:doc03`, `prepare:doc04`, `prepare:doc05`, `prepare:doc06` |
| 32 | `vector:doc01` | cpu | `prepare:doc01`, `corpus` |
| 33 | `vector:doc02` | cpu | `prepare:doc02`, `corpus` |
| 34 | `vector:doc03` | cpu | `prepare:doc03`, `corpus` |
| 35 | `vector:doc04` | cpu | `prepare:doc04`, `corpus` |
| 36 | `vector:doc05` | cpu | `prepare:doc05`, `corpus` |
| 37 | `vector:doc06` | cpu | `prepare:doc06`, `corpus` |
| 38 | `pairs:000001` | cpu | `vector:doc01`, `vector:doc02`, `vector:doc03`, `vector:doc04`, `vector:doc05`, `vector:doc06` |
| 39 | `overlap` | cpu | `pairs:000001` |
| 40 | `membership` | coordination | `classify:doc01`, `classify:doc02`, `classify:doc03`, `classify:doc04`, `classify:doc05`, `classify:doc06` |
| 41 | `combine:renewable_energy` | inference | `membership`, `summarize:doc01`, `summarize:doc04` |
| 42 | `terms:renewable_energy` | cpu | `membership`, `vector:doc01`, `vector:doc04` |
| 43 | `combine:computer_networks` | inference | `membership`, `summarize:doc02`, `summarize:doc05` |
| 44 | `terms:computer_networks` | cpu | `membership`, `vector:doc02`, `vector:doc05` |
| 45 | `combine:human_biology` | inference | `membership`, `summarize:doc03`, `summarize:doc06` |
| 46 | `terms:human_biology` | cpu | `membership`, `vector:doc03`, `vector:doc06` |
| 47 | `lexical-report` | coordination | `overlap`, `terms:renewable_energy`, `terms:computer_networks`, `terms:human_biology` |
| 48 | `report` | coordination | `lexical-report`, `combine:renewable_energy`, `combine:computer_networks`, `combine:human_biology` |
