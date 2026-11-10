# Internal packages

Mixed T1 and T2 sequential workflows are implemented. [Parallel executors](../../docs/strategy.md)
include the persistent pool, fixed fork-join and MapReduce for T1/T2. See the [engine overview](../../docs/engine.md) for shared contracts and
the [sequential T1](../../docs/engine/topology-t1.md) and
[sequential T2](../../docs/engine/topology-t2.md) guides for source references.

```text
CLI -> analysis -> workflow
              -> lexical
CLI -> ollama (implements analysis.Generator)
```

## Source file map

| Package | Shared code | Implementation |
| --- | --- | --- |
| `workflow` | [Task contracts](workflow/task.go), [graph helpers](workflow/graph.go), [ready policy](workflow/priority.go) | [Pool and MapReduce coordinator](workflow/concurrent.go), [worker runner](workflow/worker.go), and executor entry points |
| `analysis` | [Workflow configuration](analysis/config.go), [task payloads](analysis/tasks.go), [results](analysis/result.go) | [Run orchestration](analysis/run.go), [inference boundary](analysis/inference.go), and domain graph builders |
| `lexical` | [Configuration](lexical/config.go) | [Features and weighting](lexical/features.go), [pair comparison](lexical/pairs.go) |
| `ollama` | [Client and constructor](ollama/client.go) | [Generation](ollama/generate.go), [metadata probes](ollama/metadata.go) |
| `metrics` | [Recorder and task lifecycle](metrics/recorder.go) | [Requests](metrics/request.go), [scheduler events](metrics/events.go), [snapshots](metrics/snapshot.go) |
| `runrecord` | [Resolved configuration](runrecord/config.go), [manifest schema](runrecord/manifest.go) | [Input fingerprints](runrecord/fingerprint.go), [local metadata](runrecord/metadata.go), [writer](runrecord/record.go) |

## workflow

`Task[V]` declares ID, dependencies, resource, typed `Run`, and optional `Expand`.
Each `Run` callback receives a `Results[V]` map containing only its declared
predecessor outputs. Resource labels are `cpu`, `inference`, and `coordination`.
An omitted label defaults to CPU. The sequential executor runs each task on
the calling goroutine.

`Order` validates graph IDs, resource labels, functions, dependencies, and cycles.
`Execute` validates the initial graph, then repeatedly runs the first eligible task
in definition order. This stable baseline is not a concurrent FIFO ready queue.
After a successful task, its expansion callback executes in the coordinator and
returns a whole registration batch. The combined graph is validated atomically;
batches enter definition order immediately after their producer, allowing early
branch progress. New tasks may refer to existing/completed tasks or siblings in that batch, not
unregistered future IDs. Existing tasks cannot be replaced.

Executors copy dependency maps and descriptor slices. Published payloads are
immutable by contract because their nested maps and slices can be shared across
workers. Expansion callbacks receive only the producer output. Errors and
cancellation stop later work and preserve completed outputs. If expansion fails,
the producer output stays unpublished.

## lexical

CPU analysis is implemented without model calls or external dependencies. The
[algorithm README](lexical/README.md) specifies tokenization, TF-IDF smoothing,
normalization, zero-vector behavior, and deterministic ranking. Pair batches
return exact counts and bounded top-K candidates, not a dense similarity matrix.

## analysis

`buildInitialTasks` registers per-document preparation/classification/summary work,
corpus statistics, vectors, pair batches, overlap merging, and membership joining.
T2 preparation also registers chunk summaries and document reduction trees after
CPU planning. Once all assignments are valid, membership expansion registers topic
combinations, topic terms, lexical report assembly, and final presentation.

Task payloads are `TaskOutput`, a typed union. Its fields have concrete structs;
local tasks never encode/decode JSON to communicate. Serialization occurs at the
inference and filesystem boundaries only. A document's summary has no global
classification barrier. Topic combinations see their own summaries; topic terms
see their own vectors. Report assembly depends on both the AI and CPU branches.

T2 uses deterministic byte chunks, explicitly recorded classification excerpts,
and fixed-fan-in document/topic trees; singleton joins use Go pass-throughs. See
[sequential T2](../../docs/engine/topology-t2.md) for details.

The CLI saves domain results only on success. `results.json` is schema version 2 and
includes typed outputs, settings, and resolved execution descriptors. Descriptors
record dependency/resource state at execution, without timestamps or benchmarks.
Separate schema-1 `run.json` records configuration, identity, task/request timings,
and outcomes, including failed/canceled workflows.
The legacy string-valued artifact format is not preserved.

## ollama

The reusable HTTP client sends cancellable, non-streaming generate requests.
Classification supplies a document/topic-ID-constrained schema and validates the
returned assignment independently. The client rejects HTTP/backend errors,
malformed responses, incomplete/empty output, output-limit termination, and
conservatively oversized prompts. It never silently shortens source inputs.
The byte guard is not an exact tokenizer; context budgeting remains a documented
limit. The client does not control GPU kernels or change server parallelism.

## metrics and runrecord

[metrics](metrics/README.md) owns thread-safe, executor-independent wall observations,
task/request context correlation, and snapshots. [runrecord](runrecord/README.md)
owns the resolved configuration, identity, best-effort metadata, and manifest/file
lifecycle. Tasks and workers never write run files or mutate the recorder's maps.
The domain supplies terminal/milestone IDs; the generic collector has no document
or topology naming rules. See the [run-record specification](../../docs/run-records.md).

## Validation

Tests live under the mirrored [tests/internal tree](../tests/README.md), separated
from production source, and use fake generators or loopback HTTP servers.
They exercise invalid/dynamic graphs, cancellation, domain routing, declared-input
isolation, lexical formulas, unique pair coverage, bounded reduction, and reports.
No tests download or invoke a model. CPU/inference tasks can overlap in the persistent pool; the sequential executor
continues to run one task at a time. Fixed fork-join also supports concurrency within
frozen branch lanes and joins every structural region. See the [fork-join guide](../../docs/engine/fixed-fork-join.md)
for its additional barriers, placements and shared worker/policy helpers.

## Critical-path selection

analysis/priority.go owns cost-profile preflight and domain future-tail forecasts;
workflow/priority.go owns ReadyPolicy, shared coordinator policy state and reusable
upward ranks. All concurrent executors use FIFO or criticalPath without
copying task implementations. Eligibility remains executor-specific; frozen
fork-join placement/regions constrain priority without altering logical ranks. See the [policy guide](../../docs/engine/critical-path.md).


## MapReduce ownership

`analysis/mapreduce.go` maps shared descriptors to ordered phases/rounds and
builds keyed summary-reference groups using the same `groupDocuments` helper as
topic construction. `workflow/mapreduce.go` owns stage and shuffle validation,
barriers and keyed input routing. It shares the [persistent coordinator](workflow/concurrent.go)
with the pool. Workers are dynamically assigned within one stage and do not own
keys or global result/index maps. Topic reducers receive
shuffled leaves, same-key intermediates and declared membership gates.
See the [source walkthrough](../../docs/engine/map-reduce.md).
