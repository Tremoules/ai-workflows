# Code walkthrough: application lifecycle and guide map

Originally documented at `de145f9`; updated for all four executors and both policies.
This is a source-oriented walkthrough of the implemented program, including its
normal path, data contracts, algorithms, instrumentation, error paths, and tests.
It complements the short [engine overview](../engine.md), the focused
[T1](topology-t1.md) and [T2](topology-t2.md) guides, and the
[run-record specification](../run-records.md).

## Reading map and terminology

There are four executors: sequential, masterWorker, forkJoin and mapReducer,
each supporting T1 and T2. Topology defines work; the executor defines
scheduling. The focused guides below trace each topology, executor and policy.

A workflow task is not a separate persistent AI agent. An inference task submits
its own generation prompt; this program has no autonomous agent loop or shared
chat-history object. A Go worker is an executor slot that can perform CPU,
inference, or coordination tasks, while Ollama manages the model's hardware work.

Read the shared application sections first, then one topology, executor, and
applicable policy guide. Section 4 links each execution path from the shared
main. The appendices retain source and test inventories; the topology guides
contain concrete example traces.

| Dimension | Focused guides | CLI selection |
| --- | --- | --- |
| Topology | [T1](topology-t1.md), [T2](topology-t2.md) | `-topology T1\|T2` |
| Executor | [Sequential](sequential.md), [persistent pool](persistent-pool.md), [fixed fork-join](fixed-fork-join.md), [MapReduce](map-reduce.md) | `-executor sequential\|masterWorker\|forkJoin\|mapReducer` |
| Ready policy | [FIFO](fifo.md), [critical path](critical-path.md) | `-policy fifo\|criticalPath` |

All eight topology/executor combinations run. The three concurrent executors
support both policies on both topologies. Sequential accepts its default `fifo`
configuration but uses definition order and rejects `criticalPath`.

- [1. Repository and package map](#1-repository-and-package-map)
- [2. Shared main: the complete application lifecycle](#2-shared-main-the-complete-application-lifecycle)
- [3. Shared data and task contracts](#3-shared-data-and-task-contracts)
- [4. From the shared graph to an executor and policy](#4-from-the-shared-graph-to-an-executor-and-policy)
- [5. Shared CPU branch](#5-shared-cpu-branch-lexical-analysis-package-by-package)
- [6. Shared model boundary](#6-shared-model-boundary-analysis-and-ollama)
- [7. Shared metrics](#7-shared-metrics-events-clocks-ownership-and-aggregates)
- [8. Return path and persistence](#8-return-path-result-collection-reports-and-persistence)
- [9. Failure and cancellation](#9-failure-and-cancellation-walkthrough)
- [10. Determinism and limits](#10-determinism-scaling-and-executor-comparison)
- [11. Test coverage and checks](#11-test-coverage-and-developer-checks)
- [Appendix A: production declaration index](#appendix-a-complete-production-declaration-index)
- [Appendix B: test entry-point index](#appendix-b-complete-test-entry-point-index)

## 1. Repository and package map

Run Go commands from `ai_workflows/engine/`. The module is still named
`ai_workflows`, so imports such as `ai_workflows/internal/analysis` do not contain
the physical `engine/` directory. The [module definition](../../engine/go.mod)
requires Go 1.27.2 and declares no external dependencies.

```text
ai_workflows/
  docs/                    Architecture, implementation, setup, strategy
  engine/
    go.mod                 Go module root
    cmd/ai-workflows/       Process entry and application orchestration
    internal/
      analysis/            Domain rules, graph builders, result/report types
      workflow/            Generic DAG contracts, executors and ready policies
      lexical/             Deterministic CPU source-analysis algorithms
      ollama/              HTTP inference client and read-only metadata probes
      metrics/             Generic in-memory task/request observations
      runrecord/           Resolved configuration, identity, and run persistence
    tests/                 Separate test tree mirroring cmd/ and internal/
  data/examples/           Source documents, topic configuration, test answer key
  output/bin/              Generated executable, ignored by Git
  output/runs/             Generated run folders, ignored by Git
```

The six production packages and `main` have these boundaries:

| Package | Owns | Calls/imports from this module |
| --- | --- | --- |
| `cmd/ai-workflows` | Flags, preflight, process cancellation, console output, run lifecycle | `analysis`, `lexical`, `ollama`, `metrics`, `runrecord` |
| `analysis` | Inputs, domain task payloads, T1/T2 graph construction, classification validation, report and domain artifact generation | `workflow`, `lexical`, `metrics` |
| `workflow` | Registered graph validation, readiness scanning, task execution, expansion, result publication | `metrics` |
| `lexical` | Normalization, filtered counts, TF-IDF, cosine, pair ranking and merging | No other project package |
| `ollama` | Request construction, HTTP/response validation, usage extraction, backend metadata | `metrics` |
| `metrics` | Thread-safe event collection, context correlation, clock boundaries, owned snapshots | No other project package |
| `runrecord` | Configuration snapshot, corpus/build/client identity, manifest and artifact lifecycle | `analysis`, `lexical`, `ollama`, `metrics` |

`analysis.Generator` is the small interface implemented by `ollama.Client`; the
domain never imports the concrete Ollama package. This permits deterministic fake
models in tests. The generic scheduler has no document/topic/model/filesystem
logic. The recorder has no built-in task-name meaning; the domain tells it which
task ends the workflow and which roots form a milestone.

```mermaid
flowchart TD
    CLI["cmd/ai-workflows: shared main"] --> A["analysis: domain graph and results"]
    CLI --> O["ollama: client and metadata"]
    CLI --> R["runrecord: identity and persistence"]
    A --> W["workflow: four executors and shared policies"]
    A --> L["lexical: CPU algorithms"]
    A -. "Generator interface" .-> O
    W --> M["metrics: observations"]
    A --> M
    O --> M
    R --> M
    R --> A
    R --> O
    R --> L
```

The dashed edge is runtime interface use, not an `analysis -> ollama` import.

## 2. Shared main: the complete application lifecycle

[main](../../engine/cmd/ai-workflows/main.go#L10) handles process exit and delegates
preflight, execution, and persistence to [run](../../engine/cmd/ai-workflows/run.go#L21).
Both topologies use this entry point. After building the selected topology graph,
`RunConfigured` dispatches it to one of the four executors in section 4.

### 2.1 Enter the application and start setup timing

`main` calls `run`. Any returned error is printed to stderr with an `Error:`
prefix and causes exit status 1. Success returns normally. Keeping `os.Exit`
outside `run` allows `run`'s deferred signal cleanup to execute first.

The first statement in `run` captures `setupStart = time.Now()`. This is the
origin of setup duration and the source of the run's UTC identity timestamp,
not the beginning of workflow makespan. If invoked with `go run`, Go compilation
has already happened before this application code starts.

### 2.2 Parse all flags

The CLI uses the standard `flag` package. These are the complete current options:

| Flag | Default | Used for |
| --- | --- | --- |
| `-executor` | `sequential` | Executor selection/validation |
| `-policy` | `fifo` | FIFO or critical path; critical path requires a concurrent executor |
| `-cost-profile` | empty | Frozen JSON costs required for critical path |
| `-workers` | `1` | Concurrent task goroutines; sequential requires 1 |
| `-inference-limit` | `1` | Admitted inference tasks; sequential requires 1 |
| `-topology` | `T1` | Direct or hierarchical workflow construction |
| `-dataset` | `../data/examples/document-analysis` | Topics and direct document files |
| `-output` | `../output/runs` | Parent directory for run folders |
| `-ollama-url` | `http://localhost:11434` | Backend base URL |
| `-model` | `qwen3:4b-instruct` | Requested local model tag |
| `-context` | `8192` | Requested inference context window |
| `-max-tokens` | `1024` | Requested maximum generated tokens per call |
| `-timeout` | `5m` | Per-generation HTTP client timeout |
| `-chunk-bytes` | `1800` | T2 source-chunk byte cap |
| `-classification-bytes` | `2400` | T2 classification text byte cap |
| `-group-size` | `2` | T2 maximum child summaries per reduction |
| `-top-terms` | `10` | Important source terms retained per topic |
| `-overlap-threshold` | `0.3` | Minimum cosine score for overlap count/candidates |
| `-duplicate-threshold` | `0.9` | Minimum cosine score for duplicate candidates |
| `-pair-batch-size` | `64` | Unique document comparisons per CPU pair task |
| `-max-pairs` | `20` | Maximum retained globally ranked pairs |
| `-metrics` | `false` | Collect timings and traces and suppress live task output |

Implicit choices are temperature zero, nonstreaming generation, no application
retries, no automatic warm-up, and a 512-unit template reserve in the byte-based
input guard. They become recorded configuration even though they have no flags.
Unsent generation options retain backend defaults with unknown effective values.

`-help`/the flag package's normal help handling presents options before a run is
allocated. Unknown flags and parsing failures are handled by the flag package;
extra positional arguments are explicitly rejected after parsing.

### 2.3 Validate configuration in layers

The order in `run` is deliberate:

1. Reject positional arguments and `max-tokens >= context`.
2. Construct and validate `lexical.Config`.
3. Construct and validate `analysis.WorkflowConfig`.
4. Construct `ollama.Client`, which validates transport/generation settings.
5. Load and validate input files.

The lexical validator ([Config.Validate](../../engine/internal/lexical/config.go#L24)) requires positive term/batch/
report limits and finite, ordered thresholds `0 <= overlap <= duplicate <= 1`.
The workflow validator ([WorkflowConfig.Validate](../../engine/internal/analysis/config.go#L37)) accepts all four executors, `T1`/`T2`, FIFO or concurrent critical path, chunk caps of at least four bytes, classification
caps of at least 64 bytes, and group size at least two. The group restriction
ensures a reduction tree shrinks. T2 values are still validated for T1, although
they do not alter T1's task construction.

The CLI trims/uppercases topology names; `RunConfigured` does so again for direct
API callers. Executor names use the exact spelling shown above. Unsupported
executors never silently fall back to sequential execution.

[New](../../engine/internal/ollama/client.go#L25) accepts an absolute HTTP(S) URL with a host, no user-info/query/
fragment, and positive context/output/timeout values. It requires more than
512 units of remaining context after reserving output. Construction only creates
a reusable client; it does not test reachability or generate/load a model.

### 2.4 Load input and preserve original provenance

[Load](../../engine/internal/analysis/dataset.go#L77) reads `topics.json`, decodes a wrapper containing `topics`, then
reads only direct `.txt` children of `documents/` (extension comparison ignores
case). `os.ReadDir` provides filename ordering. Subdirectories and other files
are skipped; inputs are not recursively collected and PDF extraction is absent.

Each document:

1. Is read once as bytes and checked with `utf8.Valid`.
2. Has an initial UTF-8 BOM removed and edge whitespace trimmed for `Document.Text`.
3. Gets its ID from its filename without the actual extension.
4. Gets a `SourceFile` entry with a slash-normalized relative filename, exact
   original byte count, and original SHA-256.

The original topics-file bytes are hashed before the document loop. These hashes
are taken at the reads used by loading, not from a later potentially changed file.
Full CRLF/CR normalization happens in scheduled preparation; loading does not
tokenize, compute vectors, classify, or chunk sources.

[DecodeJSON](../../engine/internal/analysis/dataset.go#L60) uses `DisallowUnknownFields` and a second decode requiring
EOF to reject unknown properties and trailing JSON values. This is not a custom
JSON parser or a duplicate-key detector. [Dataset.Validate](../../engine/internal/analysis/dataset.go#L120) requires
at least one document/topic, valid source UTF-8, nonempty IDs/content/topic
descriptions, and unique document and topic IDs. It does not require balanced
topic populations or known expected classifications.

The runnable [example corpus](../../data/examples/document-analysis/README.md)
contains six documents and three topic definitions. Its answer key is read by
tests, never by `Load` or model tasks.

### 2.5 Establish cancellation and resolve one configuration snapshot

After successful loading, `signal.NotifyContext` attaches `os.Interrupt`
handling to a background context. `defer stop()` releases that signal handling.
The installed context begins at this point, not before flag parsing/file loading.

The CLI constructs `analysis.InferenceSettings` and calls [Resolve](../../engine/internal/runrecord/config.go#L58).
That function records workflow/lexical/inference settings, absolute dataset/output
paths, current working directory, and a copy of the original argument array. It
adds implicit settings, version identifiers, system-prompt hash, the effective worker count,
T2-parameter applicability, development instrumentation/progress modes, and null
parallel controls. It records an absolute path, not a relocated executable-based
path or an inferred resolved symlink target.

Input paths are interpreted relative to the process working directory, including
when running a compiled executable from `output/bin/`. Future schedulers must
receive this same resolved snapshot rather than reconstructing their own defaults.

### 2.6 Collect identity and best-effort metadata outside makespan

[LocalMetadata](../../engine/internal/runrecord/metadata.go#L37) records Go version, `debug.ReadBuildInfo`, executable
SHA-256 when readable, build VCS stamp/dirty flag when present, and separately
observed checkout revision/dirty state. The Git commands share a two-second
context budget. Build and current checkout information are separate because a
binary can outlive the source revision from which it was compiled.

Client environment fields come from runtime OS/architecture, `runtime.NumCPU`,
and `runtime.GOMAXPROCS(0)`. CPU description uses `PROCESSOR_IDENTIFIER` when set,
otherwise Linux `/proc/cpuinfo`'s model-name field when available. Physical-core
count and backend GPU identity are currently null with explanatory reasons.
Logical available CPUs and GOMAXPROCS are not a measured worker count or GPU limit.

[Client.Metadata](../../engine/internal/ollama/metadata.go#L52) queries `/api/version`, `/api/tags`, and `/api/ps`
with a shared three-second budget and a one-second timeout per HTTP request. Its
private `read` closure creates GET requests, requires HTTP 200, decodes JSON, and
closes bodies. Its [canonicalTag](../../engine/internal/ollama/metadata.go#L42) helper appends `:latest` only when
the last model-path component has no tag; matching considers both `name` and
`model` fields.

Matching inventory entries provide digest/quantization. Successful running-model
observations distinguish `resident=false` from an unavailable (`null`) residency
observation, and can provide resident VRAM bytes/context length. Running-model
data can supply digest/quantization if inventory did not. These are pre-workflow
observations, not continuous tracking or pinned-model guarantees. Server
parallelism/settings and GPU hardware identity remain unavailable. No probe
loads/unloads a model or changes server configuration.

[Fingerprint](../../engine/internal/runrecord/fingerprint.go#L43) then builds canonical input identity from loaded data:

- Documents are sorted by ID on a copied slice; topic order is preserved.
- Each source gets a normalized-text SHA-256 using `lexical.NormalizeText`.
- A normalized corpus hash covers ordered topics, normalized document IDs/hashes,
  and normalization version.
- When complete original provenance exists, a separate corpus hash covers file
  inventory (including raw/normalized hashes), ordered topics, and raw topics hash.
- Original byte total and topics-file hash remain null when unavailable, as with
  programmatic datasets that did not come through `Load`.

The private [hash](../../engine/internal/runrecord/fingerprint.go#L37) and [hashJSON](../../engine/internal/runrecord/fingerprint.go#L39) helpers hash bytes and
their JSON-encoded known structures. These are versioned implementation-defined
inventories, not a general JSON canonicalization standard. Fingerprinting does
normalization/hashing only; scheduled lexical features/chunk plans are not reused
from setup. Metadata absence is recorded without stopping otherwise valid work.

### 2.7 Reserve a run and write the initial manifest

Resolved settings, identity, inputs, and metadata go to
[Create](../../engine/internal/runrecord/record.go#L29). It creates the output parent if necessary, reserves a
unique `run-*` directory, assigns schema version 1 and the run ID, sets purpose
`development`, and writes a manifest with workflow `running`, persistence
`pending`, quality `not_evaluated`, and `run.json` as its only artifact path.

The writer supplies a start timestamp if one was not provided; the CLI normally
provides the earlier setup timestamp. Final timestamp is initially null. Initial
write failure returns an error with the allocated directory, which can remain
without a usable manifest. Invalid flags/input preflight never get this far.

With `-metrics`, the CLI creates a recorder with `metrics.New(nil)`, attaches
it with `metrics.WithRecorder`, captures setup elapsed time, and invokes
`analysis.RunConfigured` with a nil progress callback. By default the CLI
passes a callback that prints `Running <ID>` and skips timing and trace collection.
Both modes collect task descriptors in `Result.Execution`.

## 3. Shared data and task contracts

### 3.1 Domain input and output structures in analysis

[dataset.go](../../engine/internal/analysis/dataset.go) defines `Document`, `Topic`, `Dataset`, `SourceFile`, `Assignment`,
and `Classification`. These represent source data/provenance and validated
document-to-topic routing; they are not scheduler state.

The shared domain, task, and artifact contracts are grouped by source file.

| Source | Type | Meaning |
| --- | --- | --- |
| [inference.go](../../engine/internal/analysis/inference.go) | `Generator` | `Generate(ctx, prompt, schema) (string, error)` inference seam |
| [result.go](../../engine/internal/analysis/result.go) | `Summary` | Source/entity ID and text, reused for chunks, groups, documents, topics |
| [result.go](../../engine/internal/analysis/result.go) | `TopicTerms` | Topic ID and important-term weights |
| [result.go](../../engine/internal/analysis/result.go) | `LexicalReport` | Algorithm identifier, per-topic terms, merged findings, retained duplicate candidates |
| [tasks.go](../../engine/internal/analysis/tasks.go) | `TaskOutput` | Typed union of possible task outputs |
| [inference.go](../../engine/internal/analysis/inference.go) | `InferenceSettings` | Recorded endpoint/model/context/output-limit/timeout values |
| [result.go](../../engine/internal/analysis/result.go) | `Result` | Schema-2 domain artifact, final findings, all published task outputs, execution descriptors |

`TaskOutput` fields are `Prepared`, `Plan`, `Assignment`, `Membership`, `Summary`,
`Corpus`, `Vector`, `Pairs`, `Terms`, `Lexical`, and `Report`. For example,
preparation sets `Prepared` (plus `Plan` for T2); classification sets `Assignment`;
all summarization/reduction nodes set `Summary`; the final task sets `Report`.
Pointer fields permit omission of unused variants when serialized.

This is a union by convention, not an automatically checked discriminated union.
Task builders/consumers must agree on which field is populated. Arbitrary malformed
internal task outputs are not universally checked for nil before dereferencing.
The generic scheduler does not validate domain payload structure or prose quality.

The aliases `task = workflow.Task[TaskOutput]` and
`inputs = workflow.Results[TaskOutput]` keep builders readable while preserving
compile-time payload types. Runtime task communication uses Go values, not JSON.

### 3.2 Scheduler contracts in workflow

[Task](../../engine/internal/workflow/task.go#L25) declares `ID`, `DependsOn`, `Resource`, `Run`, and optional
`Expand`. `Run` receives a context and a dependency-only map. `Expand` receives
the successful output and returns a complete batch of new task definitions.
It cannot replace existing IDs or rely on unregistered future tasks.

[Results](../../engine/internal/workflow/task.go#L20) is a map from completed task IDs to typed values.
[Descriptor](../../engine/internal/workflow/task.go#L34) contains only ID, copied dependencies, and resource:
it is safe to serialize, unlike a task with function fields.
[Describe](../../engine/internal/workflow/task.go#L41) defaults an omitted resource to `cpu` in the descriptor
and copies the dependency slice.

Resource strings are `cpu`, `inference`, and `coordination`. They describe
requirements used by concurrent admission and scheduling. They do not measure
CPU core use or GPU execution time.

### 3.3 Ownership and captured inputs

The scheduler owns registered task definitions and the results map. Each `Run`
gets a newly constructed map containing only declared predecessors. Unrelated
published results are not accessible through that map. The payloads themselves
can contain pointers/maps/slices and are not recursively copied or frozen.
Published payloads must therefore be treated as immutable.

Some tasks also capture immutable input at construction: loaded source text,
topic definitions, configuration, or a prepared T2 chunk plan. Dependency isolation
does not mean a task has no captured inputs. Those captures are deliberately
fixed by the workflow, rather than allowing a worker to inspect global results.

Per-iteration captures use the language version declared by the module; document,
topic, chunk, and pair batches retain their own loop values. Dependency slices
and group lists are explicitly copied where new owned collections are needed.

## 4. From the shared graph to an executor and policy

[`RunConfigured`](../../engine/internal/analysis/run.go#L27) validates the
configuration and dataset, copies and sorts documents, and builds the initial
registered graph through [`buildInitialTasks`](../../engine/internal/analysis/tasks.go).
The `Topology` value chooses the task shape: [T1](topology-t1.md) registers direct
document and topic summaries; [T2](topology-t2.md) expands exact source chunks
and bounded reduction trees. Both use the CPU branch in the next section.

The same function creates a `ReadyPolicy` for the concurrent executors. With
`criticalPath`, [`priorityForecast`](../../engine/internal/analysis/priority.go)
provides conservative tails for work that has not been registered yet. It then
selects the executor by `Executor`:

| CLI value | Code entry | Detailed walkthrough |
| --- | --- | --- |
| `sequential` | [`Execute`](../../engine/internal/workflow/sequential.go#L18) | [Sequential reference](sequential.md) |
| `masterWorker` | [`ExecutePoolWithPolicy`](../../engine/internal/workflow/pool.go#L14) | [Persistent pool](persistent-pool.md) |
| `forkJoin` | [`ExecuteForkJoinWithPolicy`](../../engine/internal/workflow/forkjoin.go#L69) | [Fixed fork-join](fixed-fork-join.md) |
| `mapReducer` | [`ExecuteMapReduceWithPolicy`](../../engine/internal/workflow/mapreduce.go#L51) | [MapReduce](map-reduce.md) |

All three concurrent executors use the shared [`ReadyPolicy`](../../engine/internal/workflow/priority.go#L65)
selector after applying their own eligibility limits. Read [FIFO](fifo.md) for
oldest admissible ready work or [critical path](critical-path.md) for frozen-cost
rank selection. Sequential accepts `fifo` in configuration but follows its own
definition-order traversal; `criticalPath` is rejected for it. Task bodies,
inputs and published output types come from the same domain builders in every
combination. The executor guides trace readiness, worker lifetime, barriers,
expansion, publication, cancellation and metrics in detail.

## 5. Shared CPU branch: lexical analysis package by package

[cpu.go](../../engine/internal/analysis/cpu.go) builds the graph. The algorithms live in
[features.go](../../engine/internal/lexical/features.go) and [pairs.go](../../engine/internal/lexical/pairs.go),
with shared settings in [config.go](../../engine/internal/lexical/config.go). Both T1 and T2 use the same full prepared source
corpus here. T2 classification excerpts and chunk summaries never replace the
sources used for TF-IDF or pair comparisons.

### 5.1 Normalize and tokenize with lexical.Prepare

[NormalizeText](../../engine/internal/lexical/features.go#L21) removes an initial BOM, replaces CRLF and remaining CR
with LF, and trims edge whitespace. `NormalizationVersion` identifies this
source-only operation independently of the lexical algorithm version.

[Prepare](../../engine/internal/lexical/features.go#L64) stores that normalized text, then scans runes into tokens:

1. Contiguous Unicode letters/numbers form a token; punctuation/whitespace breaks it.
2. Tokens are lowercased.
3. Tokens shorter than two runes and terms in the fixed English stop-word set
   are discarded.
4. Retained tokens increment `Counts[term]` and total retained `Tokens`.

The private `flush` closure implements filtering/count updates without storing
the complete token sequence. The [stopWords](../../engine/internal/lexical/features.go#L52) initializer constructs
the map from the literal fixed list in source. It is not trained from the corpus
or regenerated by a model. There is no stemming, synonym merging, embedding,
accent folding, or language detection. Context is checked during scanning and
on return; cancellation is cooperative, not instantaneous interruption of every
allocation/sort/normalization operation.

### 5.2 Corpus statistics

The `corpus` CPU task depends on every `prepare:*`, collects `Features` in
canonical document order, and calls [Statistics](../../engine/internal/lexical/features.go#L97). The result stores
`N = number of documents` and each term's document frequency `df(term)`.
Each term is counted at most once per document by iterating `Counts` keys,
regardless of its raw within-document repetition. A zero-vector/stop-word-only
document still contributes to `N`.

### 5.3 Sparse normalized TF-IDF vectors

Each `vector:d` task depends on `prepare:d` and `corpus`. It calls
[BuildVector](../../engine/internal/lexical/features.go#L112) using this exact weighting:

```text
idf(term) = ln((N + 1) / (df(term) + 1)) + 1
raw_weight(term,d) = Counts_d[term] * idf(term)
norm(d) = sqrt(sum(raw_weight(term,d)^2))
normalized_weight = raw_weight / norm, when norm > 0
```

Term frequency is the raw retained count, not logarithmic TF or a fraction of
document length. Terms are sorted before accumulation so Go map iteration does
not alter floating-point summation order. `Vector.Weights` is a sorted sparse
slice of `Weight{Term, Score}`. A document with no retained terms has an empty
weights slice, not NaN or a division-by-zero result.

### 5.4 Plan all unordered pairs into deterministic batches

[PairBatches](../../engine/internal/lexical/pairs.go#L32) visits canonically sorted IDs using `i < j`, yielding every
unordered pair once, never self-pairs. It groups them consecutively by configured
batch size and retains a shorter final batch if necessary. This is materialized
planning, not lazy pair streaming; it requires `O(D^2)` pair storage overall.

The CPU builder creates IDs `pairs:000001`, `pairs:000002`, and so forth. For each
batch it discovers which vectors are needed, then records only those dependency
IDs in canonical vector order. The task-local vector map is constructed from
the provided dependency map; workers are not expected to mutate a global index.

### 5.5 Compute cosine, counts, and bounded local candidates

[Compare](../../engine/internal/lexical/pairs.go#L66) visits the batch's pairs, rejects missing required vectors,
and calls [Cosine](../../engine/internal/lexical/features.go#L142). Cosine is a two-pointer sparse merge dot product
because weights are lexicographically sorted and L2-normalized. Empty vectors
score zero. The result is clamped to `[0,1]` for floating-point excursions.

For every compared pair:

- Increment exact `Compared`.
- If score is `>= overlap_threshold`, increment exact `OverlapCount`, retain the
  candidate, sort, and cap stored candidates at `MaxReportedPairs`.
- Independently, if score is `>= duplicate_threshold`, increment exact
  `DuplicateCount`.

[rankPairs](../../engine/internal/lexical/pairs.go#L51) sorts by descending score, then left document ID, then right
document ID. It establishes one stable tie rule in local batches and global merge.
The local retained list contains overlap candidates only, not all scores.

### 5.6 Merge global overlap findings

The `overlap` CPU task depends on every pair batch and calls [Merge](../../engine/internal/lexical/pairs.go#L102) in
batch-ID order. Exact comparison/overlap/duplicate counts are summed. Retained
local candidates are combined, ranked, and capped to global top K. Per-batch top K
is sufficient to recover global top K under the same total ordering: any discarded
pair already had at least K better-ranked pairs in its own batch.

Counts therefore cover all comparisons even when a displayed list is shorter.
The duplicate-candidate list in the report is filtered from the retained global
list; its length need not equal the exact duplicate count when more than K pairs
qualify. No document is removed, reassigned, or automatically declared a duplicate.

With one document there are no pair batches, but an explicit `overlap` task still
exists with no dependencies and returns zero comparisons. Its position in the
sequential definition list still controls when it actually runs.

### 5.7 Compute important terms per topic

Each `terms:t` task waits for membership and only the topic's source vectors.
[ImportantTerms](../../engine/internal/lexical/features.go#L167) sums normalized vector weights by term over documents
in canonical order, sorts scores descending with lexical tie-breaking, and takes
the requested top-term count. These are aggregate lexical weights, not model
confidence, embeddings, or generated-summary keywords. Empty topics and topics
whose sources contain no retained terms produce an empty list.

### 5.8 CPU branch identity across topologies

For the same sources/configuration, corpus statistics, vectors, pair comparisons,
and overlap findings do not depend on model output. Topic term grouping also
matches when the classifications match. Live classifications can differ between
T1's full text and T2's bounded representation, so per-topic terms and aggregation
shape can legitimately change even though the underlying vectors are unchanged.

Direct low-level lexical APIs assume their documented inputs (for example sorted
normalized vectors for cosine and positive batch sizes); workflow preflight and
builders establish those assumptions. They are not arbitrary-input validation
layers for every externally constructed `Vector` or `Corpus` value.

## 6. Shared model boundary: analysis and Ollama

### 6.1 Serialize one task's source, not scheduler communication

[generate](../../engine/internal/analysis/inference.go#L33) is the common domain prompt helper. It JSON-encodes the
task-specific source object, starts with the instruction, appends a schema
instruction when present, then appends a newline-delimited `SOURCE_JSON:` boundary
and the source JSON. It invokes `Generator.Generate`, propagates errors, rejects
blank output, and trims returned prose/JSON text.

The fixed `PromptVersion` tracks domain instruction/schema semantics. The
system-prompt hash comes from [SystemPromptSHA256](../../engine/internal/ollama/generate.go#L23); version identifiers
are stored in run configuration. Future prompt changes must update the relevant
version rather than treating changed logical work as a scheduler-only change.

### 6.2 Start a correlated request observation

[Client.Generate](../../engine/internal/ollama/generate.go#L28) checks the task context
for a recorder. When present, it hashes the fixed system instruction plus newline
plus actual domain prompt, and calls
`metrics.BeginRequest`. Deferred `End(requestError)` publishes the final accepted/
error state on every ordinary return, including budget or request-encoding errors.
The named return error is important: the deferred observer sees the returned cause.

The fixed system instruction treats source documents/summaries as untrusted data
and asks the model to follow workflow instructions and avoid invented facts.
This is prompt guidance, not a guarantee of model correctness or an application
HTML/Markdown sanitizer.

### 6.3 Enforce the conservative input guard before HTTP

The exact guard is:

```text
budget = context_size - max_generated_tokens - 512
UTF8_bytes(domain_prompt) + UTF8_bytes(system_prompt) <= budget
```

Although context/output settings are token counts, input length is a UTF-8 byte
proxy. This is intentionally conservative and not a tokenizer or a guaranteed
fit for every model/template. The domain prompt includes encoded source/schema
and instructions, so source-JSON escaping and metadata count too. The guard measures
these constructed prompt strings, not the outer HTTP JSON payload's wire size.
A violation returns
an error before `http.Do` and increments local rejection, not HTTP attempts.

### 6.4 Construct and send the request

The payload fields are `model`, `system`, `prompt`, `stream=false`, optional
`format` schema, and `options` containing `temperature=0`, `num_ctx`, and
`num_predict`. Other options, including keep-alive behavior, are not explicitly
set by this program. There is one reusable `http.Client` with configured timeout;
the request is also bound to the task/workflow context.

After JSON encoding/request construction and setting `Content-Type`, the client
calls the request observation's `Attempt`, then `http.Do`. An attempt means the
HTTP transport was invoked, not proof the server received or executed the request.
No application retry loop exists.

### 6.5 Validate response and preserve optional usage

Transport errors propagate with `call Ollama` context. A received response status
is observed and its body is closed on return. Non-200 responses read at most
4096 error-body bytes and return a status/message error.

For HTTP 200, the decoder reads `response`, `done`, `done_reason`, `error`, and
optional `metrics.BackendUsage` fields. Usage is attached before these checks:

1. Reject a backend `error` message.
2. Require `done=true`.
3. Reject `done_reason=length` (output cap reached).
4. Reject blank response text.
5. Return trimmed text.

The client uses normal permissive response decoding for optional/backend fields;
it does not apply the domain's strict unknown-field/trailing-value decoder to
the entire Ollama envelope. Domain classification validation happens afterwards.
An accepted backend response can therefore coexist with a failed classification
task, and the record deliberately preserves both facts.

Optional duration/token fields retain the API names within `backend_usage`:
`total_duration`, `load_duration`, `prompt_eval_count`,
`prompt_eval_cached_count`, `prompt_eval_duration`, `eval_count`, and
`eval_duration`. Durations are nanoseconds. Pointer fields distinguish missing
values from a reported zero. The program does not infer exact backend queue time,
GPU utilization, or raw throughput corrected for all cache behavior.

## 7. Shared metrics: events, clocks, ownership, and aggregates

[recorder.go](../../engine/internal/metrics/recorder.go) owns the recorder and task timing.
[request.go](../../engine/internal/metrics/request.go) tracks backend requests,
[events.go](../../engine/internal/metrics/events.go) records scheduler events, and
[snapshot.go](../../engine/internal/metrics/snapshot.go) copies and aggregates observations.
This package is independent of every other project
package. It stores observations only; it does not schedule tasks, operate model
admission, write run files, or infer domain task IDs.

### 7.1 Recorder state and context propagation

[Recorder](../../engine/internal/metrics/recorder.go#L42) contains a mutex, clock, origin, started/finished flags,
registered task slice/index map, request slice/ID counter, terminal task ID,
named milestone ID lists, final success/failure durations, and cancellation state.
[New](../../engine/internal/metrics/recorder.go#L65) selects `time.Now` unless given an injectable clock. Clock reads
from collector operations are serialized, supporting deterministic tests and
concurrent observations. Each recorder belongs to one run. The CLI attaches
one only with `-metrics` (default false). Direct Go callers can omit the recorder
from their context to skip collecting observations.

Private context-key types prevent accidental key collisions. [WithRecorder](../../engine/internal/metrics/recorder.go#L73)
attaches the collector; [FromContext](../../engine/internal/metrics/recorder.go#L79) retrieves it or nil.
`StartTask` adds the task ID to the context used by `Run`; the model client inherits
that context to correlate every generation call. Replacing it with a fresh
background context inside a worker would lose cancellation/correlation.

### 7.2 Task observation lifecycle

| Hook | State/data change |
| --- | --- |
| `Begin` | Capture workflow origin once |
| `Configure` | Copy terminal/milestone IDs from the domain |
| `Register` | Append a validated task with copied dependencies, registration offset, `pending` status |
| `StartTask` | Set start offset and `running`, return task-correlated context |
| `RunFinished` | Store Run finish and `run_ns = run_finished - started` |
| `TaskFinished` | Store publication/terminal finish and `completed`, `failed`, or `canceled` |
| `Finish` | Set one workflow makespan or time-to-failure and cancellation state |

Failure after a successful Run (for example invalid expansion) is a failed task,
not a completed producer. Pending tasks remain pending when execution stops;
unregistered future tasks are not invented or counted. A per-request deadline
error with an otherwise active workflow context is a failure; cancellation is
recognized from `context.Canceled` or matching parent-context cancellation.

On success, `Finish` uses `Joined` when provided by the domain after concurrent
executor shutdown; sequential uses the configured terminal task's publication
timestamp. Both exclude subsequent result collection. On failure it uses the
time failure is observed at workflow return. Generic callers without a terminal
observation get the finish-call offset instead. Private `offset` computes an
origin-relative elapsed value and `number` creates an optional numeric pointer.

### 7.3 Request observation lifecycle

[RequestObservation](../../engine/internal/metrics/request.go#L39) is local to one client call:

1. `BeginRequest` allocates a monotonically increasing request ID, captures current
   task ID, request start, and prompt hash.
2. `Attempt` records the separate HTTP transport start.
3. `Response` records received status; `Usage` attaches optional decoded usage.
4. `End` captures request finish, request elapsed and optional HTTP elapsed,
   accepted/error state, copies usage pointers, and publishes once to the collector.

Request elapsed includes budget/encoding/client work after observation start.
HTTP elapsed starts immediately before transport invocation and includes response
reading/validation/body close; domain parsing afterwards is outside that client
span. The initial prompt-hash calculation precedes request-observation start but
remains within the enclosing task Run and workflow interval. With metrics
disabled, the Ollama client skips per-request prompt hashing and observation.

An observation handle is not shared across concurrent requests. The recorder
itself is shared safely. Backend metadata GET probes use no generation observation
and are outside makespan; they are not counted as inference attempts.

### 7.4 Snapshot and aggregate semantics

[Recorder.Snapshot](../../engine/internal/metrics/snapshot.go#L46) locks the collector, copies task/request slices,
dependency slices, optional values, and usage fields, then computes:

- Registered/completed/failed/canceled task counts and the current failed-task ID.
- Registered task counts by resource and by ID prefix before the first colon.
- Summed task **Run wall time** by resource.
- HTTP attempts, accepted generation responses, and local rejections.
- Named milestone offsets: null unless every expected ID exists and completed;
  otherwise the maximum terminal finish among them.
- Per-backend-field observed sums and coverage counts.

Requests are sorted by allocated ID in the snapshot even if concurrent
calls finish in another order. [copyPointer](../../engine/internal/metrics/snapshot.go#L187) and [copyUsage](../../engine/internal/metrics/snapshot.go#L195)
ensure snapshots cannot mutate recorder state and published usage does not alias
the client's decoded mutable values. Domain `TaskOutput` payloads follow a
different convention: they are immutable by contract, not deeply cloned here.

Every backend aggregate has `observed_sum`, `reported_requests`, and
`total_requests`. The denominator is all recorded generation calls, including
local rejections. No reported values means a null sum, not zero. Actual reported
zeros contribute to coverage with sum zero. Partial coverage must not be treated
as a complete corpus token total.

Sequential execution has at most one DAG task running at once; the concurrent
executors can record overlapping tasks through these mutex-owned hooks. Summed
task durations are not process CPU time, GPU compute time, or utilization. With
overlap, those sums can exceed makespan and cannot reconstruct it.

### 7.5 Measurement boundaries across topologies and executors

| Metric | Included boundary | Exclusions/qualification |
| --- | --- | --- |
| `setup_ns` | After flag parsing through validation, input loading, metadata, fingerprinting, and the initial manifest write | Ends before workflow invocation |
| `workflow_makespan_ns` | Configured workflow entry through report publication (sequential), worker joins (concurrent) | Null on failed/canceled runs; excludes setup and artifact persistence |
| `time_to_failure_ns` | Workflow entry through returned failure/cancellation observation | Null on success |
| `topic_summaries_ready_ns` | All expected topic roots completed | Secondary milestone, not full CPU/report completion |
| `artifact_save_ns` | Attempt to encode/write successful domain artifacts | Null when not attempted; excludes final manifest serialization/write |

With `-metrics`, the CLI emits console output after finalization and records
`progress_logging: "disabled"`. In-memory instrumentation contributes to workflow
elapsed time. Without `-metrics`, the manifest records `instrumentation: "disabled"`,
and elapsed-time fields are null. See the
[benchmark protocol](../measurement-strategy.md) for comparing executors.

UTC timestamps identify start/end; elapsed durations use Go clock subtraction.
Offsets/durations are integer nanoseconds even when console output formats them
as seconds/milliseconds. Clock resolution can yield zero for very short tasks;
that does not prove they performed no work.

## 8. Return path: result collection, reports, and persistence

### 8.1 Collect domain results after executor completion

When the selected executor returns, `RunConfigured` assigns all published task outputs to
`Result.Tasks`. If membership exists it also copies classification into the
top-level result, even on a later failure. If an error exists it returns that
partial result immediately.

On success it collects document summaries in canonical document order, topic
summaries in configured presentation order, the combined lexical report, and the
final rendered Markdown. `Result.Execution` already contains the descriptor
sequence collected during execution. Deferred metrics finish uses report
publication or worker joins for success, so this extraction is outside primary makespan.

The domain result is schema version 2, separate from schema-1 `run.json`.
It contains full typed per-task outputs, including preparation counts/source,
T2 plans, intermediate summaries, sparse vectors, and bounded pair candidates.
It contains no live task functions or generic mutable scheduler map exported to
workers. The descriptor sequence is not itself a timed trace; observations live
in the manifest.

### 8.2 Render the report deterministically

[renderReport](../../engine/internal/analysis/report.go#L23) uses `strings.Builder` to produce four sections:

1. AI-generated final summaries, in configured topic order.
2. Important source terms per topic, including an empty-terms explanation.
3. Lexical overlap counts/threshold and a bounded ranked-pair table.
4. Potential duplicate candidate count/threshold and retained candidate table.

[tableText](../../engine/internal/analysis/report.go#L12) collapses whitespace and escapes backslashes/Markdown
table-sensitive characters in displayed names/terms/IDs. Source IDs are displayed,
not interpreted as filesystem paths. [writePairs](../../engine/internal/analysis/report.go#L53) formats already-ranked
pairs with six decimal places, or an explicit empty state. Model summary prose is
included as returned; requested plain prose/word counts are not rigidly enforced
and this is not a general HTML/Markdown sanitation pipeline.

Report rendering never calls the model. Lexical similarity remains a heuristic
for human inspection, not proof of duplication, plagiarism, factual accuracy,
semantic equivalence, or model quality. No sources are automatically removed.

### 8.3 Snapshot once and finalize the run

Back in main, the CLI obtains the completed recorder snapshot and calls
[Writer.Finalize](../../engine/internal/runrecord/record.go#L57) with the partial/complete result, workflow error,
and measured setup duration. The writer is coordinator-owned and finalizable
once; it is not a concurrent worker API.

`Finalize`:

1. Rejects repeated finalization and marks the writer finalized.
2. Stores setup duration and snapshot, and maps the generic `topic_summaries`
   milestone to the domain-facing metric field.
3. Counts published per-document assignments, even when membership never finished.
4. Copies comparison count only if `overlap` produced a result; otherwise it is null.
5. Sets workflow status `success`, `failed`, or `canceled`, preserving the cause.
6. On workflow success only, assigns the exact recorded inference settings to
   the result and checks workflow/lexical settings match the manifest snapshot.
7. Measures the domain artifact save attempt with `analysis.SaveTo`.
8. Records paths of regular result/report files that exist, including partial
   persistence availability, and records any persistence failure separately.
9. Sets final UTC timestamp and attempts to replace the manifest.
10. Returns joined workflow/persistence errors without masking either cause.

Quality remains `not_evaluated` even if every HTTP/classification/report check
passes. Persistence `complete` on a failed workflow means its intended failure
record was saved, not that complete domain artifacts exist.

### 8.4 Manifest types and identity fields

[config.go](../../engine/internal/runrecord/config.go) defines the resolved settings.
[manifest.go](../../engine/internal/runrecord/manifest.go) defines the persisted schema,
and [record.go](../../engine/internal/runrecord/record.go) owns the writer lifecycle.

| Structure | Holds |
| --- | --- |
| `Config` | Workflow/lexical/inference snapshots, paths, arguments, fixed choices, worker/control applicability |
| `FixedConfig` | Constants/versions, system-prompt hash, guard/retry/residency/progress/instrumentation rules |
| `Identity` | Run ID, UTC start/end, development purpose, currently-null experiment/repetition |
| `Outcome` | Workflow and persistence statuses/errors plus quality state |
| `Artifacts` | Relative path to record and optional result/report paths |
| `Measurements` | Generic snapshot plus setup/save/topic-milestone/assignment/pair fields |
| `Manifest` | Schema version and all configuration/identity/environment/backend/outcome/metric/artifact sections |
| `Writer` | Run directory, owned lifecycle record, finalization guard |

[fingerprint.go](../../engine/internal/runrecord/fingerprint.go) defines `InputFile` and `Inputs`.
[metadata.go](../../engine/internal/runrecord/metadata.go) defines `Software` and `Environment`. Optional pointers mean missing/not applicable rather than
invented zeros. Null declared server parallelism is distinct from an observed
server value; neither is inferred from the client machine's environment.

### 8.5 Write manifest and domain artifacts

[Writer.write](../../engine/internal/runrecord/record.go#L128) JSON-encodes the manifest with indentation, creates a
temporary sibling `.run-*.tmp`, writes a trailing newline, syncs/closes the file,
then renames it to `run.json`. Deferred cleanup removes the temporary path if
still present. If replacement fails, the earlier running record can remain.
File sync/rename is not an across-all-files transaction or a universal promise
of power-loss durability; native replacement/failure behavior is tested.

[SaveTo](../../engine/internal/analysis/save.go#L38) first calls private [completeResult](../../engine/internal/analysis/save.go#L29): the report must be
nonblank and equal `Tasks["report"].Report`. It encodes the schema-2 result and
writes `results.json` before `report.md`. [writeArtifact](../../engine/internal/analysis/save.go#L55) uses exclusive
creation (`O_CREATE | O_EXCL`) and joins write/close errors. Existing files are
not overwritten, but a later error can leave a partial output folder.

The convenience [Save](../../engine/internal/analysis/save.go#L15) validates completeness, creates a fresh temporary
run directory under a provided parent, and delegates to `SaveTo`. It is retained
for standalone domain callers/tests and does not create a metrics manifest.
The CLI instead uses the directory already reserved by `runrecord.Create`.

### 8.6 Finish console output and process status

After finalization, the CLI prints the configuration and run directory. When
timing is available, it also prints successful makespan or time-to-failure,
completed/registered task counts, HTTP attempts, and accepted generation responses.
It announces all three saved artifacts only when finalization returned no error.
Any returned joined error reaches `main`, which prints it and exits with status 1.
Generated binaries/output remain ignored by Git; committing source does not commit
these run folders. Existing legacy folders without manifests are not rewritten.

## 9. Failure and cancellation walkthrough

| Trigger | Where detected | Observable result |
| --- | --- | --- |
| Invalid flag, unsupported executor, bad limits | Flag parser/main/config validators | Exit before model calls or run directory allocation |
| Invalid/missing dataset | `Load`, `DecodeJSON`, `Dataset.Validate` | Preflight error; no normal run manifest |
| Metadata endpoint/Git/build data unavailable | Best-effort metadata collectors | Nulls/reasons; otherwise valid workflow can continue |
| Interrupt during metadata before allocation | Main's context check | Return cancellation before run creation |
| Initial manifest write fails | `Create` | Error includes reserved directory; no claim of a saved usable record |
| Invalid initial graph | `Order` inside execution | No task bodies run; run record describes workflow failure |
| Oversized prompt | `Client.Generate` before transport | Failed inference task, local rejection, zero attempt for that call |
| HTTP/backend/malformed/incomplete/length/blank response | Ollama adapter | Failed request/task, preserved transport/status/usage when available |
| Valid envelope but invalid assignment | Domain classification decoder/validator | Accepted backend response remains counted; classification task fails |
| CPU error or cancellation | CPU algorithm/context checks | Failed/canceled task, previously published outputs retained in memory |
| Invalid expansion | Expansion/candidate `Order` | Producer not published, no partial registration batch |
| Interrupt during a task/model call | Context propagated to Run/HTTP | Execution stops cooperatively; handled cancellation record retained |
| Domain persistence/configuration mismatch | Finalize/SaveTo | Workflow may remain successful while persistence is failed |
| Final manifest update fails | Writer temporary-file/rename path | Returned persistence error; earlier `running` record may remain |
| Panic, forced process termination, power loss | No recovery layer | Finalization not guaranteed; stale/incomplete record must not count as success |

The CLI retains failure **observations**, not a complete partial `results.json`.
`RunConfigured` callers can inspect partial typed outputs returned with an error.
Tasks not started remain pending; definitions not registered before a failure are
absent, not retrospectively counted. Successful makespan is null on failure, so
an early failure cannot be mistaken for a fast successful execution.

An `os.Interrupt` signal is the installed process-level cancellation hook; this
does not promise every forced termination signal is handled on every platform.
Low-level operations that do not accept/check context (for example some sorting,
file I/O, or a report rendering loop) are not asynchronously preempted by the
workflow's cooperative checks. Finalization itself intentionally proceeds after
handled cancellation to attempt saving the failure record.

## 10. Determinism, scaling, and executor comparison

### 10.1 What is deterministic

For fixed inputs/configuration and deterministic model outputs, ordering is fixed
by copied/sorted document IDs, configured topic order, stable task-definition
scanning, deterministic chunk boundaries, fixed group membership, sorted vector
terms, canonical pair batches, and deterministic score tie rules. Topic construction
does not consult expected labels and group formation does not depend on who finishes
first. T1/T2 CPU findings match when sources/configuration/routing match.

Live model output is not guaranteed byte-identical by temperature zero. T2 can
classify from different text than T1; routing changes can alter topic membership,
term grouping, task-tree size, and call count. Record those outcomes before
attributing timing differences to scheduling.

### 10.2 Costs and current limits

- All source documents, published outputs, T2 chunk texts/plans, graph definitions,
  and detailed observations remain resident until result saving. Artifacts can
  duplicate source/summary information across final and per-task fields.
- Pair planning materializes `D(D-1)/2` pairs; sparse vectors and bounded score
  lists do not remove that quadratic planning cost.
- `Order` and the executor repeatedly scan definitions/dependencies. A conservative
  bound for one repeated topological/readiness walk is `O(V * (V + E))`, not a
  linear `O(V+E)` queue implementation. Expansion repeats graph validation and
  creates a candidate definition slice, so large dynamic graphs add coordinator cost.
- Candidate lists are repeatedly ranked with a small configured K. This bounds
  retained scores, not comparisons or total pair planning memory.
- Whole-source T1 classification/summary or wide topic combination can exceed
  the prompt guard. T2 bounds source bytes and aggregation fan-in, but does not
  guarantee every request fits a model's tokenizer/context/template.
- Cancellation is cooperative and panics are not recovered. Typed-union payload
  correctness and payload immutability are internal contracts.
- Word counts and semantic faithfulness are not enforced. Lexical overlap is not
  semantic similarity or a verified duplicate detector.
- Pool/admission, shared critical-path selection, fixed fork-join and MapReduce are implemented.
  Server parallelism control, CPU/GPU utilization profiling, controlled
  campaigns, experiment-purpose flags, and comparison export remain future work.

These limits describe the reference implementation; this documentation does not
change its algorithms or silently introduce performance optimizations.

### 10.3 What all executors reuse

All four executors receive the same registered domain task graph, typed payloads,
source/prompt rules, CPU algorithms, membership validation, reduction groups and
report renderer. The three concurrent executors share a ready policy; sequential
uses its definition-order reference traversal. Only the executor changes worker
lifetime, task eligibility and extra synchronization. The [sequential](sequential.md),
[pool](persistent-pool.md), [fork-join](fixed-fork-join.md) and
[MapReduce](map-reduce.md) guides trace those dispatch paths. The
[FIFO](fifo.md) and [critical-path](critical-path.md) guides trace selection among
currently admissible tasks. Neither policy changes the following dependencies:

1. Document/chunk summaries wait for their own valid classification.
2. Membership waits for all classifications.
3. Topic roots wait for their own summaries and membership; T2 group roots wait
   for their fixed child summaries.
4. Corpus statistics wait for preparation; vectors, pairs and terms wait only
   for their declared inputs.
5. The final report waits for the lexical report and all topic summaries.

Concurrent workers return outputs; their coordinator validates expansion and
publishes results. Recorder mutexes protect observations, not the domain result
map. Pool and MapReduce use persistent workers, while fork-join creates and joins
fixed lanes for each region. All joined workers/requests finish before the final
snapshot. Sequential successful makespan ends with report publication; concurrent
makespan ends at the worker join.

Compare a concurrent topology against the same sequential topology with matching
inputs, model, prompts, group/chunk rules and instrumentation. T2/T1 duration
ratios compare different workloads rather than scheduler speedups. Current runs
are development runs with uncontrolled residency and unevaluated semantic quality.

## 11. Test coverage and developer checks

Tests live under `engine/tests/`, not next to production files, and import public
project APIs. Private planning/tree behavior is verified through prepared plans,
resolved dependency descriptors, source requests, and published outputs rather
than exporting helpers just for tests. No test requires a live model or GPU.

| Suite | What it establishes |
| --- | --- |
| `tests/internal/workflow` | Stable dependencies, input isolation, invalid/cyclic graphs before side effects, expansion atomicity, failures/cancellation, early descendant traversal |
| `tests/internal/analysis/run_test.go` | T1 routing, unequal/empty topics, full report/artifact round trips, invalid assignment rejection, model failure, canonical order, zero-vector source, dataset loading |
| `tests/internal/analysis/t2_test.go` | UTF-8 exact coverage, sampled provenance, uneven chunks/local joins, several tree levels, singleton/empty handling, CPU parity, typed artifacts, failure/config limits |
| `tests/internal/analysis/executor_test.go` | Unavailable/unknown executor choices stop before inference/execution for both topologies |
| `tests/internal/lexical` | Analytical token/TF-IDF/cosine fixtures, stop words/Unicode, pair coverage, exact counts/bounded top K, zero vectors, limits/cancellation |
| `tests/internal/ollama/client_test.go` | Real HTTP payload contract, backend/error/length/blank/incomplete responses, cancellation and local input budget |
| `tests/internal/ollama/observations_test.go` | Request/task correlation, optional usage presence/zero values, local-vs-HTTP counting, read-only metadata and unavailable observations |
| `tests/internal/metrics` | Injected-clock boundaries, coordinator-vs-Run timing, failed expansion/cancellation, milestone readiness, snapshot ownership, 32 concurrent observation producers |
| `tests/internal/runrecord` | Configuration agreement, identity, initial/final manifest lifecycle, failure/cancellation/request-timeout distinctions, partial persistence and final-write failures |
| `tests/cmd/ai-workflows` | Build/run actual CLI against fake HTTP backend for T1/T2, HTTP failure, invalid classification, and local budget rejection |

The CLI test reads entry-point source files so Go's test-result cache observes
changes that would otherwise be hidden behind its subprocess build. Test files
use temporary directories; fake output does not pollute normal `output/runs/`.
The example answer key is checked only in the dataset test. The fixtures/fakes
inspect the `SOURCE_JSON` boundary and declared group inputs, not incidental
wording elsewhere in the prompt.

Run from `ai_workflows/engine/`:

```sh
go test ./...
go vet ./...
go test "-coverpkg=./internal/..." ./tests/...
```

Use `go test -race ./...` on a supported host with the required compiler/runtime.
An instrumented collector passing race tests does not by itself prove a concurrent
executor's scheduling/result-map synchronization is correct. The
[testing guide](../../engine/tests/README.md) gives suite selection and coverage
details. The full test entry-point index below ties every current named test to
its source, rather than implying semantic model-quality evaluation.

## Appendix A: complete production declaration index

### cmd/ai-workflows/main.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `main` | function | [line 10](../../engine/cmd/ai-workflows/main.go#L10) |

### cmd/ai-workflows/run.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `run` | function | [line 21](../../engine/cmd/ai-workflows/run.go#L21) |

### internal/analysis/config.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `WorkflowConfig` | type | [line 10](../../engine/internal/analysis/config.go#L10) |
| `DefaultWorkflowConfig` | function | [line 23](../../engine/internal/analysis/config.go#L23) |
| `WorkflowConfig.Validate` | method | [line 37](../../engine/internal/analysis/config.go#L37) |

### internal/analysis/cpu.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `buildSourceAnalysisTasks` | function | [line 15](../../engine/internal/analysis/cpu.go#L15) |

### internal/analysis/dataset.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Document` | type | [line 18](../../engine/internal/analysis/dataset.go#L18) |
| `Topic` | type | [line 24](../../engine/internal/analysis/dataset.go#L24) |
| `Dataset` | type | [line 31](../../engine/internal/analysis/dataset.go#L31) |
| `SourceFile` | type | [line 40](../../engine/internal/analysis/dataset.go#L40) |
| `Assignment` | type | [line 48](../../engine/internal/analysis/dataset.go#L48) |
| `Classification` | type | [line 54](../../engine/internal/analysis/dataset.go#L54) |
| `DecodeJSON` | function | [line 60](../../engine/internal/analysis/dataset.go#L60) |
| `Load` | function | [line 77](../../engine/internal/analysis/dataset.go#L77) |
| `Dataset.Validate` | method | [line 120](../../engine/internal/analysis/dataset.go#L120) |
| `Dataset.ValidateClassification` | method | [line 151](../../engine/internal/analysis/dataset.go#L151) |

### internal/analysis/forkjoin.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `fixedForkPlan` | function | [line 14](../../engine/internal/analysis/forkjoin.go#L14) |

### internal/analysis/hierarchy.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `reductionSubject` | type | [line 13](../../engine/internal/analysis/hierarchy.go#L13) |
| `buildReductionTree` | function | [line 22](../../engine/internal/analysis/hierarchy.go#L22) |
| `reductionTask` | function | [line 44](../../engine/internal/analysis/hierarchy.go#L44) |
| `buildDocumentTasks` | function | [line 88](../../engine/internal/analysis/hierarchy.go#L88) |

### internal/analysis/inference.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Generator` | type | [line 13](../../engine/internal/analysis/inference.go#L13) |
| `InferenceSettings` | type | [line 19](../../engine/internal/analysis/inference.go#L19) |
| `PromptVersion` | const | [line 29](../../engine/internal/analysis/inference.go#L29) |
| `generate` | function | [line 33](../../engine/internal/analysis/inference.go#L33) |
| `classificationTask` | function | [line 55](../../engine/internal/analysis/inference.go#L55) |

### internal/analysis/mapreduce.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `mapReducePlan` | function | [line 13](../../engine/internal/analysis/mapreduce.go#L13) |

### internal/analysis/planning.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `ChunkingVersion` | const | [line 11](../../engine/internal/analysis/planning.go#L11) |
| `TextRange` | type | [line 14](../../engine/internal/analysis/planning.go#L14) |
| `Chunk` | type | [line 20](../../engine/internal/analysis/planning.go#L20) |
| `ClassificationSource` | type | [line 28](../../engine/internal/analysis/planning.go#L28) |
| `DocumentPlan` | type | [line 37](../../engine/internal/analysis/planning.go#L37) |
| `planDocument` | function | [line 46](../../engine/internal/analysis/planning.go#L46) |
| `classificationSource` | function | [line 81](../../engine/internal/analysis/planning.go#L81) |
| `sourceWindow` | function | [line 105](../../engine/internal/analysis/planning.go#L105) |

### internal/analysis/priority.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `CostProfile` | type | [line 13](../../engine/internal/analysis/priority.go#L13) |
| `LoadCostProfile` | function | [line 22](../../engine/internal/analysis/priority.go#L22) |
| `CostProfile.Validate` | method | [line 48](../../engine/internal/analysis/priority.go#L48) |
| `priorityForecast` | function | [line 57](../../engine/internal/analysis/priority.go#L57) |

### internal/analysis/report.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `tableText` | function | [line 12](../../engine/internal/analysis/report.go#L12) |
| `renderReport` | function | [line 23](../../engine/internal/analysis/report.go#L23) |
| `writePairs` | function | [line 53](../../engine/internal/analysis/report.go#L53) |

### internal/analysis/result.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Summary` | type | [line 9](../../engine/internal/analysis/result.go#L9) |
| `TopicTerms` | type | [line 15](../../engine/internal/analysis/result.go#L15) |
| `LexicalReport` | type | [line 21](../../engine/internal/analysis/result.go#L21) |
| `Result` | type | [line 30](../../engine/internal/analysis/result.go#L30) |

### internal/analysis/run.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Run` | function | [line 15](../../engine/internal/analysis/run.go#L15) |
| `RunWithConfig` | function | [line 20](../../engine/internal/analysis/run.go#L20) |
| `RunConfigured` | function | [line 27](../../engine/internal/analysis/run.go#L27) |

### internal/analysis/save.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Save` | function | [line 15](../../engine/internal/analysis/save.go#L15) |
| `completeResult` | function | [line 29](../../engine/internal/analysis/save.go#L29) |
| `SaveTo` | function | [line 38](../../engine/internal/analysis/save.go#L38) |
| `writeArtifact` | function | [line 55](../../engine/internal/analysis/save.go#L55) |

### internal/analysis/tasks.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `TaskOutput` | type | [line 13](../../engine/internal/analysis/tasks.go#L13) |
| `task` | type | [line 28](../../engine/internal/analysis/tasks.go#L28) |
| `inputs` | type | [line 30](../../engine/internal/analysis/tasks.go#L30) |
| `buildInitialTasks` | function | [line 34](../../engine/internal/analysis/tasks.go#L34) |

### internal/analysis/topic.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `buildTopicTasks` | function | [line 13](../../engine/internal/analysis/topic.go#L13) |
| `groupDocuments` | function | [line 119](../../engine/internal/analysis/topic.go#L119) |

### internal/lexical/config.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Config` | type | [line 10](../../engine/internal/lexical/config.go#L10) |
| `DefaultConfig` | function | [line 19](../../engine/internal/lexical/config.go#L19) |
| `Config.Validate` | method | [line 24](../../engine/internal/lexical/config.go#L24) |

### internal/lexical/features.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Version` | const | [line 15](../../engine/internal/lexical/features.go#L15) |
| `NormalizationVersion` | const | [line 19](../../engine/internal/lexical/features.go#L19) |
| `NormalizeText` | function | [line 21](../../engine/internal/lexical/features.go#L21) |
| `Features` | type | [line 26](../../engine/internal/lexical/features.go#L26) |
| `Corpus` | type | [line 33](../../engine/internal/lexical/features.go#L33) |
| `Weight` | type | [line 39](../../engine/internal/lexical/features.go#L39) |
| `Vector` | type | [line 46](../../engine/internal/lexical/features.go#L46) |
| `stopWords` | var initializer | [line 52](../../engine/internal/lexical/features.go#L52) |
| `Prepare` | function | [line 64](../../engine/internal/lexical/features.go#L64) |
| `Statistics` | function | [line 97](../../engine/internal/lexical/features.go#L97) |
| `BuildVector` | function | [line 112](../../engine/internal/lexical/features.go#L112) |
| `Cosine` | function | [line 142](../../engine/internal/lexical/features.go#L142) |
| `ImportantTerms` | function | [line 167](../../engine/internal/lexical/features.go#L167) |

### internal/lexical/pairs.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Pair` | type | [line 10](../../engine/internal/lexical/pairs.go#L10) |
| `PairScore` | type | [line 16](../../engine/internal/lexical/pairs.go#L16) |
| `PairBatch` | type | [line 23](../../engine/internal/lexical/pairs.go#L23) |
| `PairBatches` | function | [line 32](../../engine/internal/lexical/pairs.go#L32) |
| `rankPairs` | function | [line 51](../../engine/internal/lexical/pairs.go#L51) |
| `Compare` | function | [line 66](../../engine/internal/lexical/pairs.go#L66) |
| `Merge` | function | [line 102](../../engine/internal/lexical/pairs.go#L102) |

### internal/metrics/events.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `RankUpdate` | type | [line 9](../../engine/internal/metrics/events.go#L9) |
| `copyRanks` | function | [line 15](../../engine/internal/metrics/events.go#L15) |
| `Recorder.Priorities` | method | [line 23](../../engine/internal/metrics/events.go#L23) |
| `ScopeEvent` | type | [line 33](../../engine/internal/metrics/events.go#L33) |
| `RegionEvent` | type | [line 44](../../engine/internal/metrics/events.go#L44) |
| `StageEvent` | type | [line 48](../../engine/internal/metrics/events.go#L48) |
| `ShuffleGroup` | type | [line 56](../../engine/internal/metrics/events.go#L56) |
| `ShuffleEvent` | type | [line 63](../../engine/internal/metrics/events.go#L63) |
| `Recorder.Placement` | method | [line 72](../../engine/internal/metrics/events.go#L72) |
| `Recorder.RegionStart` | method | [line 85](../../engine/internal/metrics/events.go#L85) |
| `Recorder.RegionEnd` | method | [line 95](../../engine/internal/metrics/events.go#L95) |
| `Recorder.Joined` | method | [line 121](../../engine/internal/metrics/events.go#L121) |
| `Recorder.MapKey` | method | [line 131](../../engine/internal/metrics/events.go#L131) |
| `Recorder.TaskStage` | method | [line 144](../../engine/internal/metrics/events.go#L144) |
| `Recorder.StageStart` | method | [line 156](../../engine/internal/metrics/events.go#L156) |
| `Recorder.StageEnd` | method | [line 177](../../engine/internal/metrics/events.go#L177) |
| `Recorder.Shuffled` | method | [line 203](../../engine/internal/metrics/events.go#L203) |

### internal/metrics/recorder.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `contextKey` | type | [line 12](../../engine/internal/metrics/recorder.go#L12) |
| `taskKey` | type | [line 14](../../engine/internal/metrics/recorder.go#L14) |
| `Task` | type | [line 18](../../engine/internal/metrics/recorder.go#L18) |
| `Recorder` | type | [line 42](../../engine/internal/metrics/recorder.go#L42) |
| `New` | function | [line 65](../../engine/internal/metrics/recorder.go#L65) |
| `WithRecorder` | function | [line 73](../../engine/internal/metrics/recorder.go#L73) |
| `FromContext` | function | [line 79](../../engine/internal/metrics/recorder.go#L79) |
| `Recorder.Begin` | method | [line 85](../../engine/internal/metrics/recorder.go#L85) |
| `Recorder.Configure` | method | [line 100](../../engine/internal/metrics/recorder.go#L100) |
| `Recorder.offset` | method | [line 113](../../engine/internal/metrics/recorder.go#L113) |
| `number` | function | [line 115](../../engine/internal/metrics/recorder.go#L115) |
| `Recorder.Register` | method | [line 118](../../engine/internal/metrics/recorder.go#L118) |
| `StartTask` | function | [line 136](../../engine/internal/metrics/recorder.go#L136) |
| `Recorder.Ready` | method | [line 151](../../engine/internal/metrics/recorder.go#L151) |
| `Recorder.Capacity` | method | [line 167](../../engine/internal/metrics/recorder.go#L167) |
| `Recorder.Dispatch` | method | [line 193](../../engine/internal/metrics/recorder.go#L193) |
| `StartWorkerTask` | function | [line 205](../../engine/internal/metrics/recorder.go#L205) |
| `RunFinished` | function | [line 219](../../engine/internal/metrics/recorder.go#L219) |
| `TaskFinished` | function | [line 238](../../engine/internal/metrics/recorder.go#L238) |
| `Recorder.Finish` | method | [line 263](../../engine/internal/metrics/recorder.go#L263) |

### internal/metrics/request.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `BackendUsage` | type | [line 10](../../engine/internal/metrics/request.go#L10) |
| `Request` | type | [line 22](../../engine/internal/metrics/request.go#L22) |
| `RequestObservation` | type | [line 39](../../engine/internal/metrics/request.go#L39) |
| `BeginRequest` | function | [line 47](../../engine/internal/metrics/request.go#L47) |
| `RequestObservation.Attempt` | method | [line 68](../../engine/internal/metrics/request.go#L68) |
| `RequestObservation.Response` | method | [line 80](../../engine/internal/metrics/request.go#L80) |
| `RequestObservation.Usage` | method | [line 87](../../engine/internal/metrics/request.go#L87) |
| `RequestObservation.End` | method | [line 94](../../engine/internal/metrics/request.go#L94) |

### internal/metrics/snapshot.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Aggregate` | type | [line 10](../../engine/internal/metrics/snapshot.go#L10) |
| `Snapshot` | type | [line 18](../../engine/internal/metrics/snapshot.go#L18) |
| `Recorder.Snapshot` | method | [line 46](../../engine/internal/metrics/snapshot.go#L46) |
| `copyPointer` | function | [line 187](../../engine/internal/metrics/snapshot.go#L187) |
| `copyUsage` | function | [line 195](../../engine/internal/metrics/snapshot.go#L195) |

### internal/ollama/client.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Client` | type | [line 15](../../engine/internal/ollama/client.go#L15) |
| `New` | function | [line 25](../../engine/internal/ollama/client.go#L25) |

### internal/ollama/generate.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `TemplateReserve` | const | [line 18](../../engine/internal/ollama/generate.go#L18) |
| `systemPrompt` | const | [line 20](../../engine/internal/ollama/generate.go#L20) |
| `SystemPromptSHA256` | function | [line 23](../../engine/internal/ollama/generate.go#L23) |
| `Client.Generate` | method | [line 28](../../engine/internal/ollama/generate.go#L28) |

### internal/ollama/metadata.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Metadata` | type | [line 15](../../engine/internal/ollama/metadata.go#L15) |
| `modelMetadata` | type | [line 31](../../engine/internal/ollama/metadata.go#L31) |
| `canonicalTag` | function | [line 42](../../engine/internal/ollama/metadata.go#L42) |
| `Client.Metadata` | method | [line 52](../../engine/internal/ollama/metadata.go#L52) |

### internal/runrecord/config.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Config` | type | [line 14](../../engine/internal/runrecord/config.go#L14) |
| `FixedConfig` | type | [line 32](../../engine/internal/runrecord/config.go#L32) |
| `Resolve` | function | [line 58](../../engine/internal/runrecord/config.go#L58) |

### internal/runrecord/fingerprint.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `InputFile` | type | [line 13](../../engine/internal/runrecord/fingerprint.go#L13) |
| `Inputs` | type | [line 24](../../engine/internal/runrecord/fingerprint.go#L24) |
| `hash` | function | [line 37](../../engine/internal/runrecord/fingerprint.go#L37) |
| `hashJSON` | function | [line 39](../../engine/internal/runrecord/fingerprint.go#L39) |
| `Fingerprint` | function | [line 43](../../engine/internal/runrecord/fingerprint.go#L43) |

### internal/runrecord/manifest.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Identity` | type | [line 10](../../engine/internal/runrecord/manifest.go#L10) |
| `Outcome` | type | [line 21](../../engine/internal/runrecord/manifest.go#L21) |
| `Artifacts` | type | [line 29](../../engine/internal/runrecord/manifest.go#L29) |
| `Measurements` | type | [line 35](../../engine/internal/runrecord/manifest.go#L35) |
| `Manifest` | type | [line 46](../../engine/internal/runrecord/manifest.go#L46) |

### internal/runrecord/metadata.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Software` | type | [line 13](../../engine/internal/runrecord/metadata.go#L13) |
| `Environment` | type | [line 24](../../engine/internal/runrecord/metadata.go#L24) |
| `LocalMetadata` | function | [line 37](../../engine/internal/runrecord/metadata.go#L37) |

### internal/runrecord/record.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Writer` | type | [line 21](../../engine/internal/runrecord/record.go#L21) |
| `Create` | function | [line 29](../../engine/internal/runrecord/record.go#L29) |
| `Writer.Finalize` | method | [line 57](../../engine/internal/runrecord/record.go#L57) |
| `Writer.write` | method | [line 128](../../engine/internal/runrecord/record.go#L128) |

### internal/workflow/concurrent.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `executeConcurrent` | function | [line 13](../../engine/internal/workflow/concurrent.go#L13) |

### internal/workflow/forkjoin.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Placement` | type | [line 12](../../engine/internal/workflow/forkjoin.go#L12) |
| `ForkPlan` | type | [line 19](../../engine/internal/workflow/forkjoin.go#L19) |
| `assignPartitions` | function | [line 26](../../engine/internal/workflow/forkjoin.go#L26) |
| `ExecuteForkJoin` | function | [line 62](../../engine/internal/workflow/forkjoin.go#L62) |
| `ExecuteForkJoinWithPolicy` | function | [line 69](../../engine/internal/workflow/forkjoin.go#L69) |

### internal/workflow/graph.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Order` | function | [line 11](../../engine/internal/workflow/graph.go#L11) |
| `expandTasks` | function | [line 73](../../engine/internal/workflow/graph.go#L73) |
| `dependencyInputs` | function | [line 96](../../engine/internal/workflow/graph.go#L96) |

### internal/workflow/mapreduce.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Stage` | type | [line 12](../../engine/internal/workflow/mapreduce.go#L12) |
| `MapPlacement` | type | [line 21](../../engine/internal/workflow/mapreduce.go#L21) |
| `KeyGroup` | type | [line 29](../../engine/internal/workflow/mapreduce.go#L29) |
| `MapReducePlan` | type | [line 37](../../engine/internal/workflow/mapreduce.go#L37) |
| `ExecuteMapReduce` | function | [line 44](../../engine/internal/workflow/mapreduce.go#L44) |
| `ExecuteMapReduceWithPolicy` | function | [line 51](../../engine/internal/workflow/mapreduce.go#L51) |
| `mapReduceState` | type | [line 58](../../engine/internal/workflow/mapreduce.go#L58) |
| `compareStage` | function | [line 70](../../engine/internal/workflow/mapreduce.go#L70) |
| `mapReduceState.validate` | method | [line 82](../../engine/internal/workflow/mapreduce.go#L82) |
| `mapReduceState.accept` | method | [line 135](../../engine/internal/workflow/mapreduce.go#L135) |
| `mapReduceState.advance` | method | [line 206](../../engine/internal/workflow/mapreduce.go#L206) |
| `mapReduceState.allows` | method | [line 237](../../engine/internal/workflow/mapreduce.go#L237) |
| `mapReduceState.observe` | method | [line 243](../../engine/internal/workflow/mapreduce.go#L243) |
| `mapReduceState.inputs` | method | [line 253](../../engine/internal/workflow/mapreduce.go#L253) |
| `mapReduceState.close` | method | [line 276](../../engine/internal/workflow/mapreduce.go#L276) |

### internal/workflow/pool.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `ExecutePool` | function | [line 8](../../engine/internal/workflow/pool.go#L8) |
| `ExecutePoolWithPolicy` | function | [line 14](../../engine/internal/workflow/pool.go#L14) |

### internal/workflow/priority.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Costs` | type | [line 13](../../engine/internal/workflow/priority.go#L13) |
| `Costs.Families` | method | [line 31](../../engine/internal/workflow/priority.go#L31) |
| `Costs.Validate` | method | [line 53](../../engine/internal/workflow/priority.go#L53) |
| `ReadyPolicy` | type | [line 65](../../engine/internal/workflow/priority.go#L65) |
| `PoolPolicy` | type | [line 73](../../engine/internal/workflow/priority.go#L73) |
| `readyPolicy` | type | [line 77](../../engine/internal/workflow/priority.go#L77) |
| `newReadyPolicy` | function | [line 83](../../engine/internal/workflow/priority.go#L83) |
| `readyPolicy.update` | method | [line 97](../../engine/internal/workflow/priority.go#L97) |
| `readyPolicy.choose` | method | [line 115](../../engine/internal/workflow/priority.go#L115) |
| `UpwardRanks` | function | [line 122](../../engine/internal/workflow/priority.go#L122) |
| `selectReady` | function | [line 167](../../engine/internal/workflow/priority.go#L167) |

### internal/workflow/sequential.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Execute` | function | [line 18](../../engine/internal/workflow/sequential.go#L18) |

### internal/workflow/task.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Resource` | type | [line 7](../../engine/internal/workflow/task.go#L7) |
| `CPU` | const | [line 11](../../engine/internal/workflow/task.go#L11) |
| `Inference` | const | [line 13](../../engine/internal/workflow/task.go#L13) |
| `Coordination` | const | [line 15](../../engine/internal/workflow/task.go#L15) |
| `Results` | type | [line 20](../../engine/internal/workflow/task.go#L20) |
| `Task` | type | [line 25](../../engine/internal/workflow/task.go#L25) |
| `Descriptor` | type | [line 34](../../engine/internal/workflow/task.go#L34) |
| `Describe` | function | [line 41](../../engine/internal/workflow/task.go#L41) |

### internal/workflow/worker.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `workerJob` | type | [line 11](../../engine/internal/workflow/worker.go#L11) |
| `workerCompletion` | type | [line 16](../../engine/internal/workflow/worker.go#L16) |
| `workerRegion` | type | [line 26](../../engine/internal/workflow/worker.go#L26) |
| `startWorkers` | function | [line 32](../../engine/internal/workflow/worker.go#L32) |
| `workerRegion.close` | method | [line 54](../../engine/internal/workflow/worker.go#L54) |
| `workerRegion.wait` | method | [line 60](../../engine/internal/workflow/worker.go#L60) |

## Appendix B: complete test entry-point index

### tests/cmd/ai-workflows/cli_test.go

| Test function | Source |
| --- | --- |
| `TestCLIRecords` | [line 21](../../engine/tests/cmd/ai-workflows/cli_test.go#L21) |

### tests/internal/analysis/executor_test.go

| Test function | Source |
| --- | --- |
| `TestExecutorSelectionRejectsUnavailableStrategies` | [line 15](../../engine/tests/internal/analysis/executor_test.go#L15) |

### tests/internal/analysis/forkjoin_test.go

| Test function | Source |
| --- | --- |
| `TestForkJoinTopologyParity` | [line 17](../../engine/tests/internal/analysis/forkjoin_test.go#L17) |

### tests/internal/analysis/mapreduce_test.go

| Test function | Source |
| --- | --- |
| `TestMapReduceTopologyParity` | [line 18](../../engine/tests/internal/analysis/mapreduce_test.go#L18) |

### tests/internal/analysis/pool_test.go

| Test function | Source |
| --- | --- |
| `TestPoolTopologyParity` | [line 17](../../engine/tests/internal/analysis/pool_test.go#L17) |

### tests/internal/analysis/priority_test.go

| Test function | Source |
| --- | --- |
| `TestCriticalPathProfilePreflight` | [line 15](../../engine/tests/internal/analysis/priority_test.go#L15) |

### tests/internal/analysis/run_test.go

| Test function | Source |
| --- | --- |
| `TestMixedSequentialPipeline` | [line 97](../../engine/tests/internal/analysis/run_test.go#L97) |
| `TestInvalidClassificationStopsExecution` | [line 170](../../engine/tests/internal/analysis/run_test.go#L170) |
| `TestSummaryFailure` | [line 196](../../engine/tests/internal/analysis/run_test.go#L196) |
| `TestCanonicalDocumentOrder` | [line 215](../../engine/tests/internal/analysis/run_test.go#L215) |
| `TestSingleZeroVectorDocument` | [line 234](../../engine/tests/internal/analysis/run_test.go#L234) |
| `TestExampleDataset` | [line 255](../../engine/tests/internal/analysis/run_test.go#L255) |
| `TestLoadRejectsBadDocuments` | [line 278](../../engine/tests/internal/analysis/run_test.go#L278) |

### tests/internal/analysis/t2_test.go

| Test function | Source |
| --- | --- |
| `TestT2PlanningAndClassificationRepresentation` | [line 22](../../engine/tests/internal/analysis/t2_test.go#L22) |
| `TestT2MixedPipelineAndLocalJoins` | [line 157](../../engine/tests/internal/analysis/t2_test.go#L157) |
| `TestT2DeepReductionAndSingletons` | [line 246](../../engine/tests/internal/analysis/t2_test.go#L246) |
| `TestT2ValidationAndFailure` | [line 306](../../engine/tests/internal/analysis/t2_test.go#L306) |

### tests/internal/lexical/lexical_test.go

| Test function | Source |
| --- | --- |
| `TestPrepare` | [line 15](../../engine/tests/internal/lexical/lexical_test.go#L15) |
| `TestTFIDFAndCosine` | [line 26](../../engine/tests/internal/lexical/lexical_test.go#L26) |
| `TestPairCoverageAndBoundedMerging` | [line 63](../../engine/tests/internal/lexical/lexical_test.go#L63) |
| `TestValidationAndCancellation` | [line 111](../../engine/tests/internal/lexical/lexical_test.go#L111) |

### tests/internal/metrics/recorder_test.go

| Test function | Source |
| --- | --- |
| `TestWorkflowBoundariesAndExpansion` | [line 17](../../engine/tests/internal/metrics/recorder_test.go#L17) |
| `TestExpansionFailureAndCancellation` | [line 58](../../engine/tests/internal/metrics/recorder_test.go#L58) |
| `TestConcurrentCollectionAndMissingBackendFields` | [line 101](../../engine/tests/internal/metrics/recorder_test.go#L101) |
| `TestJoinedTimingAndRegionOwnership` | [line 153](../../engine/tests/internal/metrics/recorder_test.go#L153) |
| `TestStageAndShuffleSnapshotOwnership` | [line 184](../../engine/tests/internal/metrics/recorder_test.go#L184) |

### tests/internal/ollama/client_test.go

| Test function | Source |
| --- | --- |
| `TestGenerateRequest` | [line 17](../../engine/tests/internal/ollama/client_test.go#L17) |
| `TestGenerateFailures` | [line 54](../../engine/tests/internal/ollama/client_test.go#L54) |
| `TestCancelledRequest` | [line 88](../../engine/tests/internal/ollama/client_test.go#L88) |
| `TestPromptBudget` | [line 101](../../engine/tests/internal/ollama/client_test.go#L101) |

### tests/internal/ollama/observations_test.go

| Test function | Source |
| --- | --- |
| `TestRequestObservations` | [line 17](../../engine/tests/internal/ollama/observations_test.go#L17) |
| `TestMetadataProbes` | [line 50](../../engine/tests/internal/ollama/observations_test.go#L50) |

### tests/internal/runrecord/record_test.go

| Test function | Source |
| --- | --- |
| `TestSuccessfulT1AndT2Records` | [line 101](../../engine/tests/internal/runrecord/record_test.go#L101) |
| `TestFailureAndCancellationRecords` | [line 156](../../engine/tests/internal/runrecord/record_test.go#L156) |
| `TestPersistenceFailures` | [line 190](../../engine/tests/internal/runrecord/record_test.go#L190) |
| `TestInputIdentity` | [line 247](../../engine/tests/internal/runrecord/record_test.go#L247) |

### tests/internal/workflow/forkjoin_priority_test.go

| Test function | Source |
| --- | --- |
| `TestForkJoinCriticalPathScope` | [line 16](../../engine/tests/internal/workflow/forkjoin_priority_test.go#L16) |
| `TestForkJoinCriticalPathExpansion` | [line 87](../../engine/tests/internal/workflow/forkjoin_priority_test.go#L87) |
| `TestForkJoinCriticalPathFailureJoinsWorkers` | [line 117](../../engine/tests/internal/workflow/forkjoin_priority_test.go#L117) |

### tests/internal/workflow/forkjoin_test.go

| Test function | Source |
| --- | --- |
| `TestForkJoinPipelineOwnershipAndRegions` | [line 15](../../engine/tests/internal/workflow/forkjoin_test.go#L15) |
| `TestForkJoinFailuresAndPlanValidation` | [line 91](../../engine/tests/internal/workflow/forkjoin_test.go#L91) |

### tests/internal/workflow/mapreduce_test.go

| Test function | Source |
| --- | --- |
| `TestMapReducePipelineShuffleAndBarriers` | [line 17](../../engine/tests/internal/workflow/mapreduce_test.go#L17) |
| `TestMapReduceInvalidShuffleAndExpansion` | [line 122](../../engine/tests/internal/workflow/mapreduce_test.go#L122) |
| `TestMapReduceFailureAndCancellationJoinWorkers` | [line 187](../../engine/tests/internal/workflow/mapreduce_test.go#L187) |
| `TestMapReduceCurrentStageExpansion` | [line 270](../../engine/tests/internal/workflow/mapreduce_test.go#L270) |

### tests/internal/workflow/pool_test.go

| Test function | Source |
| --- | --- |
| `TestPoolAdmissionAndWorkerBound` | [line 17](../../engine/tests/internal/workflow/pool_test.go#L17) |
| `TestPoolFailureJoinsWorkers` | [line 142](../../engine/tests/internal/workflow/pool_test.go#L142) |
| `TestPoolCancellationAndExpansion` | [line 183](../../engine/tests/internal/workflow/pool_test.go#L183) |
| `TestPoolActiveCancellation` | [line 208](../../engine/tests/internal/workflow/pool_test.go#L208) |

### tests/internal/workflow/priority_test.go

| Test function | Source |
| --- | --- |
| `TestCriticalPathRanksAndSelection` | [line 18](../../engine/tests/internal/workflow/priority_test.go#L18) |
| `TestCriticalPathTiesForecastAndSnapshot` | [line 52](../../engine/tests/internal/workflow/priority_test.go#L52) |

### tests/internal/workflow/sequential_test.go

| Test function | Source |
| --- | --- |
| `TestDependencyOrder` | [line 14](../../engine/tests/internal/workflow/sequential_test.go#L14) |
| `TestInvalidGraphsHaveNoSideEffects` | [line 47](../../engine/tests/internal/workflow/sequential_test.go#L47) |
| `TestStopsOnFailureAndCancellation` | [line 72](../../engine/tests/internal/workflow/sequential_test.go#L72) |
| `TestDynamicRegistration` | [line 93](../../engine/tests/internal/workflow/sequential_test.go#L93) |
| `TestInvalidExpansion` | [line 109](../../engine/tests/internal/workflow/sequential_test.go#L109) |
| `TestCancellationAfterTask` | [line 129](../../engine/tests/internal/workflow/sequential_test.go#L129) |
| `TestExpansionPreservesEarlyBranchProgress` | [line 142](../../engine/tests/internal/workflow/sequential_test.go#L142) |
