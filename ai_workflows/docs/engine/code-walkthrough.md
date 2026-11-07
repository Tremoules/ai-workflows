# Code walkthrough: shared application, sequential T1, and sequential T2

Originally documented at `de145f9`; updated 2026-11-07 for the pool, fixed fork-join and MapReduce with shared policies.
This is a source-oriented walkthrough of the implemented program, including its
normal path, data contracts, algorithms, instrumentation, error paths, and tests.
It complements the short [engine overview](../engine.md), the focused
[T1](sequential-t1.md) and [T2](sequential-t2.md) guides, and the
[run-record specification](../run-records.md).

## Reading map and terminology

There are now four executors: sequential, masterWorker, forkJoin and mapReducer,
each supporting T1 and T2. Topology defines work;
the executor defines scheduling. Sections 4–7 detail the sequential reference
and shared builders. The [persistent-pool chapter](persistent-pool.md) covers
exactly-p workers, admissible FIFO, independent inference admission, shared expansion,
failure shutdown and scheduler observations. The [fixed fork-join chapter](fixed-fork-join.md) covers frozen lanes, four structural
regions, additional barriers and the flat T2 branch restriction. The
[MapReduce chapter](map-reduce.md) covers bulk stages, keyed routing and dynamic
reduction rounds. No lexical/model algorithm is copied.

A workflow task is not a separate persistent AI agent. An inference task submits
its own generation prompt; this program has no autonomous agent loop or shared
chat-history object. A Go worker is an executor slot that can perform CPU,
inference, or coordination tasks, while Ollama manages the model's hardware work.

Read the shared application sections first, then the sequential executor section,
then either topology. The later metrics/persistence sections explain what happens
around both flows. The appendices provide complete source and test inventories
and the concrete example traces, without requiring generated files to be in Git.

- [1. Repository and package map](#1-repository-and-package-map)
- [2. Shared main: the complete application lifecycle](#2-shared-main-the-complete-application-lifecycle)
- [3. Shared data and task contracts](#3-shared-data-and-task-contracts)
- [4. Sequential executor: validation, readiness, and publication](#4-sequential-executor-validation-readiness-and-publication)
- [5. Sequential T1: direct document and topic aggregation](#5-sequential-t1-direct-document-and-topic-aggregation)
- [6. Shared CPU branch: lexical analysis package by package](#6-shared-cpu-branch-lexical-analysis-package-by-package)
- [7. Sequential T2: chunk plans and hierarchical reductions](#7-sequential-t2-chunk-plans-and-hierarchical-reductions)
- [8. Shared model boundary: analysis and Ollama](#8-shared-model-boundary-analysis-and-ollama)
- [9. Shared metrics: events, clocks, ownership, and aggregates](#9-shared-metrics-events-clocks-ownership-and-aggregates)
- [10. Return path: result collection, reports, and persistence](#10-return-path-result-collection-reports-and-persistence)
- [11. Failure and cancellation walkthrough](#11-failure-and-cancellation-walkthrough)
- [12. Determinism, scaling, and future executors](#12-determinism-scaling-and-future-executors)
- [13. Test coverage and developer checks](#13-test-coverage-and-developer-checks)
- [Appendix A: example task traces](#appendix-a-example-task-traces)
- [Appendix B: complete production declaration index](#appendix-b-complete-production-declaration-index)
- [Appendix C: complete test entry-point index](#appendix-c-complete-test-entry-point-index)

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
      workflow/            Generic sequential DAG executor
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
    A --> W["workflow: sequential executor"]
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

Primary source: [main.go](../../engine/cmd/ai-workflows/main.go), especially [main](../../engine/cmd/ai-workflows/main.go#L21) and [run](../../engine/cmd/ai-workflows/main.go#L30). The same
application shell serves both current topologies. RunConfigured selects Execute or ExecutePool without changing the domain graph.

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

The lexical validator ([Config.Validate](../../engine/internal/lexical/pairs.go#L26)) requires positive term/batch/
report limits and finite, ordered thresholds `0 <= overlap <= duplicate <= 1`.
The workflow validator ([WorkflowConfig.Validate](../../engine/internal/analysis/planning.go#L34)) accepts sequential or masterWorker, `T1`/`T2`, chunk caps of at least four bytes, classification
caps of at least 64 bytes, and group size at least two. The group restriction
ensures a reduction tree shrinks. T2 values are still validated for T1, although
they do not alter T1's task construction.

The CLI trims/uppercases topology names; `RunConfigured` does so again for direct
API callers. Executor names use the exact spelling shown above. Unsupported
executors never silently fall back to sequential execution.

[New](../../engine/internal/ollama/client.go#L41) accepts an absolute HTTP(S) URL with a host, no user-info/query/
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
JSON parser or a duplicate-key detector. [Dataset.Validate](../../engine/internal/analysis/dataset.go#L115) requires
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

The CLI constructs `analysis.InferenceSettings` and calls [Resolve](../../engine/internal/runrecord/record.go#L65).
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

[LocalMetadata](../../engine/internal/runrecord/metadata.go#L123) records Go version, `debug.ReadBuildInfo`, executable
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

[Fingerprint](../../engine/internal/runrecord/metadata.go#L49) then builds canonical input identity from loaded data:

- Documents are sorted by ID on a copied slice; topic order is preserved.
- Each source gets a normalized-text SHA-256 using `lexical.NormalizeText`.
- A normalized corpus hash covers ordered topics, normalized document IDs/hashes,
  and normalization version.
- When complete original provenance exists, a separate corpus hash covers file
  inventory (including raw/normalized hashes), ordered topics, and raw topics hash.
- Original byte total and topics-file hash remain null when unavailable, as with
  programmatic datasets that did not come through `Load`.

The private [hash](../../engine/internal/runrecord/metadata.go#L44) and [hashJSON](../../engine/internal/runrecord/metadata.go#L45) helpers hash bytes and
their JSON-encoded known structures. These are versioned implementation-defined
inventories, not a general JSON canonicalization standard. Fingerprinting does
normalization/hashing only; scheduled lexical features/chunk plans are not reused
from setup. Metadata absence is recorded without stopping otherwise valid work.

### 2.7 Reserve a run and write the initial manifest

`metrics.New(nil)` creates a fresh recorder with `time.Now` as its clock.
An initial empty snapshot, resolved settings, identity, inputs, and metadata go
to [Create](../../engine/internal/runrecord/record.go#L174). It creates the output parent if necessary, reserves a
unique `run-*` directory, assigns schema version 1 and the run ID, sets purpose
`development`, and writes a manifest with workflow `running`, persistence
`pending`, quality `not_evaluated`, and `run.json` as its only artifact path.

The writer supplies a start timestamp if one was not provided; the CLI normally
provides the earlier setup timestamp. Final timestamp is initially null. Initial
write failure returns an error with the allocated directory, which can remain
without a usable manifest. Invalid flags/input preflight never get this far.

The CLI prints the configuration summary and run directory, captures setup
elapsed time, attaches the recorder with `metrics.WithRecorder`, and invokes
`analysis.RunConfigured`. The remainder of its normal return path is covered
after the executor/topology/package walkthroughs.

## 3. Shared data and task contracts

### 3.1 Domain input and output structures in analysis

[dataset.go](../../engine/internal/analysis/dataset.go) defines `Document`, `Topic`, `Dataset`, `SourceFile`, `Assignment`,
and `Classification`. These represent source data/provenance and validated
document-to-topic routing; they are not scheduler state.

[run.go](../../engine/internal/analysis/run.go) defines the shared domain/task/artifact contracts:

| Type | Meaning |
| --- | --- |
| `Generator` | `Generate(ctx, prompt, schema) (string, error)` inference seam |
| `Summary` | Source/entity ID and text, reused for chunks, groups, documents, topics |
| `TopicTerms` | Topic ID and important-term weights |
| `LexicalReport` | Algorithm identifier, per-topic terms, merged findings, retained duplicate candidates |
| `TaskOutput` | Typed union of possible task outputs |
| `InferenceSettings` | Recorded endpoint/model/context/output-limit/timeout values |
| `Result` | Schema-2 domain artifact, final findings, all published task outputs, execution descriptors |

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

[Task](../../engine/internal/workflow/sequential.go#L33) declares `ID`, `DependsOn`, `Resource`, `Run`, and optional
`Expand`. `Run` receives a context and a dependency-only map. `Expand` receives
the successful output and returns a complete batch of new task definitions.
It cannot replace existing IDs or rely on unregistered future tasks.

[Results](../../engine/internal/workflow/sequential.go#L28) is a map from completed task IDs to typed values.
[Descriptor](../../engine/internal/workflow/sequential.go#L42) contains only ID, copied dependencies, and resource:
it is safe to serialize, unlike a task with function fields.
[Describe](../../engine/internal/workflow/sequential.go#L49) defaults an omitted resource to `cpu` in the descriptor
and copies the dependency slice.

Resource strings are `cpu`, `inference`, and `coordination`. They describe work
requirements and future admission/scheduling needs. They do not establish CPU
cores consumed, GPU execution time, an active semaphore, or concurrent workers.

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

## 4. Sequential executor: validation, readiness, and publication

### 4.1 Domain entry before scheduler execution

The public API chain is [Run](../../engine/internal/analysis/run.go#L89) -> [RunWithConfig](../../engine/internal/analysis/run.go#L94) ->
[RunConfigured](../../engine/internal/analysis/run.go#L101). `Run` supplies default lexical settings; `RunWithConfig`
preserves the default T1 workload with explicit lexical settings; `RunConfigured`
accepts both workflow and lexical configuration. The CLI calls the last directly.
Direct API use does not automatically create manifests or an Ollama client.

At `RunConfigured` entry:

1. Find the optional recorder on the context and begin workflow timing.
2. Defer `Finish(ctx, runError)` so all ordinary return paths close timing.
3. Canonicalize topology, initialize the schema-2 result, and validate workflow,
   dataset, lexical settings, and non-nil model again.
4. Copy/sort document order by ID without reordering the caller's slice.
5. Configure terminal task `report` and milestone `topic_summaries` containing
   every expected `combine:<topic ID>` root, including empty topics.
6. Build initial tasks, then select `workflow.Execute` or `workflow.ExecutePool` with a progress callback.

Repeated validation and graph construction are inside workflow timing; input
loading and CLI preflight were outside it. With no attached recorder the nil-safe
hooks leave the domain API usable, and no timing artifact is written.

### 4.2 Validate the whole registered graph with Order

[Order](../../engine/internal/workflow/sequential.go#L60) performs validation before any initial task runs:

- IDs cannot be blank/whitespace-only or repeated.
- Each task needs a `Run` function.
- Resources must be omitted or one of the three known labels.
- Every dependency must exist in the registered graph and cannot be repeated
  within one task.
- A stable topological walk must be able to consume the entire graph; otherwise
  a dependency cycle is reported, even if some independent task was runnable.

The walk scans definitions for the first not-yet-ordered task whose dependencies
are already ordered. `Order` returns that valid order, but `Execute` uses it to
validate the graph, not as a precomputed execution schedule. `Execute` performs
its own readiness scan because expansion can change the registered graph.

This is a repeated scanning algorithm, not a linear-time ready-queue algorithm.
The same whole-graph validation runs for each candidate expansion batch.

### 4.3 Execute exactly one ready task

[Execute](../../engine/internal/workflow/sequential.go#L126) follows this loop:

```text
validate initial graph
register validated initial task observations
copy initial definitions; create empty results map
while published result count < registered task count:
    check context
    scan task definitions from the beginning
    skip completed tasks
    build a fresh map of declared dependency results
    skip any task whose dependency is missing
    choose the first ready task
    call onStart(descriptor); check context again
    attach task ID and record task start
    call Run(taskContext, dependencyInputs)
    record Run finish
    stop on Run error or observed cancellation
    if Expand exists:
        obtain additions from successful output
        insert additions immediately after this producer in a candidate definition list
        validate the entire candidate graph
        register addition observations and replace the definition list
    publish the producer's output to results
    record successful task finish/publication
    restart scanning
return results and the final context status
```

If no ready task exists while unfinished definitions remain, execution returns
`no eligible task remains`. There is no task goroutine launch, worker queue,
work stealing, semaphore, parallel FIFO policy, or critical-path ranking here.
The net/http implementation may use its own goroutines internally; that does
not turn this DAG executor into a parallel scheduler.

### 4.4 Expansion is atomic registration, not a partial result

T1 expands once after `membership`; T2 also expands after each preparation.
The scheduler checks additions together with **all** existing definitions before
registering any addition or publishing the producer result. New tasks can depend
on completed/existing tasks and siblings from their batch. A failed expansion
does not leave part of the batch executable and does not publish its producer.

Insertion immediately after the producer is a traversal choice: newly ready
descendants can run before unrelated later roots. It does not bypass dependencies.
For T2, new chunks still wait for the pre-existing classification task even
though their definitions were inserted before it.

Task `Run` timing ends before expansion/validation. Task terminal timing includes
the coordinator interval through publication or an expansion failure. Graph
registration and output publication are separate events.

### 4.5 Progress, errors, and descriptors

The analysis callback appends each supplied descriptor to `Result.Execution`,
then the CLI prints `Running <ID>`. It runs before the second context check and
before `metrics.StartTask`. Thus on cancellation triggered at that boundary a
descriptor/progress message may exist without a task having actually started.
On ordinary successful runs, every task has one descriptor and one output.

Run errors are wrapped with the task ID; expansion errors are wrapped with an
`expand task` context. `%w` preserves error causes for `errors.Is`. Published
earlier outputs are returned on failure; the failed task's returned value is not
published. Panic recovery is not implemented: these guarantees concern returned
errors and handled context cancellation, not arbitrary panics or process death.

## 5. Sequential T1: direct document and topic aggregation

Use `-executor sequential -topology T1`. Main builders are [buildInitialTasks](../../engine/internal/analysis/run.go#L176),
[buildSourceAnalysisTasks](../../engine/internal/analysis/cpu.go#L15), [classificationTask](../../engine/internal/analysis/inference.go#L40), and
[buildTopicTasks](../../engine/internal/analysis/topic.go#L13). The CPU branch in the next section is shared with T2.

### 5.1 Construct the initial T1 graph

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

### 5.2 Prepare a document

`prepare:d` calls [Prepare](../../engine/internal/lexical/features.go#L64) with the captured loaded source. It
normalizes source text and computes filtered lexical counts in one scheduled CPU
task. T1 does not set `TaskOutput.Plan`. The prepared text remains readable source
text with case/punctuation, while `Counts` and `Tokens` describe filtered tokens.

This task is both the model-source preparation and the beginning of lexical
analysis. Corpus statistics, vectors, comparisons, and topic terms remain later
tasks rather than being calculated in loading or main.

### 5.3 Classify exactly that document

[classificationTask](../../engine/internal/analysis/inference.go#L40) creates a schema requiring only `document_id`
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

### 5.4 Summarize the same document

`summarize:d` waits only for preparation and **its own** valid classification.
It supplies `Document{ID, prepared.Text}` to the model and requests 80–120 English
words of plain prose preserving facts/limitations. The assignment is a control
dependency; the summarization prompt does not consume the topic assignment or
include unrelated source documents.

There is no global classification-to-summary barrier. In the actual sequential
walk, one document's preparation/classification/summary completes before the next
document begins, because those definitions precede later document roots.

### 5.5 Execute the CPU branch, then finalize membership

After all document branches in this stable sequential traversal, CPU definitions
run: corpus statistics, each vector, pair batches, and overlap merge. `membership`
is listed after them, although **its declared dependencies are only all
classifications**, not the CPU graph or all document summaries. This ordering is
an execution artifact of the current scanner, not an extra DAG dependency.

The membership body gathers assignments in canonical document order and calls
[Dataset.ValidateClassification](../../engine/internal/analysis/dataset.go#L146). That checks every assignment refers
to a known document/topic, each document appears once, and no document is missing.
Empty topics are permitted. It publishes a `Classification` and expands the graph
using actual routing, never the answer key.

### 5.6 Build routed topic tasks after membership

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
finalization gate. It does not depend on unrelated topics' summaries. A future
parallel executor may exploit that eligibility; current sequential definition
order does not overlap the work.

### 5.7 Join source findings and produce the final report

The same expansion adds `lexical-report` and `report` after topic tasks:

- `lexical-report` waits for `overlap` and all `terms:*` results, packages the
  algorithm/term/findings fields, and filters retained pairs above the duplicate
  threshold into `DuplicateCandidates`.
- `report` waits for `lexical-report` and all final `combine:*` outputs, orders
  summaries by configured topic order, and calls the deterministic renderer.

Neither task makes a model request. Report assembly and the return/persistence
path are detailed in section 10.

### 5.8 T1 task and inference counts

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

## 6. Shared CPU branch: lexical analysis package by package

The graph builder is [cpu.go](../../engine/internal/analysis/cpu.go), while algorithms and their configurations live in
[features.go](../../engine/internal/lexical/features.go) and [pairs.go](../../engine/internal/lexical/pairs.go). Both T1 and T2 use the same full prepared source
corpus here. T2 classification excerpts and chunk summaries never replace the
sources used for TF-IDF or pair comparisons.

### 6.1 Normalize and tokenize with lexical.Prepare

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

### 6.2 Corpus statistics

The `corpus` CPU task depends on every `prepare:*`, collects `Features` in
canonical document order, and calls [Statistics](../../engine/internal/lexical/features.go#L97). The result stores
`N = number of documents` and each term's document frequency `df(term)`.
Each term is counted at most once per document by iterating `Counts` keys,
regardless of its raw within-document repetition. A zero-vector/stop-word-only
document still contributes to `N`.

### 6.3 Sparse normalized TF-IDF vectors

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

### 6.4 Plan all unordered pairs into deterministic batches

[PairBatches](../../engine/internal/lexical/pairs.go#L59) visits canonically sorted IDs using `i < j`, yielding every
unordered pair once, never self-pairs. It groups them consecutively by configured
batch size and retains a shorter final batch if necessary. This is materialized
planning, not lazy pair streaming; it requires `O(D^2)` pair storage overall.

The CPU builder creates IDs `pairs:000001`, `pairs:000002`, and so forth. For each
batch it discovers which vectors are needed, then records only those dependency
IDs in canonical vector order. The task-local vector map is constructed from
the provided dependency map; workers are not expected to mutate a global index.

### 6.5 Compute cosine, counts, and bounded local candidates

[Compare](../../engine/internal/lexical/pairs.go#L93) visits the batch's pairs, rejects missing required vectors,
and calls [Cosine](../../engine/internal/lexical/features.go#L142). Cosine is a two-pointer sparse merge dot product
because weights are lexicographically sorted and L2-normalized. Empty vectors
score zero. The result is clamped to `[0,1]` for floating-point excursions.

For every compared pair:

- Increment exact `Compared`.
- If score is `>= overlap_threshold`, increment exact `OverlapCount`, retain the
  candidate, sort, and cap stored candidates at `MaxReportedPairs`.
- Independently, if score is `>= duplicate_threshold`, increment exact
  `DuplicateCount`.

[rankPairs](../../engine/internal/lexical/pairs.go#L78) sorts by descending score, then left document ID, then right
document ID. It establishes one stable tie rule in local batches and global merge.
The local retained list contains overlap candidates only, not all scores.

### 6.6 Merge global overlap findings

The `overlap` CPU task depends on every pair batch and calls [Merge](../../engine/internal/lexical/pairs.go#L129) in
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

### 6.7 Compute important terms per topic

Each `terms:t` task waits for membership and only the topic's source vectors.
[ImportantTerms](../../engine/internal/lexical/features.go#L167) sums normalized vector weights by term over documents
in canonical order, sorts scores descending with lexical tie-breaking, and takes
the requested top-term count. These are aggregate lexical weights, not model
confidence, embeddings, or generated-summary keywords. Empty topics and topics
whose sources contain no retained terms produce an empty list.

### 6.8 CPU branch identity across topologies

For the same sources/configuration, corpus statistics, vectors, pair comparisons,
and overlap findings do not depend on model output. Topic term grouping also
matches when the classifications match. Live classifications can differ between
T1's full text and T2's bounded representation, so per-topic terms and aggregation
shape can legitimately change even though the underlying vectors are unchanged.

Direct low-level lexical APIs assume their documented inputs (for example sorted
normalized vectors for cosine and positive batch sizes); workflow preflight and
builders establish those assumptions. They are not arbitrary-input validation
layers for every externally constructed `Vector` or `Corpus` value.

## 7. Sequential T2: chunk plans and hierarchical reductions

Use `-executor sequential -topology T2`. It still uses [Execute](../../engine/internal/workflow/sequential.go#L126),
the same CPU builder, classification validator, model adapter, report assembler,
metrics, and run writer. Changed construction is in [planning.go](../../engine/internal/analysis/planning.go), [hierarchy.go](../../engine/internal/analysis/hierarchy.go),
the T2 branch of [buildInitialTasks](../../engine/internal/analysis/run.go#L176), and [buildTopicTasks](../../engine/internal/analysis/topic.go#L13).

### 7.1 Initial graph: preparation and classification, without summary roots yet

For each document the initial T2 graph includes `prepare:d` and `classify:d`.
It does **not** initially include `summarize:d` because chunk counts and their
document reduction structure are produced by scheduled preparation. The same CPU
tasks and membership gate are initially defined as for T1.

The preparation `Run` calls lexical preparation and then [planDocument](../../engine/internal/analysis/planning.go#L108),
returning `Prepared` plus a `DocumentPlan`. Before publishing that result, the
preparation's `Expand` callback calls [buildDocumentTasks](../../engine/internal/analysis/hierarchy.go#L83) to register chunk and document
aggregation tasks as one validated batch. Planning is CPU task work; constructing
and validating the new task definitions is coordinator work after Run.

### 7.2 Plan exact byte-covering source chunks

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

### 7.3 Construct bounded classification text with provenance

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

### 7.4 Register document work and preserve early progress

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

### 7.5 Summarize each source chunk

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

### 7.6 Build bounded document reduction levels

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

### 7.7 Execute reductionTask: model, pass-through, or empty case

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

### 7.8 Route documents and build topic reduction trees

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

### 7.9 Actual sequential traversal and context limits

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

### 7.10 General T2 task and call counts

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

## 8. Shared model boundary: analysis and Ollama

### 8.1 Serialize one task's source, not scheduler communication

[generate](../../engine/internal/analysis/inference.go#L18) is the common domain prompt helper. It JSON-encodes the
task-specific source object, starts with the instruction, appends a schema
instruction when present, then appends a newline-delimited `SOURCE_JSON:` boundary
and the source JSON. It invokes `Generator.Generate`, propagates errors, rejects
blank output, and trims returned prose/JSON text.

The fixed `PromptVersion` tracks domain instruction/schema semantics. The
system-prompt hash comes from [SystemPromptSHA256](../../engine/internal/ollama/client.go#L27); version identifiers
are stored in run configuration. Future prompt changes must update the relevant
version rather than treating changed logical work as a scheduler-only change.

### 8.2 Start a correlated request observation

[Client.Generate](../../engine/internal/ollama/client.go#L59) receives the task context, hashes the fixed system
instruction plus newline plus actual domain prompt, and calls
`metrics.BeginRequest`. Deferred `End(requestError)` publishes the final accepted/
error state on every ordinary return, including budget or request-encoding errors.
The named return error is important: the deferred observer sees the returned cause.

The fixed system instruction treats source documents/summaries as untrusted data
and asks the model to follow workflow instructions and avoid invented facts.
This is prompt guidance, not a guarantee of model correctness or an application
HTML/Markdown sanitizer.

### 8.3 Enforce the conservative input guard before HTTP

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

### 8.4 Construct and send the request

The payload fields are `model`, `system`, `prompt`, `stream=false`, optional
`format` schema, and `options` containing `temperature=0`, `num_ctx`, and
`num_predict`. Other options, including keep-alive behavior, are not explicitly
set by this program. There is one reusable `http.Client` with configured timeout;
the request is also bound to the task/workflow context.

After JSON encoding/request construction and setting `Content-Type`, the client
calls the request observation's `Attempt`, then `http.Do`. An attempt means the
HTTP transport was invoked, not proof the server received or executed the request.
No application retry loop exists.

### 8.5 Validate response and preserve optional usage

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

## 9. Shared metrics: events, clocks, ownership, and aggregates

Primary source: [recorder.go](../../engine/internal/metrics/recorder.go). This package is independent of every other project
package. It stores observations only; it does not schedule tasks, operate model
admission, write run files, or infer domain task IDs.

### 9.1 Recorder state and context propagation

[Recorder](../../engine/internal/metrics/recorder.go#L108) contains a mutex, clock, origin, started/finished flags,
registered task slice/index map, request slice/ID counter, terminal task ID,
named milestone ID lists, final success/failure durations, and cancellation state.
[New](../../engine/internal/metrics/recorder.go#L131) selects `time.Now` unless given an injectable clock. Clock reads
from collector operations are serialized, supporting deterministic tests and
future concurrent observations. One recorder belongs to one run, not a reusable
multi-run global singleton.

Private context-key types prevent accidental key collisions. [WithRecorder](../../engine/internal/metrics/recorder.go#L139)
attaches the collector; [FromContext](../../engine/internal/metrics/recorder.go#L145) retrieves it or nil.
`StartTask` adds the task ID to the context used by `Run`; the model client inherits
that context to correlate every generation call. Replacing it with a fresh
background context inside a future worker would lose cancellation/correlation.

### 9.2 Task observation lifecycle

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

### 9.3 Request observation lifecycle

[RequestObservation](../../engine/internal/metrics/recorder.go#L358) is local to one client call:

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
remains within the enclosing task Run and workflow interval.

An observation handle is not shared across concurrent requests. The recorder
itself is shared safely. Backend metadata GET probes use no generation observation
and are outside makespan; they are not counted as inference attempts.

### 9.4 Snapshot and aggregate semantics

[Recorder.Snapshot](../../engine/internal/metrics/recorder.go#L424) locks the collector, copies task/request slices,
dependency slices, optional values, and usage fields, then computes:

- Registered/completed/failed/canceled task counts and the current failed-task ID.
- Registered task counts by resource and by ID prefix before the first colon.
- Summed task **Run wall time** by resource.
- HTTP attempts, accepted generation responses, and local rejections.
- Named milestone offsets: null unless every expected ID exists and completed;
  otherwise the maximum terminal finish among them.
- Per-backend-field observed sums and coverage counts.

Requests are sorted by allocated ID in the snapshot even if future concurrent
calls finish in another order. [copyPointer](../../engine/internal/metrics/recorder.go#L672) and [copyUsage](../../engine/internal/metrics/recorder.go#L680)
ensure snapshots cannot mutate recorder state and published usage does not alias
the client's decoded mutable values. Domain `TaskOutput` payloads follow a
different convention: they are immutable by contract, not deeply cloned here.

Every backend aggregate has `observed_sum`, `reported_requests`, and
`total_requests`. The denominator is all recorded generation calls, including
local rejections. No reported values means a null sum, not zero. Actual reported
zeros contribute to coverage with sum zero. Partial coverage must not be treated
as a complete corpus token total.

Current sequential execution has at most one DAG task executing at once, but
these mutex-owned hooks already accept concurrent observations. Their sums are
still not process CPU time, GPU compute time, or CPU/GPU utilization. With future
overlapping tasks, sums can exceed makespan and cannot be added to reconstruct it.

### 9.5 Measurement boundaries recorded for both topologies

| Metric | Included boundary | Exclusions/qualification |
| --- | --- | --- |
| `setup_ns` | From CLI setup start through metadata, identity, initial manifest, and configuration printing | Ends before workflow invocation; no model warm-up added |
| `workflow_makespan_ns` | Configured workflow entry through report publication (sequential), worker joins (concurrent) | Null on failed/canceled runs; excludes setup and artifact persistence |
| `time_to_failure_ns` | Workflow entry through returned failure/cancellation observation | Null on success |
| `topic_summaries_ready_ns` | All expected topic roots completed | Secondary milestone, not full CPU/report completion |
| `artifact_save_ns` | Attempt to encode/write successful domain artifacts | Null when not attempted; excludes final manifest serialization/write |

UTC timestamps identify start/end; elapsed durations use Go clock subtraction.
Offsets/durations are integer nanoseconds even when console output formats them
as seconds/milliseconds. Clock resolution can yield zero for very short tasks;
that does not prove they performed no work.

## 10. Return path: result collection, reports, and persistence

### 10.1 Collect domain results after Execute

When `Execute` returns, `RunConfigured` assigns all published task outputs to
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

### 10.2 Render the report deterministically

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

### 10.3 Snapshot once and finalize the run

Back in main, the CLI obtains the completed recorder snapshot and calls
[Writer.Finalize](../../engine/internal/runrecord/record.go#L202) with the partial/complete result, workflow error,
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

### 10.4 Manifest types and identity fields

[record.go](../../engine/internal/runrecord/record.go) declares the configuration/lifecycle schema:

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

[metadata.go](../../engine/internal/runrecord/metadata.go) declares `InputFile`, `Inputs`, `Software`, and `Environment` as
described in startup. Optional pointers mean missing/not applicable rather than
invented zeros. Null declared server parallelism is distinct from an observed
server value; neither is inferred from the client machine's environment.

### 10.5 Write manifest and domain artifacts

[Writer.write](../../engine/internal/runrecord/record.go#L264) JSON-encodes the manifest with indentation, creates a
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

### 10.6 Finish console output and process status

The CLI prints successful makespan or time-to-failure, completed/registered task
counts, HTTP attempts, and accepted generation responses when timing is available.
It announces all three saved artifacts only when finalization returned no error.
Any returned joined error reaches `main`, which prints it and exits with status 1.
Generated binaries/output remain ignored by Git; committing source does not commit
these run folders. Existing legacy folders without manifests are not rewritten.

## 11. Failure and cancellation walkthrough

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

## 12. Determinism, scaling, and future executors

### 12.1 What is deterministic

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

### 12.2 Costs and current limits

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

### 12.3 What a future executor should reuse

The shared CLI/preflight/configuration, domain source/prompt rules, typed task
payloads, CPU algorithms, membership validation, deterministic groups, report
renderer, metrics contexts, and manifest lifecycle should stay consistent.
Each parallel strategy needs a real dispatch path; changing the reserved name
validator alone would not implement it.

A parallel implementation must explicitly own readiness, active tasks, dynamic
registration, completion/result publication, cancellation/shutdown, worker count,
and inference admission. Workers should return outputs and emit observations;
the coordinator should merge/publish results and register expansions. Recorder
mutexes protect observation maps, **not** the domain's shared results map.

Preserve these dependency rules:

1. Document/chunk summaries wait only for their own valid classification, not an
   added all-classifications summary stage.
2. Membership waits for all classifications before topic membership is final.
3. T1 topic roots wait for their own summaries; T2 group roots wait for fixed own
   children plus membership, with final roots transitively covering the topic.
4. Corpus statistics wait for all preparation; vectors/pair batches/terms wait
   only for declared required inputs.
5. Final report waits for all final topic summaries and the lexical-report join.

Add readiness/dispatch/worker-start/admission observations at well-defined points.
Do not interpret current task start as all of those future events. Wait for
workers/requests to stop before taking the final snapshot or writing artifacts.
Update resolved worker/policy/admission/backend controls when they actually exist.

Compare each parallel topology against its equivalent sequential topology with
the same sources, routing protocol, prompts, group/chunk rules, model digest and
settings, resource controls, instrumentation/logging, and residency protocol.
T2/T1 duration ratios are workload comparisons, not scheduler speedups. Current
records are explicitly development runs with uncontrolled residency and unevaluated
semantic quality; speedup/efficiency/statistical summaries belong to later matched
campaign analysis.

## 13. Test coverage and developer checks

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
An instrumented collector passing race tests does not by itself prove a future
parallel executor's scheduling/result-map synchronization is correct. The
[testing guide](../../engine/tests/README.md) gives suite selection and coverage
details. The full test entry-point index below ties every current named test to
its source, rather than implying semantic model-quality evaluation.

## Appendix A: example task traces

The following concrete traces use the supplied six-document corpus with all three
topics populated as expected, default lexical settings, and group size two.
They were checked against successful development-run records. They document task
ordering/shape, not benchmark results or guaranteed classification outputs for
every model. Each trace includes all tasks, resources, and dependency IDs.

### T1 example: all 36 tasks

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

### T2 example: all 48 tasks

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

## Appendix B: complete production declaration index

### cmd/ai-workflows/main.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `main` | function | [line 21](../../engine/cmd/ai-workflows/main.go#L21) |
| `run` | function | [line 30](../../engine/cmd/ai-workflows/main.go#L30) |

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
| `Dataset.Validate` | method | [line 115](../../engine/internal/analysis/dataset.go#L115) |
| `Dataset.ValidateClassification` | method | [line 146](../../engine/internal/analysis/dataset.go#L146) |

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
| `buildDocumentTasks` | function | [line 83](../../engine/internal/analysis/hierarchy.go#L83) |

### internal/analysis/inference.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `PromptVersion` | const | [line 14](../../engine/internal/analysis/inference.go#L14) |
| `generate` | function | [line 18](../../engine/internal/analysis/inference.go#L18) |
| `classificationTask` | function | [line 40](../../engine/internal/analysis/inference.go#L40) |

### internal/analysis/mapreduce.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `mapReducePlan` | function | [line 13](../../engine/internal/analysis/mapreduce.go#L13) |

### internal/analysis/planning.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `ChunkingVersion` | const | [line 12](../../engine/internal/analysis/planning.go#L12) |
| `WorkflowConfig` | type | [line 16](../../engine/internal/analysis/planning.go#L16) |
| `DefaultWorkflowConfig` | function | [line 29](../../engine/internal/analysis/planning.go#L29) |
| `WorkflowConfig.Validate` | method | [line 34](../../engine/internal/analysis/planning.go#L34) |
| `TextRange` | type | [line 76](../../engine/internal/analysis/planning.go#L76) |
| `Chunk` | type | [line 82](../../engine/internal/analysis/planning.go#L82) |
| `ClassificationSource` | type | [line 90](../../engine/internal/analysis/planning.go#L90) |
| `DocumentPlan` | type | [line 99](../../engine/internal/analysis/planning.go#L99) |
| `planDocument` | function | [line 108](../../engine/internal/analysis/planning.go#L108) |
| `classificationSource` | function | [line 139](../../engine/internal/analysis/planning.go#L139) |
| `sourceWindow` | function | [line 163](../../engine/internal/analysis/planning.go#L163) |

### internal/analysis/priority.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `CostProfile` | type | [line 13](../../engine/internal/analysis/priority.go#L13) |
| `LoadCostProfile` | function | [line 22](../../engine/internal/analysis/priority.go#L22) |
| `CostProfile.Validate` | method | [line 43](../../engine/internal/analysis/priority.go#L43) |
| `priorityForecast` | function | [line 52](../../engine/internal/analysis/priority.go#L52) |

### internal/analysis/report.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `tableText` | function | [line 12](../../engine/internal/analysis/report.go#L12) |
| `renderReport` | function | [line 23](../../engine/internal/analysis/report.go#L23) |
| `writePairs` | function | [line 53](../../engine/internal/analysis/report.go#L53) |

### internal/analysis/run.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Generator` | type | [line 16](../../engine/internal/analysis/run.go#L16) |
| `Summary` | type | [line 21](../../engine/internal/analysis/run.go#L21) |
| `TopicTerms` | type | [line 27](../../engine/internal/analysis/run.go#L27) |
| `LexicalReport` | type | [line 33](../../engine/internal/analysis/run.go#L33) |
| `TaskOutput` | type | [line 43](../../engine/internal/analysis/run.go#L43) |
| `InferenceSettings` | type | [line 59](../../engine/internal/analysis/run.go#L59) |
| `Result` | type | [line 69](../../engine/internal/analysis/run.go#L69) |
| `task` | type | [line 85](../../engine/internal/analysis/run.go#L85) |
| `inputs` | type | [line 86](../../engine/internal/analysis/run.go#L86) |
| `Run` | function | [line 89](../../engine/internal/analysis/run.go#L89) |
| `RunWithConfig` | function | [line 94](../../engine/internal/analysis/run.go#L94) |
| `RunConfigured` | function | [line 101](../../engine/internal/analysis/run.go#L101) |
| `buildInitialTasks` | function | [line 176](../../engine/internal/analysis/run.go#L176) |

### internal/analysis/save.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Save` | function | [line 15](../../engine/internal/analysis/save.go#L15) |
| `completeResult` | function | [line 29](../../engine/internal/analysis/save.go#L29) |
| `SaveTo` | function | [line 38](../../engine/internal/analysis/save.go#L38) |
| `writeArtifact` | function | [line 55](../../engine/internal/analysis/save.go#L55) |

### internal/analysis/topic.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `buildTopicTasks` | function | [line 13](../../engine/internal/analysis/topic.go#L13) |
| `groupDocuments` | function | [line 90](../../engine/internal/analysis/topic.go#L90) |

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
| `stopWords` | var | [line 52](../../engine/internal/lexical/features.go#L52) |
| `Prepare` | function | [line 64](../../engine/internal/lexical/features.go#L64) |
| `Statistics` | function | [line 97](../../engine/internal/lexical/features.go#L97) |
| `BuildVector` | function | [line 112](../../engine/internal/lexical/features.go#L112) |
| `Cosine` | function | [line 142](../../engine/internal/lexical/features.go#L142) |
| `ImportantTerms` | function | [line 167](../../engine/internal/lexical/features.go#L167) |

### internal/lexical/pairs.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Config` | type | [line 12](../../engine/internal/lexical/pairs.go#L12) |
| `DefaultConfig` | function | [line 21](../../engine/internal/lexical/pairs.go#L21) |
| `Config.Validate` | method | [line 26](../../engine/internal/lexical/pairs.go#L26) |
| `Pair` | type | [line 37](../../engine/internal/lexical/pairs.go#L37) |
| `PairScore` | type | [line 43](../../engine/internal/lexical/pairs.go#L43) |
| `PairBatch` | type | [line 50](../../engine/internal/lexical/pairs.go#L50) |
| `PairBatches` | function | [line 59](../../engine/internal/lexical/pairs.go#L59) |
| `rankPairs` | function | [line 78](../../engine/internal/lexical/pairs.go#L78) |
| `Compare` | function | [line 93](../../engine/internal/lexical/pairs.go#L93) |
| `Merge` | function | [line 129](../../engine/internal/lexical/pairs.go#L129) |

### internal/metrics/recorder.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `contextKey` | type | [line 14](../../engine/internal/metrics/recorder.go#L14) |
| `taskKey` | type | [line 15](../../engine/internal/metrics/recorder.go#L15) |
| `Task` | type | [line 19](../../engine/internal/metrics/recorder.go#L19) |
| `BackendUsage` | type | [line 42](../../engine/internal/metrics/recorder.go#L42) |
| `Request` | type | [line 54](../../engine/internal/metrics/recorder.go#L54) |
| `Aggregate` | type | [line 71](../../engine/internal/metrics/recorder.go#L71) |
| `Snapshot` | type | [line 79](../../engine/internal/metrics/recorder.go#L79) |
| `Recorder` | type | [line 108](../../engine/internal/metrics/recorder.go#L108) |
| `New` | function | [line 131](../../engine/internal/metrics/recorder.go#L131) |
| `WithRecorder` | function | [line 139](../../engine/internal/metrics/recorder.go#L139) |
| `FromContext` | function | [line 145](../../engine/internal/metrics/recorder.go#L145) |
| `Recorder.Begin` | method | [line 151](../../engine/internal/metrics/recorder.go#L151) |
| `Recorder.Configure` | method | [line 166](../../engine/internal/metrics/recorder.go#L166) |
| `Recorder.offset` | method | [line 179](../../engine/internal/metrics/recorder.go#L179) |
| `number` | function | [line 180](../../engine/internal/metrics/recorder.go#L180) |
| `Recorder.Register` | method | [line 183](../../engine/internal/metrics/recorder.go#L183) |
| `StartTask` | function | [line 195](../../engine/internal/metrics/recorder.go#L195) |
| `Recorder.Ready` | method | [line 209](../../engine/internal/metrics/recorder.go#L209) |
| `Recorder.Capacity` | method | [line 225](../../engine/internal/metrics/recorder.go#L225) |
| `Recorder.Dispatch` | method | [line 251](../../engine/internal/metrics/recorder.go#L251) |
| `StartWorkerTask` | function | [line 263](../../engine/internal/metrics/recorder.go#L263) |
| `RunFinished` | function | [line 277](../../engine/internal/metrics/recorder.go#L277) |
| `TaskFinished` | function | [line 296](../../engine/internal/metrics/recorder.go#L296) |
| `Recorder.Finish` | method | [line 321](../../engine/internal/metrics/recorder.go#L321) |
| `RequestObservation` | type | [line 358](../../engine/internal/metrics/recorder.go#L358) |
| `BeginRequest` | function | [line 366](../../engine/internal/metrics/recorder.go#L366) |
| `RequestObservation.Attempt` | method | [line 382](../../engine/internal/metrics/recorder.go#L382) |
| `RequestObservation.Response` | method | [line 394](../../engine/internal/metrics/recorder.go#L394) |
| `RequestObservation.Usage` | method | [line 397](../../engine/internal/metrics/recorder.go#L397) |
| `RequestObservation.End` | method | [line 400](../../engine/internal/metrics/recorder.go#L400) |
| `Recorder.Snapshot` | method | [line 424](../../engine/internal/metrics/recorder.go#L424) |
| `RankUpdate` | type | [line 552](../../engine/internal/metrics/recorder.go#L552) |
| `copyRanks` | function | [line 558](../../engine/internal/metrics/recorder.go#L558) |
| `Recorder.Priorities` | method | [line 565](../../engine/internal/metrics/recorder.go#L565) |
| `ScopeEvent` | type | [line 575](../../engine/internal/metrics/recorder.go#L575) |
| `RegionEvent` | type | [line 586](../../engine/internal/metrics/recorder.go#L586) |
| `StageEvent` | type | [line 590](../../engine/internal/metrics/recorder.go#L590) |
| `ShuffleGroup` | type | [line 598](../../engine/internal/metrics/recorder.go#L598) |
| `ShuffleEvent` | type | [line 605](../../engine/internal/metrics/recorder.go#L605) |
| `Recorder.Placement` | method | [line 614](../../engine/internal/metrics/recorder.go#L614) |
| `Recorder.RegionStart` | method | [line 627](../../engine/internal/metrics/recorder.go#L627) |
| `Recorder.RegionEnd` | method | [line 637](../../engine/internal/metrics/recorder.go#L637) |
| `Recorder.Joined` | method | [line 663](../../engine/internal/metrics/recorder.go#L663) |
| `copyPointer` | function | [line 672](../../engine/internal/metrics/recorder.go#L672) |
| `copyUsage` | function | [line 680](../../engine/internal/metrics/recorder.go#L680) |
| `Recorder.MapKey` | method | [line 692](../../engine/internal/metrics/recorder.go#L692) |
| `Recorder.TaskStage` | method | [line 705](../../engine/internal/metrics/recorder.go#L705) |
| `Recorder.StageStart` | method | [line 717](../../engine/internal/metrics/recorder.go#L717) |
| `Recorder.StageEnd` | method | [line 727](../../engine/internal/metrics/recorder.go#L727) |
| `Recorder.Shuffled` | method | [line 753](../../engine/internal/metrics/recorder.go#L753) |

### internal/ollama/client.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `TemplateReserve` | const | [line 22](../../engine/internal/ollama/client.go#L22) |
| `systemPrompt` | const | [line 24](../../engine/internal/ollama/client.go#L24) |
| `SystemPromptSHA256` | function | [line 27](../../engine/internal/ollama/client.go#L27) |
| `Client` | type | [line 31](../../engine/internal/ollama/client.go#L31) |
| `New` | function | [line 41](../../engine/internal/ollama/client.go#L41) |
| `Client.Generate` | method | [line 59](../../engine/internal/ollama/client.go#L59) |

### internal/ollama/metadata.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Metadata` | type | [line 15](../../engine/internal/ollama/metadata.go#L15) |
| `modelMetadata` | type | [line 31](../../engine/internal/ollama/metadata.go#L31) |
| `canonicalTag` | function | [line 42](../../engine/internal/ollama/metadata.go#L42) |
| `Client.Metadata` | method | [line 52](../../engine/internal/ollama/metadata.go#L52) |

### internal/runrecord/metadata.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `InputFile` | type | [line 20](../../engine/internal/runrecord/metadata.go#L20) |
| `Inputs` | type | [line 31](../../engine/internal/runrecord/metadata.go#L31) |
| `hash` | function | [line 44](../../engine/internal/runrecord/metadata.go#L44) |
| `hashJSON` | function | [line 45](../../engine/internal/runrecord/metadata.go#L45) |
| `Fingerprint` | function | [line 49](../../engine/internal/runrecord/metadata.go#L49) |
| `Software` | type | [line 99](../../engine/internal/runrecord/metadata.go#L99) |
| `Environment` | type | [line 110](../../engine/internal/runrecord/metadata.go#L110) |
| `LocalMetadata` | function | [line 123](../../engine/internal/runrecord/metadata.go#L123) |

### internal/runrecord/record.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Config` | type | [line 23](../../engine/internal/runrecord/record.go#L23) |
| `FixedConfig` | type | [line 41](../../engine/internal/runrecord/record.go#L41) |
| `Resolve` | function | [line 65](../../engine/internal/runrecord/record.go#L65) |
| `Identity` | type | [line 115](../../engine/internal/runrecord/record.go#L115) |
| `Outcome` | type | [line 126](../../engine/internal/runrecord/record.go#L126) |
| `Artifacts` | type | [line 134](../../engine/internal/runrecord/record.go#L134) |
| `Measurements` | type | [line 140](../../engine/internal/runrecord/record.go#L140) |
| `Manifest` | type | [line 151](../../engine/internal/runrecord/record.go#L151) |
| `Writer` | type | [line 166](../../engine/internal/runrecord/record.go#L166) |
| `Create` | function | [line 174](../../engine/internal/runrecord/record.go#L174) |
| `Writer.Finalize` | method | [line 202](../../engine/internal/runrecord/record.go#L202) |
| `Writer.write` | method | [line 264](../../engine/internal/runrecord/record.go#L264) |

### internal/workflow/forkjoin.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Placement` | type | [line 12](../../engine/internal/workflow/forkjoin.go#L12) |
| `ForkPlan` | type | [line 19](../../engine/internal/workflow/forkjoin.go#L19) |
| `assignPartitions` | function | [line 26](../../engine/internal/workflow/forkjoin.go#L26) |
| `ExecuteForkJoin` | function | [line 62](../../engine/internal/workflow/forkjoin.go#L62) |
| `ExecuteForkJoinWithPolicy` | function | [line 69](../../engine/internal/workflow/forkjoin.go#L69) |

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
| `ExecutePool` | function | [line 13](../../engine/internal/workflow/pool.go#L13) |
| `ExecutePoolWithPolicy` | function | [line 19](../../engine/internal/workflow/pool.go#L19) |
| `executeConcurrent` | function | [line 26](../../engine/internal/workflow/pool.go#L26) |
| `expandTasks` | function | [line 224](../../engine/internal/workflow/pool.go#L224) |

### internal/workflow/priority.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Costs` | type | [line 13](../../engine/internal/workflow/priority.go#L13) |
| `Costs.Families` | method | [line 31](../../engine/internal/workflow/priority.go#L31) |
| `Costs.Validate` | method | [line 37](../../engine/internal/workflow/priority.go#L37) |
| `ReadyPolicy` | type | [line 49](../../engine/internal/workflow/priority.go#L49) |
| `PoolPolicy` | type | [line 57](../../engine/internal/workflow/priority.go#L57) |
| `readyPolicy` | type | [line 61](../../engine/internal/workflow/priority.go#L61) |
| `newReadyPolicy` | function | [line 67](../../engine/internal/workflow/priority.go#L67) |
| `readyPolicy.update` | method | [line 81](../../engine/internal/workflow/priority.go#L81) |
| `readyPolicy.choose` | method | [line 99](../../engine/internal/workflow/priority.go#L99) |
| `UpwardRanks` | function | [line 106](../../engine/internal/workflow/priority.go#L106) |

### internal/workflow/sequential.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `Resource` | type | [line 15](../../engine/internal/workflow/sequential.go#L15) |
| `CPU` | const | [line 19](../../engine/internal/workflow/sequential.go#L19) |
| `Inference` | const | [line 21](../../engine/internal/workflow/sequential.go#L21) |
| `Coordination` | const | [line 23](../../engine/internal/workflow/sequential.go#L23) |
| `Results` | type | [line 28](../../engine/internal/workflow/sequential.go#L28) |
| `Task` | type | [line 33](../../engine/internal/workflow/sequential.go#L33) |
| `Descriptor` | type | [line 42](../../engine/internal/workflow/sequential.go#L42) |
| `Describe` | function | [line 49](../../engine/internal/workflow/sequential.go#L49) |
| `Order` | function | [line 60](../../engine/internal/workflow/sequential.go#L60) |
| `Execute` | function | [line 126](../../engine/internal/workflow/sequential.go#L126) |

### internal/workflow/worker.go

| Declaration | Kind | Source |
| --- | --- | --- |
| `workerJob` | type | [line 11](../../engine/internal/workflow/worker.go#L11) |
| `workerCompletion` | type | [line 15](../../engine/internal/workflow/worker.go#L15) |
| `workerRegion` | type | [line 25](../../engine/internal/workflow/worker.go#L25) |
| `startWorkers` | function | [line 31](../../engine/internal/workflow/worker.go#L31) |
| `workerRegion.close` | method | [line 53](../../engine/internal/workflow/worker.go#L53) |
| `workerRegion.wait` | method | [line 58](../../engine/internal/workflow/worker.go#L58) |
| `selectReady` | function | [line 63](../../engine/internal/workflow/worker.go#L63) |
| `dependencyInputs` | function | [line 81](../../engine/internal/workflow/worker.go#L81) |

## Appendix C: complete test entry-point index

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
| `TestPoolFailureJoinsWorkers` | [line 141](../../engine/tests/internal/workflow/pool_test.go#L141) |
| `TestPoolCancellationAndExpansion` | [line 182](../../engine/tests/internal/workflow/pool_test.go#L182) |
| `TestPoolActiveCancellation` | [line 207](../../engine/tests/internal/workflow/pool_test.go#L207) |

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

## Persistent pool integration update

The [pool chapter](persistent-pool.md) documents the complete second-executor flow. RunConfigured selects the executor after constructing the same graph. Both share expandTasks, Order, Describe, all Run closures and lexical/inference algorithms. Only the coordinator publishes results or expands graphs. Ready/Dispatch/Capacity/StartWorkerTask observations separate queue and worker events. runrecord.Resolve records the supplied workers/admission and FIFO policy. The existing example traces describe sequential execution; pool dispatch order depends on readiness and completion arrival. See the updated source and test indexes above for the new implementation.

## Critical-path integration update

The [critical-path guide](critical-path.md) documents the policy shared by the pool and fixed fork-join. analysis/priority.go loads strict frozen cost profiles and forecasts unregistered continuations from plans/classification outputs. workflow/priority.go computes reverse-topological upward ranks. ExecutePoolWithPolicy and ExecuteForkJoinWithPolicy share ReadyPolicy state for validation, forecasts, rank updates, audit and selection. The pool admits globally ready work; fork-join admits only the current region's tasks on idle fixed lanes. Both select highest logical rank and retain FIFO ties. metrics records owned rank_updates. Main accepts -policy and -cost-profile; runrecord preserves all estimates and source identity. Full graph ranks replace conservative tails after membership expansion. No live Run duration updates costs.

## Fixed fork-join integration update

The [fork-join chapter](fixed-fork-join.md) follows the third executor from CLI
selection through frozen domain placement, generic execution, observations and
persistence. `analysis/forkjoin.go` maps sorted document IDs and configured topic
indices to lanes; `workflow/forkjoin.go` validates complete placement tables and
runs four explicitly joined regions. It reuses `Order`, `expandTasks`, `Describe`,
the original task bodies and the shared `worker.go` runner/ready-policy selector.
The persistent pool still has one worker lifetime and global load balancing.

Region forks/joins are extra scheduling barriers, recorded separately from DAG
edges. All T2 groups retain document/topic lane affinity; no recursive subgroup
forks are implemented. Policy selection considers dependency-ready tasks on idle
assigned lanes with available inference capacity. FIFO selects the earliest;
criticalPath selects greatest logical rank with FIFO ties. Upward ranks omit
extra executor barriers and lane/resource contention. The chapter explains why this
can idle workers and reduce overlap compared with the pool.

`metrics.Placement`, `RegionStart` and `RegionEnd` capture one-based ownership and
region lifetimes. `Joined` records successful concurrent shutdown, excluding later
domain result collection. `Finish` uses it for makespan; sequential retains report
publication. `runrecord.Resolve` records `workflow-joined-v2` and the frozen
partition/policy identities. This additive record change distinguishes the
previous pool report-publication boundary. Source/test indexes include the new
executor, reusable worker infrastructure, parity and lifecycle checks.

## Shared policy integration for fixed fork-join

[ReadyPolicy](../../engine/internal/workflow/priority.go) now names the generic
policy configuration; `PoolPolicy` remains an alias so existing callers compile.
Its private `readyPolicy` state holds the frozen configuration, recorder and
current ranks. `newReadyPolicy` validates names and required costs. The `update`
method invokes the unchanged domain forecast, runs `UpwardRanks` and records
owned maps. The `choose` method calls the shared `selectReady` with the executor's
admissibility predicate. FIFO skips all rank/forecast computation.

[RunConfigured](../../engine/internal/analysis/run.go) builds one identical policy
configuration before selecting the concurrent executor. No prompts, lexical
methods, T2 chunking/groups or routing callbacks change. Generic executors need
no document or model knowledge. [ExecuteForkJoinWithPolicy](../../engine/internal/workflow/forkjoin.go)
wraps the same region traversal as FIFO; the original `ExecuteForkJoin` remains
its FIFO convenience wrapper.

Fork-join initializes ranks after registration and before the first fork, then
updates after each successful nonterminal publication, including expansion.
Each next dispatch uses the updated state. No extra update is added solely for
crossing a region boundary. A rank/forecast error follows the same cancellation,
drain and join cleanup path; previously published values remain available.

Ranks cover the logical graph and forecasts, including future-region nodes, but
only current-region tasks on idle assigned lanes with inference capacity can
compete. Later regions cannot open early and tasks cannot migrate. The policy
therefore prioritizes logical criticality under structural constraints rather
than predicting the exact critical path of the final resource-limited schedule.

`runrecord.Resolve` saves
`critical-path-static-regions-conservative-tails-v1` for this variant, together
with the original frozen partition rule, joined timing boundary and profile
values/path/hash. The same `metrics.rank_updates` audit shape is reused. See the
[policy guide](critical-path.md) and [fork-join chapter](fixed-fork-join.md) for
commands, validation, limitations and test references.


## MapReduce integration: normal flow and package boundaries

The [MapReduce chapter](map-reduce.md) is the complete fourth-executor walkthrough,
including commands, task-family stage mapping, extra barriers, keyed input
routing, cancellation and schema fields. Read shared main/preflight and domain
sections above first: source normalization, inference prompts, lexical formulas,
T2 groups, membership validation and result persistence remain shared.

### Domain plan and shared grouping

[RunConfigured](../../engine/internal/analysis/run.go) selects
`ExecuteMapReduceWithPolicy` with the same initial graph and `ReadyPolicy`.
[mapReducePlan](../../engine/internal/analysis/mapreduce.go) assigns descriptors
to ordered phases/rounds and keys. Document maps include classification and their
own direct/chunk summaries, preserving the existing pipeline. T2 document and
topic intermediates retain their existing level/group IDs and child order.

[groupDocuments](../../engine/internal/analysis/topic.go) now factors canonical
membership grouping used both by topic-task construction and shuffle planning.
The plan's membership callback validates the assignment set and returns one
topic key with ordered document-summary references, including empty topics.
It does not perform inference, eagerly chunk sources or change typed task outputs.

### Generic stage/shuffle controller and worker coordinator

[MapReducePlan](../../engine/internal/workflow/mapreduce.go) describes placement
and the named shuffle callback without document-specific types. The controller
`mapReduceState` owns positions, current/last stage, observed ordinal and accepted
per-key immutable value subsets. `validate` checks complete candidate placements
and forward stage edges. `accept` validates expansion and shuffle before state
publication; duplicate keys/values, unpublished references and out-of-key reducer
reads fail atomically. `advance` opens the smallest unfinished coordinate only
after all current-stage work is published. Empty stages are skipped.

The pool's [ExecutePoolWithPolicy](../../engine/internal/workflow/pool.go) and
MapReduce now delegate persistent-worker mechanics to `executeConcurrent`. A nil
stage controller gives the unchanged global-ready pool. A nonnil controller
restricts enqueuing, observes key/stage activation, validates candidate expansion
and supplies routed dependency snapshots. No second copy of idle-worker tracking,
inference admission, publication, policy state or joined cleanup is introduced.

At dispatch, `mapReduceState.inputs` obtains topic summary leaves through the
accepted key index. Only membership gates and same-key intermediate reductions
use ordinary published predecessor values. Unrouted CPU/coordination tasks use
the shared `dependencyInputs` helper, also reused by fork-join. A worker receives
only a new declared-input map. It cannot inspect the global result/shuffle index.

The worker set persists across all stages. Bulk barriers wait for successful
publications rather than shutting down/forking workers at each transition.
Keys are logical routing groups, not worker ownership: same-key independent T2
groups can occupy several workers. Critical-path selection uses logical DAG ranks
only among currently eligible active-stage tasks, retaining FIFO ties.

### Observations, shutdown and persistence

`metrics.ScopeEvent` supplies the common span fields. `RegionEvent` is a
compatibility alias for fork regions; `StageEvent` adds phase/round/kind. MapReduce
uses `MapKey` / `TaskStage` and `StageStart` / `StageEnd`; workers remain alive
between successful stage spans. `Shuffled` records successful publication offset,
producer/stage, canonical key/reference lists and exact input count. Snapshots
deep-copy task pointers, stage terminal metadata and nested shuffle input slices.

The shared deferred shutdown cancels/closes/drains/joins workers before ending a
failed/canceled current stage. Prior published outputs survive; invalid producers
or in-flight shutdown values do not become successful results. `Joined` still
marks successful executor shutdown before domain result collection. Existing
writer/finalization APIs and result schemas remain unchanged.

`runrecord.Resolve` records `keyed-bulk-stages-v1`, the keyed no-worker-affinity
rule and stage-scoped FIFO/critical-path identities. Generic task/request counters
are unchanged; no shuffle pseudo-task inflates logical work. See the updated
production declaration/test indexes and [run-record specification](../run-records.md).
