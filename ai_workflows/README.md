# AI Workflows

Mixed **T1 and T2 sequential** references for the PPC scheduling project. It classifies
and summarizes each document through local Ollama, analyzes the original sources
on the CPU, combines summaries by topic, and assembles one complete report.
T1 is the default direct-aggregation workload. T2 adds explicit chunks and bounded
hierarchical aggregation. Persistent worker pool, fixed fork-join and MapReduce support both topologies with FIFO and criticalPath.

## Install and run

Use the [setup guide](docs/setup.md) for Windows, Debian, Arch Linux, or macOS.
Requirements are Go 1.27.2 or newer and a running Ollama server with the model.
Only the Go standard library is used; no Python, Node.js, or external Go modules
are required by the application.

From the repository root:

```sh
ollama pull qwen3:4b-instruct
cd ai_workflows/engine
go run ./cmd/ai-workflows -executor sequential -topology T1
go run ./cmd/ai-workflows -executor sequential -topology T2
```

If already in `ai_workflows/engine`, run only `go run ./cmd/ai-workflows`. Use
`go run ./cmd/ai-workflows -help` for all options. The executable entry point is
`cmd/ai-workflows`, so `go run .` is not supported.

Executor and topology are independent choices. `sequential` and `T1` are the
defaults, so existing commands still work. `masterWorker` runs the persistent pool on both topologies. `forkJoin` runs fixed partitions with explicit region joins. `mapReducer` uses explicit bulk stages and a keyed summary shuffle. Unsupported executors never fall back to sequential execution. `workflow_config.executor` records the selected executor
in successful artifacts. Executor names use the exact spelling shown above.

## Persistent worker pool

From the engine directory:

```sh
go run ./cmd/ai-workflows -executor masterWorker -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor masterWorker -topology T2 -workers 4 -inference-limit 2
```

See the [pool guide](docs/engine/persistent-pool.md) for FIFO readiness, coordinator
ownership, admission, shutdown, and observations. All executors reuse the same
builders, lexical algorithms, and inference methods.

## Fixed fork-join

From the engine directory:

```sh
go run ./cmd/ai-workflows -executor forkJoin -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor forkJoin -topology T2 -workers 4 -inference-limit 2
```

FIFO and criticalPath are supported; criticalPath requires an explicit frozen cost profile. The [fork-join guide](docs/engine/fixed-fork-join.md)
explains fixed branch ownership, four structural regions, additional barriers,
and the T2 topic-affinity limitation. Workers do not migrate work between lanes.

## MapReduce

From the engine directory:

```sh
go run ./cmd/ai-workflows -executor mapReducer -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor mapReducer -topology T2 -workers 4 -inference-limit 2
```

Both FIFO and criticalPath are supported. Add `-policy criticalPath` and
`-cost-profile ../data/costs/development.json` to use the shared rank policy with
illustrative/unmeasured costs. The [MapReduce guide](docs/engine/map-reduce.md)
documents stage barriers, keyed reducer input routing, dynamic T2 rounds and
recorded stage/shuffle observations. One worker set persists across all stages.

## What runs

In T1, each document has `prepare:<id>` (CPU), `classify:<id>` (inference), and
`summarize:<id>` (inference) tasks. A document summary requires only its own
classification, not every document's classification. The current stable sequential
order processes these three tasks for each document in sorted ID order.

T2 uses the same CPU/report components. Preparation registers UTF-8-safe chunk
summaries and document reduction trees; membership registers bounded topic trees.
Singleton joins pass through in Go. A bounded, provenance-recorded classification
representation is used for long documents, while chunk summarization covers the
complete source. See the [T2 guide](docs/engine/topology-t2.md).

The CPU side graph computes corpus document frequencies, normalized TF-IDF
vectors, deterministic batches of pairwise comparisons, and overlap findings.
The `membership` task joins all valid classifications, then registers each topic's
combination and term-ranking tasks. The final report joins AI topic summaries and
all CPU report fields. Pool, fork-join and MapReduce tasks can run concurrently; sequential runs one task at a time.
CPU/inference/coordination labels describe requirements, not hardware utilization.

For the supplied six-document, three-topic dataset, **T1** defaults yield:

- 36 tasks, including one comparison batch covering all 15 unique document pairs.
- 15 model calls when all topics are populated: six classifications, six document
  summaries, and three topic combinations.
- A report containing topic summaries, important terms per topic, lexical overlap,
  and potential duplicate candidates for human inspection.

For `D` documents, `T` topics, `B` comparison batches, and `U` populated topics,
T1 has `4D + B + 2T + 5` tasks and `2D + U` model calls. Empty topics produce
a fixed explanation without a model call. With one document, `B=0`.

T2 defaults give two chunks per supplied document: 48 tasks, 27 model calls, and
the same 15 CPU comparisons. Actual T2 totals depend on chunk counts, tree levels,
singletons, and empty inputs. All plans and resolved dependencies are saved.

## Outputs

Add `-metrics` to collect timings and traces with live task output disabled.
See the [run-record specification](docs/run-records.md) for the schema and the
[measurement strategy](docs/measurement-strategy.md) for comparing executors.
The [benchmark runbook](docs/benchmark-runbook.md) gives the full step-by-step
procedure for the measured campaign: machine preparation, pilots, cost-profile
calibration, the campaign itself, and analysis. Results are in
[pilot findings](docs/pilot-findings.md) and [campaign results](docs/campaign-results.md). Related papers are in [references](docs/references.md).

Every successful run creates a new `../output/runs/run-*/` directory:

- `run.json`: **schema version 1**, all resolved settings/defaults, input hashes,
  software/environment/backend observations, optional timings and usage counters,
  and independent workflow/persistence outcomes.
- `report.md`: AI topic summaries plus CPU lexical findings.
- `results.json`: **schema version 2**, typed task outputs, classification,
  summaries, sparse vectors, bounded pair findings, lexical/inference settings,
  resolved dependency/resource descriptors, execution order, and the report.
  `workflow_config` records topology/group/byte settings; T2 preparation outputs
  preserve chunk ranges and classification representation provenance.

The v2 artifact replaces the original string-valued task map and is not compatible
with parsers expecting the earlier format. Existing output folders are preserved.
The execution order is a sequence, not a timed trace. Pair counts cover all pairs,
while saved scores are bounded by the report limit; no dense matrix is saved.

Failed/canceled workflows retain `run.json` with available observations and errors;
complete domain results/reports are saved only on success. Invalid input/configuration
preflight does not allocate a run. A filesystem error can leave partial artifacts
or the initial running record; persistence errors are surfaced. There is no
checkpoint/resume mechanism. Legacy output folders without manifests are preserved.

Timing includes scheduled CPU work, classification, dynamic graph construction,
summarization, joins, and final report publication. Concurrent makespan also includes worker shutdown/joins. Setup/metadata and persistence
are separate. Runs are labelled development with uncontrolled model residency;
no automatic warm-up or benchmark speedup claim is introduced. Console output
prints configuration and a compact elapsed/task/request summary.

## Configuration

| Flag | Default | Meaning |
| --- | --- | --- |
| `-executor` | `sequential` | `sequential`, `masterWorker`, `forkJoin`, or `mapReducer`; all four executors are implemented |
| `-policy` | `fifo` | fifo by default; criticalPath supports all concurrent executors with frozen costs |
| `-cost-profile` | empty | Frozen cost JSON, required only for criticalPath |
| `-workers` | `1` | Worker goroutines; sequential requires 1 |
| `-inference-limit` | `1` | Concurrent admitted inference tasks, independent of server q |
| `-topology` | `T1` | Workload: `T1` or `T2`, independent of executor |
| `-chunk-bytes` | `1800` | T2 maximum source bytes per UTF-8-safe chunk |
| `-classification-bytes` | `2400` | T2 maximum full/sampled classification representation bytes |
| `-group-size` | `2` | T2 maximum input summaries per reduction |
| `-dataset` | `../data/examples/document-analysis` | Directory containing `topics.json` and `documents/*.txt` |
| `-output` | `../output/runs` | Parent for fresh run directories |
| `-ollama-url` | `http://localhost:11434` | Local inference API base URL |
| `-model` | `qwen3:4b-instruct` | Downloaded model tag |
| `-context` | `8192` | Requested context window |
| `-max-tokens` | `1024` | Output cap per model call |
| `-think` | unset | Reasoning mode sent to Ollama, `true` or `false`; unset omits the field and the model default applies |
| `-timeout` | `5m` | Timeout per HTTP request |
| `-top-terms` | `10` | Maximum important terms per topic |
| `-overlap-threshold` | `0.3` | Minimum cosine score for an overlap finding |
| `-duplicate-threshold` | `0.9` | Minimum cosine score for a duplicate candidate |
| `-pair-batch-size` | `64` | Comparisons per scheduled CPU batch |
| `-max-pairs` | `20` | Highest-scoring pairs retained in report/artifacts |

```sh
go run ./cmd/ai-workflows -top-terms 12 -overlap-threshold 0.2 -duplicate-threshold 0.9 -pair-batch-size 32 -max-pairs 20
```

Thresholds must satisfy `0 <= overlap <= duplicate <= 1`; counts/caps must be
positive. They are development defaults, not calibrated claims about duplicates.
Lexical analysis reports candidates and does not remove or reassign documents.
T2 limits must be valid even when T1 is selected; they do not alter T1 work.
Worker and application inference limits are configurable for masterWorker, forkJoin and mapReducer. Policy is selected with -policy fifo or -policy criticalPath; no server-parallelism or benchmark campaign flag exists.

Relative paths use the process working directory. Source text remains case- and
punctuation-preserving for the model; lexical filtering is separate. Generation
uses temperature zero and requests 80-120 words per document and 150-200 per topic.
Requested word counts are not enforced or guaranteed by the token cap.

## Input limits and failure behavior

T1 deliberately does not chunk, truncate, or drop source material. T2 uses explicit
source chunks, bounded classification excerpts, and deterministic reduction groups;
it never silently changes those groups when outputs are longer than expected. The client
rejects prompts exceeding its conservative byte allowance:

```text
UTF-8 bytes(system prompt + task prompt) <= context - max_tokens - 512
```

The 512 allowance reserves template headroom. This is a conservative proxy, not
a model-specific tokenizer or a guarantee for every backend template. Reduce
source size or increase a supported `-context` if a request is rejected. Direct
T1 topic combination must also fit all assigned summaries; T2 handles larger
aggregation through explicit tasks. Its chunk/group/input caps still need to fit
actual prompt overhead; reduce them explicitly or increase supported context.

HTTP, invalid classification, empty/incomplete output, and output-limit errors
stop the run. Ctrl+C propagates through CPU tasks and in-flight HTTP requests.
No automatic retries, warm-ups, performance claims, or Ollama environment changes
are introduced. Timings are recorded; model loading may happen naturally on the
first call and is not subtracted. Read-only metadata probes run before timing.

## Organization and documentation

The [engine directory](engine/README.md) is the Go module root; run Go commands
there. [Input data](data/README.md), documentation, and generated output are siblings
of the module. Default paths below assume `ai_workflows/engine/` as the working
directory. Existing local run folders have moved under `output/runs/`.

```text
docs/                    Architecture, setup, and strategy guides
engine/
  go.mod                 Go module definition
  cmd/ai-workflows/       CLI configuration and cancellation
  internal/              Workflow, analysis, lexical, Ollama, metrics, run records
  tests/internal/        Test suites mirroring production packages
data/examples/           Synthetic inputs and separate classification key
output/
  bin/                   Generated executables (ignored)
  runs/                  Generated run artifacts (ignored)
```

- [Engine overview](docs/engine.md): shared architecture, contracts, and guide index.
- [Complete code walkthrough](docs/engine/code-walkthrough.md): detailed shared main,
  package internals, sequential T1/T2 execution, metrics, persistence, and source indexes.
- [T1 topology guide](docs/engine/topology-t1.md): current task flow,
  configuration, source references, and limitations.
- [T2 topology guide](docs/engine/topology-t2.md): source coverage,
  classification representation, bounded reductions, and singleton behavior.
- [Fixed fork-join](docs/engine/fixed-fork-join.md): fixed ownership, FIFO/criticalPath, regions, joins,
  resource admission, source references, and comparison limits.
- [MapReduce](docs/engine/map-reduce.md): stages, keys, shuffle, policy scope,
  shared implementation and source references.
- [Internal packages](engine/internal/README.md): ownership and execution boundaries.
- [Run records](docs/run-records.md): schema, timing boundaries, and comparison limits.
- [Performance review](docs/metrics/README.md): live Ollama pilots, cache audits, and recorder overhead.
- [Testing guide](engine/tests/README.md): mirrored suites, fixtures, and coverage commands.
- [Lexical algorithm](engine/internal/lexical/README.md): exact v1 rules and limitations.
- [Mixed-workload contract](docs/mixed-workload.md): CPU/inference dependencies.
- [Topology diagrams](docs/topologies.md): T1 and T2 with the common CPU branch.
- [Experimental strategy](docs/strategy.md): three parallel executors plus sequential, 48-configuration core,
  three evaluation tracks, and model pilots; no experiments are implemented yet.
- [Dataset](data/examples/document-analysis/README.md): source provenance and answer key.
- [Larger dataset](data/examples/document-analysis-large/README.md): 20 documents across five topics for workload comparisons.
- [Stress dataset](data/examples/document-analysis-stress/README.md): the same 20 documents plus a 100 KB report for T2 chunking.

## Checks

From `ai_workflows/engine/`:

```sh
go test ./...
go vet ./...
go build -o ../output/bin/ai-workflows ./cmd/ai-workflows
```

Tests live under `tests/internal/`, mirroring production packages. The
[testing guide](engine/tests/README.md) covers suite selection and cross-package coverage.
Tests use fake inference and local HTTP servers, not a GPU or downloaded model.
They cover graph expansion/validation, input isolation, cancellation, classification,
CPU formulas, pair coverage/top-K reductions, zero vectors, report joins, and saved
artifact round trips. Permit loopback networking for HTTP transport tests.

## Critical-path policy

```sh
go run ./cmd/ai-workflows -executor masterWorker -topology T2 -workers 4 -inference-limit 2 -policy criticalPath -cost-profile ../data/costs/development.json
```

Run from the engine directory; substitute T1 as needed. Use `-executor forkJoin`
for priority restricted to fixed lanes/current region, or `-executor mapReducer`
for priority restricted to the active map/reduce stage. The [policy guide](docs/engine/critical-path.md)
describes upward ranks, frozen costs, unresolved routing forecasts, and rank history.
The supplied profile is illustrative/unmeasured. Use frozen pilot estimates before
performance evaluation. FIFO remains default; missing estimates fail preflight.
