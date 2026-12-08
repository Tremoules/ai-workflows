# Engine reference

Reference for the AI Workflows engine: what each run does, its flags, its outputs, and its
limits. For an overview of the project and its documentation, see the
[repository README](../README.md). For install and run commands, including the benchmark
scripts, see [INSTRUCTIONS.md](../INSTRUCTIONS.md).

The engine classifies and summarises each document through a local Ollama model, analyses
the original sources on the CPU, combines summaries by topic, and assembles one report.
The [engine directory](engine/README.md) is the Go module root; run Go commands there. It
uses only the Go standard library.

```powershell
cd ai_workflows/engine
go run ./cmd/ai-workflows -help
```

The executable entry point is `cmd/ai-workflows`, so `go run .` is not supported.

## Executors and topologies

Executor (`-executor`) and topology (`-topology`) are independent choices. All four
executors support both topologies, and the three concurrent ones support both policies.
Unsupported values fail; there is no silent fallback to sequential execution.

| Executor | Behaviour | Guide |
| --- | --- | --- |
| `sequential` (default) | One task at a time; requires `-workers 1 -inference-limit 1` | [sequential](docs/engine/sequential.md) |
| `masterWorker` | Persistent pool: a coordinator hands any ready task to any free worker | [persistent pool](docs/engine/persistent-pool.md) |
| `forkJoin` | Fixed partitions: tasks belong to fixed lanes in four structural regions with explicit joins; workers never migrate work between lanes | [fixed fork–join](docs/engine/fixed-fork-join.md) |
| `mapReducer` | Explicit bulk stages with a keyed summary shuffle; one worker set persists across stages | [MapReduce](docs/engine/map-reduce.md) |

| Policy | Behaviour | Guide |
| --- | --- | --- |
| `fifo` (default) | Earliest admissible ready task | [FIFO](docs/engine/fifo.md) |
| `criticalPath` | HEFT-style upward rank from a frozen cost profile (`-cost-profile`); forecasts unresolved topic routing. Fork–join restricts priority to fixed lanes and the current region, MapReduce to the active stage | [critical path](docs/engine/critical-path.md) |

`-workers` caps the Go tasks running at once, CPU and inference alike. `-inference-limit`
caps model requests in flight; it is separate from the Ollama server's own slots
(`OLLAMA_NUM_PARALLEL`).

## What runs

In **T1** ([guide](docs/engine/topology-t1.md)), each document has `prepare:<id>` (CPU),
`classify:<id>` (inference) and `summarize:<id>` (inference) tasks. A document's summary
requires only its own classification. The `membership` task joins all valid
classifications and registers each topic's combination and term-ranking tasks.

**T2** ([guide](docs/engine/topology-t2.md)) uses the same CPU and report components.
Preparation registers UTF-8-safe chunk summaries and document reduction trees; membership
registers bounded topic trees. Singleton joins pass through in Go. Long documents use a
bounded, provenance-recorded classification excerpt, while chunk summarisation covers the
complete source.

The CPU side graph computes corpus document frequencies, normalised TF–IDF vectors,
deterministic batches of pairwise comparisons, and overlap findings. The final report
joins the AI topic summaries and all CPU report fields. Diagrams are in
[topologies.md](docs/topologies.md).

Task counts:

| Dataset | T1 | T2 |
| --- | --- | --- |
| `document-analysis` (6 documents, 3 topics; the default) | 36 tasks, 15 model calls | 48 tasks, 27 model calls |
| `document-analysis-large` (20 documents, 5 topics; the campaign) | 98 tasks, 45 model calls | 208 tasks, 135 model calls |

For `D` documents, `T` topics, `B` comparison batches and `U` populated topics, T1 has
`4D + B + 2T + 5` tasks and `2D + U` model calls. Empty topics produce a fixed explanation
without a model call. T2 totals depend on chunk counts, tree levels, singletons and empty
inputs; all plans and resolved dependencies are saved.

## Outputs

Every successful run creates a new `../output/runs/run-*/` directory:

- `run.json`: **schema version 1**. All resolved settings and defaults, input hashes,
  software, environment and backend observations, optional timings and usage counters,
  and independent workflow and persistence outcomes.
- `report.md`: AI topic summaries plus CPU lexical findings.
- `results.json`: **schema version 2**. Typed task outputs, classification, summaries,
  sparse vectors, bounded pair findings, lexical and inference settings, resolved
  dependency and resource descriptors, execution order, and the report.

Add `-metrics` to collect task and request timings and traces, with live task output
disabled. See the [run-record specification](docs/run-records.md) for the schema and
timing boundaries.

Failed or cancelled workflows keep `run.json` with the available observations and errors;
complete results and reports are saved only on success. Invalid input or configuration
fails before a run folder is created. There is no checkpoint/resume inside a run; the
benchmark runner resumes at run granularity.

Timing includes scheduled CPU work, classification, dynamic graph construction,
summarisation, joins and final report publication; concurrent makespan also includes
worker shutdown. Setup, metadata probes and persistence are timed separately.

## Configuration

| Flag | Default | Meaning |
| --- | --- | --- |
| `-executor` | `sequential` | `sequential`, `masterWorker`, `forkJoin`, or `mapReducer` |
| `-policy` | `fifo` | `fifo` or `criticalPath` (concurrent executors) |
| `-cost-profile` | empty | Frozen cost JSON, required only for `criticalPath` |
| `-workers` | `1` | Worker goroutines; sequential requires 1 |
| `-inference-limit` | `1` | Concurrent admitted inference tasks, independent of server slots |
| `-topology` | `T1` | Workload: `T1` or `T2` |
| `-chunk-bytes` | `1800` | T2 maximum source bytes per UTF-8-safe chunk |
| `-classification-bytes` | `2400` | T2 maximum full/sampled classification representation bytes |
| `-group-size` | `2` | T2 maximum input summaries per reduction |
| `-dataset` | `../data/examples/document-analysis` | Directory containing `topics.json` and `documents/*.txt` |
| `-output` | `../output/runs` | Parent for fresh run directories |
| `-ollama-url` | `http://localhost:11434` | Inference API base URL |
| `-model` | `qwen3:4b-instruct` | Downloaded model tag |
| `-context` | `8192` | Requested context window |
| `-max-tokens` | `1024` | Output cap per model call |
| `-think` | unset | Reasoning mode sent to Ollama, `true` or `false`; unset omits the field and the model default applies |
| `-timeout` | `5m` | Timeout per HTTP request |
| `-metrics` | off | Collect timings and traces; suppress live task output |
| `-top-terms` | `10` | Maximum important terms per topic |
| `-overlap-threshold` | `0.3` | Minimum cosine score for an overlap finding |
| `-duplicate-threshold` | `0.9` | Minimum cosine score for a duplicate candidate |
| `-pair-batch-size` | `64` | Comparisons per scheduled CPU batch |
| `-max-pairs` | `20` | Highest-scoring pairs kept in the report and artifacts |

Thresholds must satisfy `0 <= overlap <= duplicate <= 1`; counts and caps must be
positive. Lexical analysis reports candidates and never removes or reassigns documents.
T2 limits must be valid even when T1 is selected; they do not alter T1 work. Relative
paths use the process working directory. Generation uses temperature zero and requests
80–120 words per document and 150–200 per topic; the token cap does not enforce word
counts.

Cost profiles live in [data/costs](data/costs/README.md). The campaign's measured
profile is `qwen3-4b-instruct-document-analysis-large-sequential-v1.json`;
`development.json` is illustrative only. Missing estimates fail preflight.

## Input limits and failure behaviour

T1 never chunks, truncates or drops source material. T2 uses explicit source chunks,
bounded classification excerpts and deterministic reduction groups. The client rejects
prompts that exceed a conservative byte allowance:

```text
UTF-8 bytes(system prompt + task prompt) <= context - max_tokens - 512
```

The 512 bytes reserve template headroom; this is a proxy, not a tokenizer. Reduce source
size or raise `-context` if a request is rejected. Direct T1 topic combination must fit
all of a topic's summaries in one prompt; T2 handles larger aggregation through explicit
tasks.

HTTP errors, invalid classifications, empty or incomplete output, and output-limit errors
stop the run. Ctrl+C propagates through CPU tasks and in-flight HTTP requests. The engine
adds no retries, warm-ups or Ollama environment changes; the benchmark runner handles
warm-up and residency.

## Folder structure

```text
engine/
  go.mod                 Go module definition
  cmd/ai-workflows/      CLI configuration and cancellation
  internal/              workflow graphs, executors, policies, analysis, lexical,
                         Ollama client, metrics, run records
  tests/                 suites mirroring internal/
data/examples/           input corpora and classification keys
data/costs/              frozen cost profiles
scripts/                 benchmark runner, calibration, analysis (see INSTRUCTIONS.md)
docs/                    design, engine guides, experiment docs
output/                  generated binaries, runs and benchmarks (ignored by git)
```

More detail: [engine overview](docs/engine.md),
[code walkthrough](docs/engine/code-walkthrough.md),
[internal packages](engine/internal/README.md),
[lexical algorithm](engine/internal/lexical/README.md),
[performance review](docs/metrics/README.md), and the datasets
([example](data/examples/document-analysis/README.md),
[large](data/examples/document-analysis-large/README.md),
[stress](data/examples/document-analysis-stress/README.md)).

## Checks

From `ai_workflows/engine/`:

```sh
go test ./...
go vet ./...
go build -o ../output/bin/ai-workflows ./cmd/ai-workflows
```

Tests use fake inference and local HTTP servers, not a GPU or a downloaded model. They
cover graph expansion and validation, input isolation, cancellation, classification, CPU
formulas, pair coverage and top-K reductions, report joins, and saved-artifact round
trips. Permit loopback networking for the HTTP transport tests. See the
[testing guide](engine/tests/README.md).
