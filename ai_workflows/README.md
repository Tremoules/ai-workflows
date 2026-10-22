# AI Workflows

Mixed **T1 sequential** reference for the PPC scheduling project. It classifies
and summarizes each document through local Ollama, analyzes the original sources
on the CPU, combines summaries by topic, and assembles one complete report.
T2 chunk/hierarchical aggregation and all parallel executors remain future work.

## Install and run

Use the [setup guide](docs/setup.md) for Windows, Debian, Arch Linux, or macOS.
Requirements are Go 1.27.2 or newer and a running Ollama server with the model.
Only the Go standard library is used; no Python, Node.js, or external Go modules
are required by the application.

From the repository root:

```sh
ollama pull qwen3:4b-instruct
cd ai_workflows
go run ./cmd/ai-workflows
```

If already in `ai_workflows`, run only `go run ./cmd/ai-workflows`. Use
`go run ./cmd/ai-workflows -help` for all options. The executable entry point is
`cmd/ai-workflows`, so `go run .` is not supported.

## What runs

Each document has `prepare:<id>` (CPU), `classify:<id>` (inference), and
`summarize:<id>` (inference) tasks. A document summary requires only its own
classification, not every document's classification. The current stable sequential
order processes these three tasks for each document in sorted ID order.

The CPU side graph computes corpus document frequencies, normalized TF-IDF
vectors, deterministic batches of pairwise comparisons, and overlap findings.
The `membership` task joins all valid classifications, then registers each topic's
combination and term-ranking tasks. The final report joins AI topic summaries and
all CPU report fields. Nothing runs concurrently yet; CPU/inference/coordination
labels describe task requirements for future executors.

For the supplied six-document, three-topic dataset, default settings yield:

- 36 tasks, including one comparison batch covering all 15 unique document pairs.
- 15 model calls when all topics are populated: six classifications, six document
  summaries, and three topic combinations.
- A report containing topic summaries, important terms per topic, lexical overlap,
  and potential duplicate candidates for human inspection.

For `D` documents, `T` topics, `B` comparison batches, and `U` populated topics,
there are `4D + B + 2T + 5` tasks and `2D + U` model calls. Empty topics produce
a fixed explanation without a model call. With one document, `B=0`.

## Outputs

Every successful run creates a new `output/run-*/` directory:

- `report.md`: AI topic summaries plus CPU lexical findings.
- `results.json`: **schema version 2**, typed task outputs, classification,
  summaries, sparse vectors, bounded pair findings, lexical/inference settings,
  resolved dependency/resource descriptors, execution order, and the report.

The v2 artifact replaces the original string-valued task map and is not compatible
with parsers expecting the earlier format. Existing output folders are preserved.
The execution order is a sequence, not a timed trace. Pair counts cover all pairs,
while saved scores are bounded by the report limit; no dense matrix is saved.

Failed workflows are not saved by the CLI. In-memory completed task outputs are
returned to callers on execution failure. A filesystem error during saving can
leave partially written artifacts. There is no checkpoint/resume mechanism.

## Configuration

| Flag | Default | Meaning |
| --- | --- | --- |
| `-dataset` | `examples/document-analysis` | Directory containing `topics.json` and `documents/*.txt` |
| `-output` | `output` | Parent for fresh run directories |
| `-ollama-url` | `http://localhost:11434` | Local inference API base URL |
| `-model` | `qwen3:4b-instruct` | Downloaded model tag |
| `-context` | `8192` | Requested context window |
| `-max-tokens` | `1024` | Output cap per model call |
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
No worker, policy, T2, semaphore, benchmark, or server-parallelism flag exists yet.

Relative paths use the process working directory. Source text remains case- and
punctuation-preserving for the model; lexical filtering is separate. Generation
uses temperature zero and requests 80-120 words per document and 150-200 per topic.
Requested word counts are not enforced or guaranteed by the token cap.

## Input limits and failure behavior

T1 deliberately does not chunk, truncate, or drop source material. The client
rejects prompts exceeding its conservative byte allowance:

```text
UTF-8 bytes(system prompt + task prompt) <= context - max_tokens - 512
```

The 512 allowance reserves template headroom. This is a conservative proxy, not
a model-specific tokenizer or a guarantee for every backend template. Reduce
source size or increase a supported `-context` if a request is rejected. Direct
T1 topic combination must also fit all assigned summaries; T2 will address larger
aggregation through explicit tasks rather than silent input loss.

HTTP, invalid classification, empty/incomplete output, and output-limit errors
stop the run. Ctrl+C propagates through CPU tasks and in-flight HTTP requests.
No automatic retries, warm-ups, timings, performance claims, or Ollama environment
changes are introduced. Model loading may still happen naturally on the first call.

## Organization and documentation

```text
cmd/ai-workflows/     CLI configuration and cancellation
internal/workflow/   Generic typed tasks, graph validation, sequential execution
internal/lexical/    CPU features, TF-IDF, similarity, batches, deterministic ranking
internal/analysis/   Mixed T1 task construction, inference prompts, reports, saving
internal/ollama/     Cancellable HTTP transport and prompt/response checks
examples/           Synthetic source documents and separate classification key
```

- [Engine overview](docs/engine.md): shared architecture, contracts, and guide index.
- [Sequential T1 walkthrough](docs/engine/sequential-t1.md): current task flow,
  configuration, source references, and limitations.
- [Internal packages](internal/README.md): ownership and execution boundaries.
- [Lexical algorithm](internal/lexical/README.md): exact v1 rules and limitations.
- [Mixed-workload contract](docs/mixed-workload.md): CPU/inference dependencies.
- [Topology diagrams](docs/topologies.md): T1 and future T2 with the common CPU branch.
- [Experimental strategy](docs/strategy.md): three executors, 48-configuration core,
  three evaluation tracks, and model pilots; no experiments are implemented yet.
- [Dataset](examples/document-analysis/README.md): source provenance and answer key.

## Checks

From this module directory:

```sh
go test ./...
go vet ./...
go build ./cmd/ai-workflows
```

Tests use fake inference and local HTTP servers, not a GPU or downloaded model.
They cover graph expansion/validation, input isolation, cancellation, classification,
CPU formulas, pair coverage/top-K reductions, zero vectors, report joins, and saved
artifact round trips. Permit loopback networking for HTTP transport tests.
