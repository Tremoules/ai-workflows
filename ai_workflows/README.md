# AI Workflows

Sequential Go engine for the PPC project on scheduling strategies for AI
workflows. It groups documents into predefined topics, summarizes each document,
combines summaries per topic, and writes a final Markdown report. Ollama runs
inference locally. Only the Go standard library is required.

## Requirements

See the [setup and run guide](docs/setup.md) for complete instructions for
**Windows, Debian, Arch Linux, and macOS**, including Go, Ollama, model download,
GPU checks, and troubleshooting.

- Go 1.27.2 or newer, matching `go.mod`.
- A running Ollama server, normally `http://localhost:11434`.
- A local model: the initial dataset uses `qwen3:4b-instruct`.

```powershell
ollama pull qwen3:4b-instruct
```

## Run

From the repository root, enter this module directory (PowerShell, Bash, or Zsh):

```sh
cd ai_workflows
go run ./cmd/ai-workflows
```

If already inside `ai_workflows`, run only the `go run` command. Installation and
platform-specific binary commands are covered in the linked setup guide.

The initial `main.go` and `ollama.go` have been reorganized into the command and
internal packages below. Use the command path above instead of `go run .`.

Progress is printed as each task starts. For the six-document, three-topic example
with all topics populated, there are 11 tasks and 10 inference calls: one grouping
call, six document summaries, three topic combinations, and report assembly in Go.
One task executes at a time. Classification determines group membership; the
answer key is never loaded by the application.

Successful runs produce a new directory such as `output/run-123456789/`:

- `report.md`: the final topic summaries, ordered as in `topics.json`.
- `results.json`: classification assignments, individual task outputs, and report.

Reports are written only after the workflow succeeds. If inference or validation
fails, the command exits with an error and does not save partial workflow results.
If saving itself fails, its output directory may contain partially written files.
Existing runs are never overwritten.

## Configuration

```powershell
go run ./cmd/ai-workflows -help
go run ./cmd/ai-workflows -dataset examples/document-analysis -output output
go run ./cmd/ai-workflows -model qwen3:4b-instruct -context 8192 -max-tokens 1024 -timeout 5m
```

| Flag | Default | Purpose |
| --- | --- | --- |
| `-dataset` | `examples/document-analysis` | Dataset directory |
| `-output` | `output` | Parent directory for new run folders |
| `-ollama-url` | `http://localhost:11434` | Inference server URL |
| `-model` | `qwen3:4b-instruct` | Model tag |
| `-context` | `8192` | Context window in tokens |
| `-max-tokens` | `1024` | Output cap per model call |
| `-timeout` | `5m` | Timeout per HTTP request |

Relative paths are resolved from the current working directory. The context is
larger than the original 4096-token smoke test because grouping sends all six
documents in one request. Generation uses temperature zero; model outputs are
still checked rather than assumed correct. The output cap is a safety limit, not
a target summary length. Prompts request 80-120 words per document and 150-200
words per topic; exact word counts are not enforced.

No model warm-up, benchmark measurements, background workers, or automatic retries
are implemented. Ctrl+C cancels the workflow and its in-flight HTTP request.
The engine does not change Ollama server settings or force CPU/GPU placement.

## Project structure

```text
cmd/ai-workflows/main.go      CLI configuration, progress, and cancellation
internal/ollama/client.go    HTTP requests, structured output, response validation
internal/workflow/           Generic task graph validation and sequential execution
internal/analysis/           Dataset loading, classification, task construction, reports
examples/document-analysis/ Synthetic texts, topics, separate classification answer key
docs/design.md              Scope, concurrency terminology, and future experiments
```

See [internal packages](internal/README.md) for execution contracts and dependency
rules, and the [example README](examples/document-analysis/README.md) for dataset
format, provenance, and expected topic assignments.

The [engine walkthrough](docs/engine.md) traces execution from the CLI through
task construction, scheduling, model requests, and saving, with source line
references. The [strategy roadmap](docs/design.md) separates current behavior
from planned execution approaches and measurements guided by Gustavo's tips.

The [agreed experimental strategy](docs/strategy.md) records the selected two
topologies, three execution strategies (persistent pool, fixed fork-join, MapReduce),
FIFO/critical-path comparison, synchronization
rules, worker counts, workload scaling, and model-selection pilots. It describes
future work; the command above still runs only the sequential baseline.

See [DAG visualizations](docs/topologies.md) for rendered Mermaid examples of
both future topologies, including classification gates and grouped topic joins.

The [mixed-workload contract](docs/mixed-workload.md) describes future CPU lexical
analysis: important terms, document overlap, and potential duplicate findings
alongside AI summaries. The revised evaluation has controlled CPU, mixed analysis,
and separate inference-capacity tracks, with three target models. These features
and the corresponding sequential-engine refactor are planned, not implemented.

## Validation and tests

```powershell
go test ./...
go vet ./...
go build ./cmd/ai-workflows
```

Tests use fake generators and local HTTP test servers: no running Ollama server,
GPU, or downloaded model is needed. They check dependency ordering, invalid graphs,
classification coverage, failure propagation, cancellation, prompt source isolation,
HTTP response handling, input loading, and saved artifacts. The example answer key
is used only in a fixture test; runtime classification remains model-generated.

The graph validator rejects empty or duplicate task IDs, missing functions,
unknown or duplicate dependencies, and cycles before executing graph tasks.
Classification must assign each known document exactly once to an allowed topic.
An empty topic is valid and receives an explicit no-documents entry without an
inference call. Group sizes are unrestricted.

## Current limits

- Topics must be predefined; automatic topic discovery is outside this baseline.
- Only direct UTF-8 `.txt` files in `documents/` are loaded, in filename order.
- Grouping is one request containing all documents. There is no tokenizer-based
  input budgeting or chunking yet: when scaling the corpus, check total input and
  output against model context limits. The configured window alone does not
  guarantee the backend will retain an arbitrarily large prompt.
- Output token-limit termination is treated as a failure. Increase `-max-tokens`
  if needed, leaving sufficient context for the input.
- Structural validation cannot prove semantic classification or summary accuracy.
  Compare `results.json` with the separate answer key and inspect the report.
- Task definitions are built in Go from the dataset. There is no general-purpose
  workflow JSON language or parallel scheduler yet.

The [design note](docs/design.md) records the distinction between workflow workers
and inference parallelism and the planned approach to later experiments.
