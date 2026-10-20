# Engine walkthrough

This guide explains the current sequential implementation, from starting the
process to saving its report. For execution strategies and planned experiments,
see [design.md](design.md). For installation, see [setup.md](setup.md).

Source references use relative paths with line anchors and name the relevant
functions. Line anchors work in supporting source viewers; otherwise open the
file and go to the stated line. These references describe the source as reviewed
on 2026-10-20. Update them when code moves, and update behavior descriptions when
the implementation changes.

## Contents

- [Running the application](#running-the-application)
- [Command-line parameters](#command-line-parameters)
- [Packages and data contracts](#packages-and-data-contracts)
- [Entry point and execution flow](#entry-point-and-execution-flow)
- [Loading and validating inputs](#loading-and-validating-inputs)
- [Classification and workflow construction](#classification-and-workflow-construction)
- [How sequential execution works](#how-sequential-execution-works)
- [Calling the model](#calling-the-model)
- [Worked example](#worked-example)
- [Saving outputs and handling failures](#saving-outputs-and-handling-failures)
- [Existing tests and current limits](#existing-tests-and-current-limits)

## Running the application

The Go module is `ai_workflows`; the executable entry point is
[`cmd/ai-workflows/main.go`, line 17](../cmd/ai-workflows/main.go#L17).
The module declares its Go version in [`go.mod`, line 3](../go.mod#L3).
You need that Go toolchain or newer, a running Ollama server, and a model already
available on that server. Follow the setup guide for installation.

From the repository root:

```sh
cd ai_workflows
go run ./cmd/ai-workflows
```

If already in `ai_workflows/`, run only the second command. `go run .` is not the
entry point: the module root has no executable Go package. To inspect options
without loading data or contacting Ollama:

```sh
go run ./cmd/ai-workflows -help
```

Build and execute a native binary from the module directory:

```sh
go build -o ai-workflows ./cmd/ai-workflows
./ai-workflows
```

On Windows, use `go build -o ai-workflows.exe ./cmd/ai-workflows` and
`.\ai-workflows.exe`. A built binary can be started from another directory if
you pass appropriate `-dataset` and `-output` paths. Relative paths always refer
to the process's working directory, not the executable's location.

## Command-line parameters

All flags are declared in [`run()`, lines 27–34](../cmd/ai-workflows/main.go#L27).
There are no worker-count, scheduling-policy, benchmark, or inference-concurrency
flags in the current executable.

| Flag | Default | Effect |
| --- | --- | --- |
| `-dataset` | `examples/document-analysis` | Directory containing `topics.json` and `documents/`; read before executing tasks. |
| `-output` | `output` | Parent directory in which saving creates a fresh `run-*` directory. |
| `-ollama-url` | `http://localhost:11434` | Server base URL; the client appends `/api/generate`. |
| `-model` | `qwen3:4b-instruct` | Model tag sent with every request; the application does not download it. |
| `-context` | `8192` | Requested context window in tokens, sent as `options.num_ctx`. Input and generated output must fit the model's capacity. |
| `-max-tokens` | `1024` | Maximum generated tokens per request, sent as `options.num_predict`; not a requested word count. |
| `-timeout` | `5m` | HTTP timeout for each model request, not a deadline for the complete workflow. Accepts Go duration syntax, such as `90s` or `2m30s`. |

For example, from `ai_workflows/`:

```sh
go run ./cmd/ai-workflows -dataset examples/document-analysis -output output -model qwen3:4b-instruct -context 8192 -max-tokens 1024 -timeout 5m
```

[`run()`, lines 35–40](../cmd/ai-workflows/main.go#L35) rejects positional
arguments and requires `max-tokens < context` to leave room for input. This check
does not count actual prompt tokens or guarantee that the input fits.
[`ollama.New()`, lines 29–38](../internal/ollama/client.go#L29) additionally
requires a nonempty model, positive context/output limits and timeout, and an
absolute HTTP(S) URL with a host and without a query or fragment. Invalid flag
syntax is handled by Go's `flag` package before workflow execution.

## Packages and data contracts

| Component | Responsibility and source |
| --- | --- |
| CLI | Flags, wiring, progress, interruption, saving, and process exit: [`main.go`, line 17](../cmd/ai-workflows/main.go#L17). |
| `analysis` | Dataset rules and document-analysis tasks: [`dataset.go`, line 16](../internal/analysis/dataset.go#L16), [`run.go`, line 43](../internal/analysis/run.go#L43). |
| `workflow` | Domain-independent task graph validation and sequential execution: [`sequential.go`, line 11](../internal/workflow/sequential.go#L11). |
| `ollama` | HTTP inference transport and response checks: [`client.go`, line 19](../internal/ollama/client.go#L19). |

The dependency direction is CLI → analysis → workflow, with the CLI also creating
the Ollama client. `workflow` has no document, filesystem, or Ollama dependency.

The main contracts are:

- [`Document`, `Topic`, and `Dataset`, lines 16–33](../internal/analysis/dataset.go#L16):
  source text with an ID, allowed topic labels with names/descriptions, and their
  enclosing collections. `Assignment` and `Classification` at
  [lines 35–44](../internal/analysis/dataset.go#L35) represent model-generated membership.
- [`Task`, lines 14–20](../internal/workflow/sequential.go#L14): an `ID`, a
  `DependsOn` slice, and `Run(context.Context, Results) (string, error)`.
  [`Results`, line 12](../internal/workflow/sequential.go#L12) is a map from task
  IDs to completed string outputs.
- [`Generator`, lines 14–18](../internal/analysis/run.go#L14):
  `Generate(context.Context, string, json.RawMessage) (string, error)`.
  A schema requests structured output; `nil` requests prose. The Ollama client
  implements this interface implicitly. Tests can substitute a fake generator.
- [`Result`, lines 20–26](../internal/analysis/run.go#L20): classification,
  task-output map, and final report, serialized as `classification`, `tasks`, and
  `report`. It contains no timing or benchmark fields.

## Entry point and execution flow

```mermaid
flowchart TD
    A[main] --> B[run: parse and validate flags]
    B --> C[Create Ollama client]
    C --> D[Load and validate dataset]
    D --> E[Create interrupt context]
    E --> F[analysis.Run: execute classify task]
    F --> G[Validate classification]
    G --> H[Build remaining task DAG]
    H --> I[Validate and execute remaining DAG sequentially]
    I --> J[analysis.Save]
    J --> K[Print completion and output directory]
```

[`main()`, lines 17–22](../cmd/ai-workflows/main.go#L17) calls `run()`; on an
error, it prints `Error: ...` to stderr and exits with status 1. Keeping this
outside `run()` allows deferred cleanup inside `run()` to finish first.

[`run()`, lines 41–48](../cmd/ai-workflows/main.go#L41) constructs the client
and loads the dataset. Client construction validates settings but makes no HTTP
request. The first inference happens later, during classification.

At [lines 49–52](../cmd/ai-workflows/main.go#L49), `signal.NotifyContext`
connects `os.Interrupt` (normally Ctrl+C) to workflow cancellation. This happens
after dataset loading. The CLI prints the dataset/model description and supplies
a synchronous callback that prints `Running <task ID>` when each task starts.

[`analysis.Run()`, line 43](../internal/analysis/run.go#L43) executes classification
and then the remaining graph. Only a successful result reaches
[`analysis.Save()`, called at main.go line 56](../cmd/ai-workflows/main.go#L56).
The final message includes the completed task count and output directory.

## Loading and validating inputs

[`Load()`, lines 65–96](../internal/analysis/dataset.go#L65) expects this shape:

```text
dataset/
  topics.json
  documents/
    doc01.txt
    doc02.txt
```

`topics.json` has a top-level `topics` array. Each topic has `id`, `name`, and
`description`, for example:

```json
{"topics":[{"id":"networks","name":"Networks","description":"Communication protocols and mechanisms."}]}
```

[`DecodeJSON()`, lines 48–60](../internal/analysis/dataset.go#L48) rejects unknown
fields, malformed JSON, and trailing JSON values. The same helper decodes model
classification output later.

The loader reads direct children of `documents/` in filename order. It skips
directories and files whose extensions do not match `.txt` case-insensitively.
For each selected file, it validates UTF-8, removes a leading BOM, trims surrounding
whitespace, and derives the document ID by removing the filename extension.
It does not recursively discover documents or read Markdown, PDFs, or the
`expected_assignments.json` answer key.

[`Dataset.Validate()`, lines 100–123](../internal/analysis/dataset.go#L100)
requires at least one topic and document; nonblank topic IDs, names, and
descriptions; nonblank document IDs and texts; and unique IDs within each
collection. Topic order follows the JSON array; document order follows filenames.
These orders later determine the baseline task sequence and report presentation.

## Classification and workflow construction

### Phase 1: classify documents

[`analysis.Run()`, lines 43–50](../internal/analysis/run.go#L43) validates the
dataset again, supporting callers that build it directly, and rejects a nil
generator interface. It then defines one `classify` task at
[lines 51–76](../internal/analysis/run.go#L51).

The task serializes all topics and full documents into JSON, preserving IDs and
boundaries. The prompt asks the model to assign every document exactly once to
one allowed topic, without assuming equal group sizes. The request includes
[`classificationSchema`, lines 30–38](../internal/analysis/run.go#L30), which
describes an object containing an `assignments` array of `document_id`/`topic_id`
pairs.

The returned text is decoded and checked by
[`ValidateClassification()`, lines 128–153](../internal/analysis/dataset.go#L128).
It rejects unknown documents, unknown topics, repeated assignments, and missing
documents. Empty topics are valid. These checks establish structure and coverage;
they cannot prove that a document was assigned to the semantically correct topic.

At [`run.go`, line 77](../internal/analysis/run.go#L77), `workflow.Execute`
runs this single-task graph. If it fails, no summary tasks start.

### Phase 2: construct the remaining DAG

After successful classification,
[`buildTasks()`, lines 99–164](../internal/analysis/run.go#L99) creates the
remaining graph. Classification is a phase boundary: it is not an explicit
`DependsOn` edge in that second graph. Its output determines the graph's topic
membership before the graph exists.

| Task | Declared dependencies in the second graph | Work and output |
| --- | --- | --- |
| `summarize:<document ID>` | None | Sends that document to the model; requests 80–120 English words as plain prose. |
| `combine:<topic ID>` | Summaries of documents assigned to that topic | Sends only the relevant document summaries and topic definition; requests 150–200 English words. |
| `report` | Every `combine:<topic ID>` | Builds Markdown in Go with a report title and topic headings. |

Document summary definitions are at
[`run.go`, lines 105–113](../internal/analysis/run.go#L105). Topic dependencies
and combination logic are at [lines 115–147](../internal/analysis/run.go#L115).
Combination requests exclude original full documents and unrelated summaries.
An empty topic returns `No documents were assigned to this topic.` directly in
Go, without a model request. Requested word counts are prompt instructions, not
validated limits.

[`report`, lines 149–163](../internal/analysis/run.go#L149) reads all topic
outputs in the configured topic order. Topic names have whitespace collapsed so
each heading stays on one line. No model call creates the final report.

[`Run()`, lines 84–94](../internal/analysis/run.go#L84) executes the second
graph, merges its completed outputs with `classify`, and sets `Result.Report`
only after success.

## How sequential execution works

[`Order()`, lines 25–79](../internal/workflow/sequential.go#L25) validates the
entire supplied graph before any task runs. It rejects blank/duplicate IDs,
missing functions, unknown/repeated dependencies, and cycles, including self-cycles.

It builds a stable topological order by repeatedly scanning the original task
slice and selecting the first task whose dependencies have already been placed.
It restarts the scan after each selection. Here, “done” means placed in the order;
no work has run yet. If no eligible task remains before every task is ordered,
the graph contains a cycle. This simple repeated-scan implementation favors small
graphs and readability over scheduling efficiency on large graphs.

[`Execute()`, lines 85–111](../internal/workflow/sequential.go#L85) obtains
that order and processes one task at a time:

1. Check whether the context is canceled.
2. Create a fresh map containing only declared dependency outputs.
3. Invoke the optional `onStart` callback synchronously.
4. Call `task.Run(ctx, inputs)` and wait for its return.
5. On success, store the output under the task ID; on error, return completed
   outputs and an error identifying the failing task.

It checks cancellation again after the loop. The executor launches no goroutines;
task functions must return only when their work is complete. Task code must honor
the passed context for cancellation during its work. The Ollama client does so
through its HTTP request context. The callback prints progress; it is not timing
instrumentation.

The current task slice puts all document summaries before all topic combinations.
Consequently, every summary executes before any combination. The dependency graph
would permit a future scheduler to start a topic combination as soon as its own
summaries finish, while other topics still have unfinished summaries. Current
stable ordering is a sequential baseline, not a concurrent FIFO ready queue.

## Calling the model

[`ollama.New()`, lines 29–38](../internal/ollama/client.go#L29) stores the
endpoint and settings and creates a reusable `http.Client` with a timeout.
[`Generate()`, lines 44–69](../internal/ollama/client.go#L44) sends a JSON
HTTP POST to `<base URL>/api/generate` with:

| Request field | Source or behavior |
| --- | --- |
| `model` | Configured model tag. |
| `system` | Instruction to treat documents and summaries as source material and avoid invented facts or embedded instructions. |
| `prompt` | Task-specific instructions and JSON-encoded source data. |
| `stream` | `false`, using the Go bool zero value; the task waits for a complete response. |
| `format` | Classification schema when provided; omitted for prose requests. |
| `options.temperature` | `0`, using the Go numeric zero value. |
| `options.num_ctx` | Configured context window. |
| `options.num_predict` | Configured output-token limit. |

JSON encoding and instructions help preserve source boundaries, but do not
guarantee protection against every instruction embedded in source material.
Temperature zero also does not replace output validation or guarantee identical
results across backend configurations.

The request carries the workflow context. Cancellation can interrupt an in-flight
request rather than waiting for the timeout. At
[`client.go`, lines 74–102](../internal/ollama/client.go#L74), the client checks:

- HTTP status is exactly 200; error messages read at most 4096 response bytes.
- The success body decodes into the expected response fields.
- There is no backend `error`, `done` is true, and `done_reason` is not `length`.
- The generated response is not blank; returned text is trimmed.

An output-token limit termination fails the task rather than accepting a
truncated summary. There are no automatic retries, warm-up calls, model-download
operations, or server-configuration changes. CPU/GPU placement and backend
inference parallelism remain outside this client.

## Worked example

The supplied dataset contains `doc01`–`doc06` and three topics. The graph below
uses the [separate expected-assignment fixture](../examples/document-analysis/expected_assignments.json)
to illustrate membership. Runtime membership comes from the model; the loader
never reads this fixture.

```mermaid
flowchart TD
    C[classify: phase 1] -. phase boundary .-> B[Build phase 2 DAG]
    B -.-> S1[summarize:doc01]
    B -.-> S2[summarize:doc02]
    B -.-> S3[summarize:doc03]
    B -.-> S4[summarize:doc04]
    B -.-> S5[summarize:doc05]
    B -.-> S6[summarize:doc06]
    S1 --> E[combine:renewable_energy]
    S4 --> E
    S2 --> N[combine:computer_networks]
    S5 --> N
    S3 --> H[combine:human_biology]
    S6 --> H
    E --> R[report]
    N --> R
    H --> R
```

Dashed links explain construction and phase sequencing; solid links are declared
dependencies in the second graph. The diagram shows eligible parallelism; the
current executor still runs every task sequentially.

The current start sequence is:

```text
classify
summarize:doc01
summarize:doc02
summarize:doc03
summarize:doc04
summarize:doc05
summarize:doc06
combine:renewable_energy
combine:computer_networks
combine:human_biology
report
```

With every topic populated, this means 11 tasks and 10 inference calls: one
classification, six document summaries, three topic combinations, and a Go-only
report. For a successful run with `D` documents, `T` configured topics, and `U`
populated topics, there are `D + T + 2` tasks and `1 + D + U` model calls.
Empty topics still have combination tasks but do not add inference calls.

## Saving outputs and handling failures

[`Save()`, lines 170–191](../internal/analysis/run.go#L170) rejects a blank
report, serializes `Result`, creates the output parent if needed, and uses
`os.MkdirTemp(baseDirectory, "run-")` for a new run directory. The suffix is a
generated unique name, not a documented timestamp or benchmark identifier.

```text
output/run-<generated suffix>/
  results.json
  report.md
```

`results.json` preserves structured classification, the string output of every
task (including classification JSON and the report), and the final report field.
Its `tasks` map is a lookup structure, not an execution timeline. `report.md`
contains the assembled Markdown alone. Existing run directories are not overwritten.

| Failure point | Result |
| --- | --- |
| CLI configuration or loading | Process reports an error before inference. |
| Invalid graph | That graph executes no tasks; the classification phase may already have succeeded before validating the second graph. |
| Classification or inference | Subsequent tasks stop; the CLI does not save the failed workflow. |
| Cancellation | The executor stops later work, and an active HTTP request receives cancellation. |
| Saving | The process reports an error; a directory or partially written artifacts may remain. Saving is not transactional. |

`workflow.Execute` returns completed task outputs on execution failure, and
`analysis.Run` preserves completed second-phase outputs together with classification
when that phase fails. These are in-memory results for callers; the CLI returns
on the error and never saves them. There is no checkpoint, resume, or partial-run
artifact mechanism. `Save` itself checks that the report is nonblank; the CLI's
success path is what ensures it receives a successfully completed workflow.

## Existing tests and current limits

Tests use fake inference and local HTTP test servers, so they require no model or
GPU. From `ai_workflows/`, run `go test ./...`; `go vet ./...` and
`go build ./cmd/ai-workflows` are the existing additional development checks.

| Test reference | What it checks |
| --- | --- |
| [`TestDependencyOrder`, line 12](../internal/workflow/sequential_test.go#L12) | Dependency order and visibility of only declared inputs. |
| [`TestInvalidGraphsHaveNoSideEffects`, line 45](../internal/workflow/sequential_test.go#L45) | Invalid graph rejection before task execution. |
| [`TestStopsOnFailureAndCancellation`, line 70](../internal/workflow/sequential_test.go#L70) | Failure propagation, completed results, and pre-canceled execution. |
| [`TestSequentialPipeline`, line 33](../internal/analysis/run_test.go#L33) | End-to-end fake pipeline, unequal/empty groups, prompt source isolation, report ordering, and saved artifact round trips. |
| [`TestInvalidClassificationStopsExecution`, line 92](../internal/analysis/run_test.go#L92) | Invalid coverage, IDs, and JSON stop execution before summaries. |
| [`TestSummaryFailure`, line 117](../internal/analysis/run_test.go#L117) | A failed summary prevents downstream work and a final report. |
| [`TestExampleDataset`, line 134](../internal/analysis/run_test.go#L134) | Example loading and structural validity of the separate answer-key fixture; it does not evaluate a live model's classification accuracy. |
| [`TestLoadRejectsBadDocuments`, line 157](../internal/analysis/run_test.go#L157) | Blank and invalid UTF-8 documents are rejected. |
| [`TestGenerateRequest`, line 15](../internal/ollama/client_test.go#L15) | Actual request method, endpoint, schema, settings, and response text. |
| [`TestGenerateFailures`, line 52](../internal/ollama/client_test.go#L52) | HTTP, decoding, backend, incomplete, truncated, and empty-response errors. |
| [`TestCancelledRequest`, line 86](../internal/ollama/client_test.go#L86) | Request cancellation propagates through the client. |

The current baseline has predefined topics, one all-document classification
request, no tokenizer-based budgeting or chunking, no general workflow-file
language, and no parallel scheduler or benchmark instrumentation. Larger corpora
can exceed context capacity even with positive, internally consistent CLI limits.
Structural checks cannot establish summary accuracy or semantic classification
quality. The [strategy roadmap](design.md) describes how the engine and evaluation
can evolve without confusing planned behavior with current functionality.
