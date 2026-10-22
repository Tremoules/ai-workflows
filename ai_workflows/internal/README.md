# Internal packages

For a detailed walkthrough with source line references, see the
[engine guide](../docs/engine.md). For future execution strategies and measurement
plans, see the [strategy roadmap](../docs/design.md).
The [agreed strategy](../docs/strategy.md) now requires three parallel executors,
and the [mixed-workload contract](../docs/mixed-workload.md) defines planned CPU
analysis and resource admission. This page describes current sequential packages;
those future tasks and executors are not yet implemented.

These packages belong to this module. The dependency direction is:

```text
CLI --> analysis --> workflow
CLI --> ollama (implements analysis.Generator)
```

`workflow` does not import the document domain or Ollama. `analysis` depends on a
small inference interface; it does not know how HTTP or GPU inference works.

## workflow: sequential execution

A `Task` has an ID, dependency IDs, and a function accepting a context and declared
dependency outputs. `Order` validates the full graph before work starts and builds
a stable topological order. It repeatedly chooses the first ready task in input
order; it is a deterministic sequential baseline, not a parallel FIFO scheduler.
The repeated scans favor readability for small graphs over large-graph efficiency.

`Execute` calls one task at a time. Task functions must return only after their work
finishes; the executor itself starts no goroutines. Each function receives a new
map containing only its declared dependency outputs. Errors identify the failing
task and stop all subsequent work. Previously completed results are returned to
the caller. The context is checked between tasks and propagated into task code.

## analysis: two-stage document workflow

1. Load and validate the topic definitions and text documents.
2. Execute the `classify` task using a JSON-schema-constrained model request.
3. Validate exact document coverage, uniqueness, and topic membership.
4. Build and validate the remaining DAG using those assignments.
5. Execute `summarize:<document ID>` for each document.
6. Execute `combine:<topic ID>` with dependencies on its document summaries.
7. Execute `report`, depending on every combination task.

Classification is a phase boundary because its result defines the remaining
dependencies. Every document summary implicitly requires successful completion of
that phase. The remaining graph makes summary-to-combination and
combination-to-report dependencies explicit. With the current stable ordering,
document summaries run first, then topic combinations, then report assembly.

Source text is encoded as JSON in prompts to preserve document boundaries. Topic
combination receives only the relevant summaries, not original full documents.
Input text is treated as source material, but this is not a security boundary
against every possible instruction embedded in a document. Empty groups produce a
fixed explanation in Go. The presentation task also runs in Go, without inference.

The loader never opens `expected_assignments.json`. It accepts a variable number
of documents and topics. Structural validation and expected-label comparison are
distinct: a well-formed assignment can still put a document in the wrong topic.

## ollama: inference transport

The client reuses an HTTP client, sets a timeout, and attaches the workflow context
to every request. Requests use `/api/generate`, `stream: false`, temperature zero,
explicit context and generation limits, and a JSON schema when classifying.

HTTP failures, malformed JSON, backend errors, missing completion, empty output,
and output-limit termination become Go errors. The engine does not silently retry
or accept a truncated summary. No extra warm-up request is made. Server-level
parallelism, model residency, and GPU placement remain Ollama responsibilities.

Reference: [Ollama structured outputs](https://docs.ollama.com/capabilities/structured-outputs).

## Comments and tests

Exported types and functions have Go documentation comments. Additional comments
explain phase boundaries, dependency visibility, and choices that would otherwise
be easy to misinterpret. Tests sit alongside implementation files and exercise
behavior through fake inference or an HTTP test server.
