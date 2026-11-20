# Tests

All Go test files live here, with directories mirroring the application source
tree. Production code stays under `cmd/` and `internal/`; this directory remains
part of the same Go module, with no separate `go.mod` or custom test runner.

```text
tests/
  cmd/
    ai-workflows/
      cli_test.go          Real CLI lifecycle with a fake HTTP backend
  internal/
    analysis/
      run_test.go          T1 workflow, routing, artifacts, datasets, fake model
      t2_test.go           Chunk plans, local joins, deeper reductions, T1 parity
      executor_test.go     Unknown executors fail before execution
      pool_test.go         Pool parity and reusable deterministic model fixture
      priority_test.go     Frozen profiles, future costs, critical-path parity
      forkjoin_test.go     Fixed fork-join T1/T2 parity and regional ownership
      mapreduce_test.go    T1/T2 parity, deep stages, shuffle coverage/order
      breakdown_test.go    Metric views per executor/topology, lexical milestones
      recorder_bench_test.go Recorder overhead and snapshot/breakdown cost
    lexical/
      lexical_test.go      Tokenization, TF-IDF, cosine, pair coverage, cancellation
    ollama/
      client_test.go       HTTP contract, response failures, cancellation, budgets
      observations_test.go Request correlation, optional usage, metadata probes
    metrics/
      recorder_test.go     Timing boundaries, milestones, concurrent snapshots
      summary_test.go      Percentiles, half-open intervals, request/task groups, spans
    runrecord/
      record_test.go       Snapshot agreement, identity, failure/save lifecycle
      breakdown_test.go    Breakdown lifecycle, partial failures, JSON paths
    workflow/
      sequential_test.go   Dependencies, expansion, isolation, failure, cancellation
      pool_test.go         Worker/admission bounds and cancellation shutdown
      priority_test.go     Upward ranks, FIFO ties and priority dispatch
      forkjoin_test.go     Pipeline, fixed lanes, explicit joins, invalid plans
      forkjoin_priority_test.go Priority scope, expansion ranks, policy-error joins
      mapreduce_test.go    Pipeline, stages, keyed routing, invalid plans and cleanup
```

Each suite imports the corresponding `ai_workflows/internal/...` package and
exercises its public API. Keeping tests inside the module permits those imports
under Go's `internal` rules. Separate directories cannot access private helpers;
tests observe preparation plans, task outputs, and dependency descriptors through
the public workflow result instead. Do not export implementation details solely
to make tests compile, copy production algorithms into tests, or introduce source
symlinks/build tricks.

## Run checks

From `ai_workflows/engine/`, on Windows, Linux, or macOS:

```sh
go test ./...
go vet ./...
go build -o ../output/bin/ai-workflows ./cmd/ai-workflows
```

The pilot runner has standard-library Python unit tests (no engine build or
Ollama). From `ai_workflows/`:

```sh
python3 -m unittest discover -s scripts/tests
```

The standard recursive test command discovers every suite. To select tests:

```sh
go test ./tests/...
go test ./tests/internal/analysis -run TestT2
go test ./tests/internal/workflow -v
```

External test directories require an explicit production-package selection when
collecting coverage:

```sh
go test "-coverpkg=./internal/..." ./tests/...
```

Keep the flag argument quoted for consistent PowerShell/native argument parsing.
This reports coverage per test package over the selected production packages;
it is not a single combined project percentage. Without `-coverpkg`, tests in
these separate packages do not report coverage of their imported implementation.

## Fixtures and dependencies

Tests use deterministic fake generators, `t.TempDir()` for generated files, and
loopback HTTP servers. They need Go and local loopback access; no running Ollama,
model download, GPU, or internet connection is required. No test measures model
quality or benchmark speedup.

The CLI integration suite builds a temporary executable using the active Go
installation. It exercises both topologies, HTTP/domain failures, and local budget
rejection, with all output in temporary directories. Collector tests use a
controllable clock; durations are checked by event boundaries rather than sleeps.
On hosts with a suitable C compiler/race runtime, also run:

```sh
go test -race ./tests/...
```

Concurrency checks cover the collector, persistent pool and fixed fork-join,
including publication safety, bounded inference and joined shutdown. The schema-1 manifest's
replacement and persistence-failure tests run on the native host filesystem.

The repository fixture stays in
[examples/document-analysis](../../data/examples/document-analysis/README.md), where it
also serves as the runnable example. Its answer key is read only by tests.
The dataset test resolves that fixture relative to its own package directory,
as Go runs each test package from that directory. Temporary test artifacts are
kept out of normal `../output/runs/` run folders.

Add future suites under the same mirrored tree, for example `tests/cmd/...` or
`tests/internal/<new package>/`. Use `_test.go` for test-only helpers and keep
package-specific fake generators/fixtures alongside their suite. Shared helpers
deserve a separate test-support package only when multiple suites need them.

## Persistent pool

Pool tests use channel handshakes for concurrency/admission bounds, CPU progress, cancellation and joined failure shutdown. T1/T2 parity compares every typed output at worker counts 1, 2, 4 and 8. CLI integration includes both pool topologies. Use the standard race-enabled suite.

## Critical-path tests

Policy tests verify upward ranks, asymmetric ordering, FIFO ties, future tails, missing estimates, rank snapshot ownership and admission bounds under both policies. All concurrent executors/topologies have task-output parity and fake-backend CLI tests,
including profile identity and transition to the complete graph. Shared policy
assertions run against all concurrent executors; fork-join-specific tests cover busy lanes,
future regions, dynamic rank updates and joined shutdown after a forecast error.

## Fixed fork-join

The new workflow suite proves document-pipeline progress, fixed lane ownership,
joined region boundaries, cancellation cleanup and invalid placement/expansion
rejection. Shared admission tests include forkJoin under FIFO and criticalPath. Domain parity covers both
topologies at 1, 2, 4 and 8 workers, under both policies, including multi-level/empty/singleton groups.
CLI tests inspect both topology manifests; collector tests cover region snapshot
ownership and success timing after worker joins. No live model is used.


## MapReduce

Domain parity runs both topologies and policies at 1, 2, 4 and 8 workers against
the exact sequential typed outputs/report. One source is enlarged to require
multiple document reduction levels; fixtures also include topic intermediates,
empty and singleton topics. Tests inspect ordered stages, dependency timings and
canonical complete shuffle coverage. Workflow channel tests prove per-document
pipeline progress, barriers even for independent future-stage tasks, same-key
parallel worker use and bounded inference. Failure tests cover task/cancellation,
forecast/shuffle errors, cross-key reads, repeated/unpublished references and
backward/current-stage expansion. Collector snapshots and all four fake-backend
CLI combinations are covered. Existing pool/fork-join suites remain part of the
full race-enabled run, guarding the extracted coordinator/helpers.
