# Tests

All Go test files live here, with directories mirroring the application source
tree. Production code stays under `cmd/` and `internal/`; this directory remains
part of the same Go module, with no separate `go.mod` or custom test runner.

```text
tests/
  internal/
    analysis/
      run_test.go          T1 workflow, routing, artifacts, datasets, fake model
      t2_test.go           Chunk plans, local joins, deeper reductions, T1 parity
      executor_test.go     Unavailable/unknown executors fail before execution
    lexical/
      lexical_test.go      Tokenization, TF-IDF, cosine, pair coverage, cancellation
    ollama/
      client_test.go       HTTP contract, response failures, cancellation, budgets
    workflow/
      sequential_test.go   Dependencies, expansion, isolation, failure, cancellation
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
