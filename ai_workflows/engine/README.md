# Go engine

This directory is the Go module root. `cmd/` contains the executable entry point,
`internal/` contains production packages, and `tests/` mirrors their structure.
The module is `ai_workflows`. [main.go](cmd/ai-workflows/main.go) handles
process exit, and [run.go](cmd/ai-workflows/run.go) owns the CLI lifecycle.

Run these commands from this directory:

```sh
go run ./cmd/ai-workflows -executor sequential -topology T1
go run ./cmd/ai-workflows -executor sequential -topology T2
go test ./...
go vet ./...
```

Default inputs are in `../data/examples/document-analysis`; successful runs go
to `../output/runs/run-*`. Paths resolve from the working directory, including
when running a compiled executable. Pass explicit `-dataset` and `-output` paths
when running from another location.

Each started workflow has a `run.json` configuration/metrics/outcome record;
successful workflows also save `results.json` and `report.md`. See the
[run-record guide](../docs/run-records.md) for timing boundaries and failure handling.

Build on Windows:

```powershell
go build -o ../output/bin/ai-workflows.exe ./cmd/ai-workflows
..\output\bin\ai-workflows.exe -executor sequential -topology T1
```

Build on Linux or macOS:

```sh
go build -o ../output/bin/ai-workflows ./cmd/ai-workflows
../output/bin/ai-workflows -executor sequential -topology T1
```

See the [project README](../README.md) for all flags and behavior,
the [complete code walkthrough](../docs/engine/code-walkthrough.md) for the normal
program flow, every package, and both sequential topology implementations,
the [setup guide](../docs/setup.md) for platform installation,
the [internal package guide](internal/README.md) for implementation boundaries,
and the [testing guide](tests/README.md) for fixtures and coverage commands.

## Concurrent executors

```sh
go run ./cmd/ai-workflows -executor masterWorker -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor forkJoin -topology T2 -workers 4 -inference-limit 2
```

Both topologies work with all concurrent executors. The [persistent pool](../docs/engine/persistent-pool.md)
supports FIFO and criticalPath; [fixed fork-join](../docs/engine/fixed-fork-join.md)
supports FIFO and criticalPath with frozen branch lanes and explicit region joins.
For every concurrent executor, criticalPath requires `-policy criticalPath` plus
`-cost-profile ../data/costs/development.json` (illustrative, unmeasured costs).


```sh
go run ./cmd/ai-workflows -executor mapReducer -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor mapReducer -topology T2 -workers 4 -inference-limit 2
```

The [MapReduce guide](../docs/engine/map-reduce.md) covers FIFO/criticalPath,
persistent workers, explicit stages, keyed shuffle and reduction input isolation.
