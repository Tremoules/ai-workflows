# AI Workflows

PPC (Programação Paralela e Concorrente) project exploring scheduling strategies
for AI workflows. The current implementation is sequential and persistent-pool Go executors using
local Ollama inference and CPU lexical analysis. Mixed T1 and T2 sequential
references are implemented; persistent worker pool supports both topologies; remaining schedulers and experiments are future work.

## Start here

- [Executor README](ai_workflows/README.md): functionality, configuration, and tests.
- [Testing guide](ai_workflows/engine/tests/README.md): mirrored test layout, suite selection,
  fixtures, and coverage commands.
- [Setup and run guide](ai_workflows/docs/setup.md): Windows, Debian, Arch Linux,
  and macOS installation and execution.
- [Engine overview](ai_workflows/docs/engine.md): shared architecture, contracts,
  and the index of implementation guides.
- [Complete code walkthrough](ai_workflows/docs/engine/code-walkthrough.md): detailed
  shared main, all packages, sequential T1/T2, metrics, persistence, and source indexes.
- [Sequential T1 guide](ai_workflows/docs/engine/sequential-t1.md): concrete task
  flow, configuration, source references, and current limits.
- [Sequential T2 guide](ai_workflows/docs/engine/sequential-t2.md): explicit chunk
  planning, bounded classification, and hierarchical document/topic reductions.
- [Strategy roadmap](ai_workflows/docs/design.md): execution approaches, worker
  and inference concurrency, and measurements guided by Gustavo's tips.
- [Agreed experimental strategy](ai_workflows/docs/strategy.md): selected DAGs,
  all-strategy comparison, synchronization contracts, worker grid, and model pilots.
- [DAG visualizations](ai_workflows/docs/topologies.md): editable Mermaid graphs
  showing both topologies, classification pipelining, and local aggregation joins.
- [Mixed CPU/inference workload](ai_workflows/docs/mixed-workload.md): implemented
  lexical analysis, useful report fields, task resources, and CPU/inference overlap.
- [Run records](ai_workflows/docs/run-records.md): configuration and metrics
  artifacts, timing boundaries, failure persistence, and comparison rules.
- [Example dataset](ai_workflows/data/examples/document-analysis/README.md): six
  synthetic documents across three topics, with a separate classification key.

## Repository layout

| Location | Contents |
| --- | --- |
| `ai_workflows/` | Documentation, Go engine, input data, and generated output |
| `project_proposal/` | LaTeX proposal sources and bibliography |
| Root PDF files | Proposal and project reference documents |
| `gustavo_tips.txt` | Project feedback notes |
| `steps.txt` | Original local setup notes; use the setup guide for current instructions |
| `prints/` | Setup screenshots |

Generated Go executables, run reports, and LaTeX compilation artifacts are ignored
by Git. Original PDFs at the repository root remain versioned.

## Quick run

After installing Go and Ollama using the setup guide, start Ollama and run these
commands from the repository root on any supported platform:

```sh
ollama pull qwen3:4b-instruct
cd ai_workflows/engine
go run ./cmd/ai-workflows -executor sequential -topology T1
```

The complete mixed T1/T2 workflows run one task at a time and save AI topic
summaries, important terms, lexical overlap, and potential duplicate candidates,
plus typed task results under `ai_workflows/output/runs/run-*/`. Select T2 with
`go run ./cmd/ai-workflows -executor sequential -topology T2` from the module directory.

## Development checks

Run from `ai_workflows/engine/`:

```sh
go test ./...
go vet ./...
go build -o ../output/bin/ai-workflows ./cmd/ai-workflows
```

The project title is **AI Workflows**. A suitable future hosted repository name is
`ai-workflows`; the local checkout folder can remain `project`.
