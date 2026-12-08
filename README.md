# AI Workflows: Parallel Scheduling Strategies for LLM Workflows

Project for *Programação Paralela e Concorrente* (MEI, Faculdade de Ciências,
Universidade de Lisboa). It measures how client-side scheduling choices affect the
makespan of document-analysis workflows. Their tasks mix CPU lexical analysis with calls
to a local language model.

The repository contains:

- a Go engine that runs these workflows as task graphs (DAGs) against a local
  [Ollama](https://ollama.com) server
- the Python tooling that ran a 2,940-run benchmark campaign on it
- the resulting data and the reports

**Final report:** [reports/final_report/Final_report_Tiago_Tremoulet_60470.pdf](reports/final_report/Final_report_Tiago_Tremoulet_60470.pdf)
**How to run everything:** [INSTRUCTIONS.md](INSTRUCTIONS.md)

## What the engine supports

| Dimension | Options | Docs |
| --- | --- | --- |
| Workflow topology | **T1**, fan-out/fan-in: classify and summarise each document, merge per topic (98 tasks, 45 model requests on the 20-document corpus). **T2**, nested hierarchical: chunk documents, summarise chunks, merge per document, then per topic (208 tasks, 135 requests) | [T1](ai_workflows/docs/engine/topology-t1.md), [T2](ai_workflows/docs/engine/topology-t2.md), [diagrams](ai_workflows/docs/topologies.md) |
| Executor (parallel strategy) | `sequential` baseline; `masterWorker` persistent pool, where any free worker takes any ready task; `forkJoin` fixed fork–join, with fixed lanes and explicit region joins; `mapReducer` MapReduce, with keyed stages and a shuffle | [sequential](ai_workflows/docs/engine/sequential.md), [pool](ai_workflows/docs/engine/persistent-pool.md), [fork–join](ai_workflows/docs/engine/fixed-fork-join.md), [MapReduce](ai_workflows/docs/engine/map-reduce.md) |
| Ready-task policy | `fifo`; `criticalPath`, a HEFT-style upward rank computed from a frozen, measured cost profile | [FIFO](ai_workflows/docs/engine/fifo.md), [critical path](ai_workflows/docs/engine/critical-path.md) |
| Concurrency settings | `-workers` (p, worker goroutines); `-inference-limit` (c, model requests in flight); server slots `OLLAMA_NUM_PARALLEL` (q) | [design](ai_workflows/docs/design.md) |
| Workload | CPU branch: tokenisation, TF–IDF vectors, corpus statistics, pairwise cosine similarity, duplicate candidates. Inference branch: classification and summaries with JSON-schema output. A final report joins both | [mixed workload](ai_workflows/docs/mixed-workload.md) |
| Measurement | Timestamps for every task and HTTP request; Ollama token, cache and duration counters; three views (makespan, CPU, backend); versioned run records | [run records](ai_workflows/docs/run-records.md), [measurement strategy](ai_workflows/docs/measurement-strategy.md) |

The engine uses only the Go standard library. Tests run against fake inference servers,
so they need no GPU.

## Results at a glance

On one RTX 3080 with `qwen3:4b-instruct` and 4 server slots (details in
[campaign-results.md](ai_workflows/docs/campaign-results.md)):

1. **Inference concurrency is what matters.** Allowing four model requests in flight
   makes both workflows about 2× faster (T1 1.83–1.88×, T2 1.96–2.07×). With one request
   in flight, no executor or worker count helps.
2. **The persistent pool is the best executor**, 2–5% faster than fork–join and
   MapReduce at c = 4, because it never holds a ready request back.
3. **Policy and worker count do not change makespan.** They do reshape CPU execution
   by orders of magnitude, but CPU work is below 0.05% of the run (per-configuration medians).
4. **More server slots help only a workload that fills them.** At 8 slots and c = 8,
   T2 is 1.21× faster and T1 1.37× slower.
5. **A larger model gains more from concurrency but stays slower.** At c = 4,
   `qwen3:8b` speeds up 2.12×, against 1.95× for the 4B, yet it is still 1.44× slower.

## Repository layout

```text
.
├── README.md                 this file
├── INSTRUCTIONS.md           how to install, run, test, benchmark and rebuild the report
├── mise.toml                 Go version pin
├── ai_workflows/
│   ├── engine/               Go module: CLI (cmd/ai-workflows), executors, policies,
│   │                         workflow graphs, lexical analysis, Ollama client, recorder;
│   │                         tests/ mirrors internal/
│   ├── scripts/              benchmark runner, pilot, cost calibration, analysis,
│   │                         fake Ollama server, Windows host preparation; tests/
│   ├── data/
│   │   ├── examples/         input corpora: 6-document example, 20-document campaign
│   │   │                     corpus (document-analysis-large), stress corpus
│   │   └── costs/            frozen critical-path cost profiles
│   ├── docs/                 design, engine guides, runbook, results, references
│   └── output/               generated runs and benchmarks (ignored by git)
├── reports/
│   ├── project_proposal/     proposal (LaTeX + PDF)
│   ├── preliminary_results/  preliminary report (LaTeX + PDF)
│   ├── final_report/         final report: main.tex, PDF, data/, scripts/, figures/, tables/
│   └── final_template_ppc/   faculty LaTeX template
└── docs/                     course documents (topic proposal, extensions)
```

`reports/final_report/data/` holds the per-run summary data of every experiment, so all
figures and tables can be rebuilt without rerunning anything. The raw per-task traces
(about 7 GB) are not versioned; rerunning a campaign regenerates them.

## Documentation

**Design**
- [Strategy roadmap](ai_workflows/docs/design.md): execution approaches, worker and
  inference concurrency
- [Experimental strategy](ai_workflows/docs/strategy.md): DAGs, configuration grid, and
  synchronization contracts
- [Topology diagrams](ai_workflows/docs/topologies.md): T1 and T2 as Mermaid graphs
- [Mixed CPU/inference workload](ai_workflows/docs/mixed-workload.md)

**Engine**
- [Engine reference](ai_workflows/README.md): flags, task counts, outputs, limits
- [Engine overview](ai_workflows/docs/engine.md) and the
  [code walkthrough](ai_workflows/docs/engine/code-walkthrough.md)
- [Run records](ai_workflows/docs/run-records.md): artifact schema and timing boundaries
- [Testing guide](ai_workflows/engine/tests/README.md)
- [Setup per platform](ai_workflows/docs/setup.md)

**Experiments**
- [Measurement strategy](ai_workflows/docs/measurement-strategy.md): runner, analyzer,
  what makes a run usable
- [Benchmark runbook](ai_workflows/docs/benchmark-runbook.md): the full procedure,
  phases 0–8
- [Pilot findings](ai_workflows/docs/pilot-findings.md) and
  [campaign results](ai_workflows/docs/campaign-results.md)
- [References](ai_workflows/docs/references.md): related papers

## Quick start

With Go and Ollama installed:

```powershell
ollama pull qwen3:4b-instruct
cd ai_workflows/engine
go run ./cmd/ai-workflows -executor masterWorker -topology T1 -workers 8 -inference-limit 4
```

The output lands in `ai_workflows/output/runs/run-*/report.md`. See
[INSTRUCTIONS.md](INSTRUCTIONS.md) for the tests, the benchmark scripts, and the report
rebuild.

## Author

Tiago Tremoulet, MEI, FCUL, 2026. Codex and Claude Code assisted with implementation
and writing; see the final report's statement on the use of AI tools.
