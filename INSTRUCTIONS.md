# Instructions

Step-by-step commands for everything in this repository: running the workflow engine,
testing it, reproducing the benchmark campaign with the Python scripts, and rebuilding the
final report. For what the project is and how the repository is organised, see the
[README](README.md).

Commands are written for PowerShell on Windows, the platform the measurements used.
On Linux or macOS, use `/` instead of `\` in paths and `.venv/bin/python` instead of
`.venv\Scripts\python`; everything else is the same.

| I want to… | Go to | Needs a GPU? | Time |
| --- | --- | --- | --- |
| Rebuild the report's figures, tables and PDF from the included data | [6](#6-rebuild-the-final-report) | No | minutes |
| Run the engine once on a workflow | [2](#2-run-the-workflow-engine) | Yes (Ollama) | 15–90 s per run |
| Run the tests | [3](#3-run-the-tests-no-gpu) | No | about a minute |
| Try the benchmark pipeline end to end without a model | [3.3](#33-smoke-run-with-the-fake-ollama-server) | No | minutes |
| Reproduce the measured campaign | [4](#4-reproduce-the-measurements) and [5](#5-analyze-a-campaign) | Yes | about 36 h |

## Contents

1. [Install](#1-install)
2. [Run the workflow engine](#2-run-the-workflow-engine)
3. [Run the tests (no GPU)](#3-run-the-tests-no-gpu)
4. [Reproduce the measurements](#4-reproduce-the-measurements)
5. [Analyze a campaign](#5-analyze-a-campaign)
6. [Rebuild the final report](#6-rebuild-the-final-report)
7. [Measured setup and expected durations](#7-measured-setup-and-expected-durations)

---

## 1. Install

| Tool | Version | Needed for |
| --- | --- | --- |
| [Go](https://go.dev/dl/) | 1.27.2 or newer (`mise.toml` pins 1.27.3) | the engine |
| [Ollama](https://ollama.com/download) | 0.40.16 was measured; 0.40.18 crashed the GPU on the test host | running workflows on a real model |
| Python | 3.8 or newer | benchmark runner (standard library only) and analysis |
| pandas, numpy, matplotlib | see `ai_workflows/scripts/requirements-analysis.txt` | analysis scripts and the report figures |
| LaTeX with `latexmk` | MiKTeX or TeX Live | the report PDF |

Per-platform installation of Go and Ollama (Windows, Debian, Arch Linux, macOS) is in
[ai_workflows/docs/setup.md](ai_workflows/docs/setup.md).

Download the model used in every experiment (2.5 GB):

```powershell
ollama pull qwen3:4b-instruct
```

Create the Python environment, from the `ai_workflows` folder:

```powershell
cd ai_workflows
python -m venv .venv
.venv\Scripts\python -m pip install -r scripts\requirements-analysis.txt
```

Check the toolchain:

```powershell
go version
ollama --version
.venv\Scripts\python --version
```

## 2. Run the workflow engine

The Go module is `ai_workflows/engine`; run every `go` command from there. Ollama must be
running (`ollama serve`, or the desktop app).

```powershell
cd ai_workflows\engine
```

### 2.1 First run

```powershell
go run ./cmd/ai-workflows -executor sequential -topology T1
go run ./cmd/ai-workflows -executor sequential -topology T2
```

These use the small six-document example dataset. Each successful run writes a new
folder `ai_workflows/output/runs/run-*/` with:

- `report.md`: AI topic summaries plus the CPU lexical findings (important terms, overlap,
  potential duplicates)
- `results.json`: typed output of every task, the resolved task graph and execution order
- `run.json`: all settings, input hashes, environment, timings and counters

### 2.2 The experiment dataset

The measurements use the 20-document, five-topic corpus:

```powershell
go run ./cmd/ai-workflows -dataset ../data/examples/document-analysis-large -topology T1
```

### 2.3 Executors, workers and the inference limit

Pick an executor with `-executor`. `-workers` sets the worker goroutines (`p`) and
`-inference-limit` the model requests allowed in flight (`c`).

```powershell
go run ./cmd/ai-workflows -dataset ../data/examples/document-analysis-large -topology T1 -executor masterWorker -workers 16 -inference-limit 4
go run ./cmd/ai-workflows -dataset ../data/examples/document-analysis-large -topology T2 -executor forkJoin -workers 8 -inference-limit 4
go run ./cmd/ai-workflows -dataset ../data/examples/document-analysis-large -topology T2 -executor mapReducer -workers 7 -inference-limit 4
```

| Executor flag | Name in the report |
| --- | --- |
| `sequential` | Sequential baseline (requires `-workers 1 -inference-limit 1`) |
| `masterWorker` | Persistent pool |
| `forkJoin` | Fixed fork–join |
| `mapReducer` | MapReduce |

The inference limit only helps if the Ollama server has as many slots. Set
`OLLAMA_NUM_PARALLEL=4` before starting Ollama to match the campaign.

### 2.4 Critical-path policy

`-policy criticalPath` needs a frozen cost profile. The campaign's measured profile:

```powershell
go run ./cmd/ai-workflows -dataset ../data/examples/document-analysis-large -topology T2 -executor masterWorker -workers 7 -inference-limit 4 -policy criticalPath -cost-profile ../data/costs/qwen3-4b-instruct-document-analysis-large-sequential-v1.json
```

`../data/costs/development.json` is an illustrative profile for trying the policy on the
small dataset.

### 2.5 Measurement mode and other options

- `-metrics`: collect task and request timings and traces, and turn off live task output.
- `-model qwen3:8b -think false`: use another model, with reasoning disabled.
- `-context`, `-max-tokens`, `-timeout`: generation settings. The defaults (8192, 1024 and
  5m) are the ones measured.
- `-help`: list every flag.

The full flag table, task counts and limits are in the
[engine reference](ai_workflows/README.md#configuration).

### 2.6 Build a binary

```powershell
go build -o ../output/bin/ai-workflows.exe ./cmd/ai-workflows
..\output\bin\ai-workflows.exe -executor masterWorker -topology T1 -workers 8 -inference-limit 4
```

## 3. Run the tests (no GPU)

The tests use fake inference servers and need neither Ollama nor a model.

### 3.1 Engine

From `ai_workflows/engine`:

```powershell
go test ./...
go vet ./...
```

Tests live under `engine/tests/`, mirroring the production packages; see the
[testing guide](ai_workflows/engine/tests/README.md). HTTP tests use loopback networking.

### 3.2 Python scripts

From `ai_workflows`:

```powershell
.venv\Scripts\python -m unittest discover -s scripts\tests
```

### 3.3 Smoke run with the fake Ollama server

`scripts/fake_ollama.py` answers the engine's Ollama requests with canned responses, so
the whole pipeline (engine, runner, analysis) can be tried on any machine. Its timings
mean nothing. From `ai_workflows`, start it in one terminal:

```powershell
.venv\Scripts\python scripts\fake_ollama.py --port 11435
```

and in another, run the engine against it:

```powershell
cd engine
go run ./cmd/ai-workflows -ollama-url http://127.0.0.1:11435 -executor masterWorker -workers 4 -inference-limit 4 -metrics
```

or a two-repetition smoke campaign with the runner, from `ai_workflows`:

```powershell
python scripts\run-benchmarks.py --purpose smoke --repetitions 2 --topologies T1 --executors masterWorker --policies fifo --workers 4 --inference-limits 1 4 --ollama-url http://127.0.0.1:11435 --model fake:latest --expect-residency uncontrolled --dataset data\examples\document-analysis --declared-server-parallelism unknown --campaign-id smoke-fake
```

## 4. Reproduce the measurements

The complete procedure, with the checks done between phases, is the
[benchmark runbook](ai_workflows/docs/benchmark-runbook.md). This section lists the
commands. Run them from the `ai_workflows` folder.

### 4.1 Prepare the host (Windows, optional)

`scripts/bench-env.ps1` stops non-essential apps and services, sets the Ollama server
settings, and restarts Ollama. **It closes running applications: save your work first.**
Run it from an administrator PowerShell.

```powershell
.\scripts\bench-env.ps1                              # dry run: shows what it would do
.\scripts\bench-env.ps1 -Apply -OllamaParallel 4     # campaign setup: 4 server slots
.\scripts\bench-env.ps1 -Mode Check                  # report remaining load
.\scripts\bench-env.ps1 -Mode Restore -Apply         # bring everything back
```

On other systems, close other GPU and CPU work and start Ollama with
`OLLAMA_NUM_PARALLEL=4` and `OLLAMA_MAX_LOADED_MODELS=1`.

### 4.2 The benchmark runner: `run-benchmarks.py`

It builds the engine once, runs a seeded, randomized schedule of configurations ×
repetitions one at a time, warms up the model, checks every run, and writes
`output/benchmarks/<campaign-id>/` with `runs.csv`, one row per run. It is resumable and
uses only the Python standard library.

Preview any campaign without running it (prints the matrix, run count and ETA):

```powershell
python scripts\run-benchmarks.py --dry-run --inference-limits 1 4 --dataset data\examples\document-analysis-large --cost-profile data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.json
```

**Main campaign** (98 configurations × 30 rounds = 2,940 runs, about 36 h):

```powershell
python scripts\run-benchmarks.py --inference-limits 1 4 --dataset data\examples\document-analysis-large --cost-profile data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.json --declared-server-parallelism 4 --campaign-id campaign-large-q4
```

Continue after an interruption (finished runs are kept), or rebuild `runs.csv` only:

```powershell
python scripts\run-benchmarks.py --resume output\benchmarks\campaign-large-q4
python scripts\run-benchmarks.py --export-only output\benchmarks\campaign-large-q4
```

**A smaller campaign** of your choice: restrict the matrix with `--topologies`,
`--executors`, `--policies`, `--workers`, `--inference-limits` and `--repetitions`, for
example:

```powershell
python scripts\run-benchmarks.py --purpose pilot --repetitions 5 --topologies T1 --executors masterWorker forkJoin --policies fifo --workers 8 --inference-limits 1 4 --dataset data\examples\document-analysis-large --declared-server-parallelism 4 --campaign-id my-pilot
```

`python scripts\run-benchmarks.py --help` lists every option.

### 4.3 Pilots and cost calibration

The pilots measured limits 1, 2 and 4 with FIFO, and the 10-repetition pilot calibrated
the critical-path cost profile:

```powershell
python scripts\run-benchmarks.py --purpose pilot --repetitions 10 --policies fifo --inference-limits 1 2 4 --dataset data\examples\document-analysis-large --declared-server-parallelism 4 --campaign-id pilot-large-r10
python scripts\calibrate-cost-profile.py --campaign output\benchmarks\pilot-large-r10 --dry-run
python scripts\calibrate-cost-profile.py --campaign output\benchmarks\pilot-large-r10
```

The second command previews the profile; the third writes
`data/costs/<name>.json` and a `.calibration.json` sidecar. The profile used in the
campaign is already committed, so this step is only needed to recalibrate.

`scripts/pilot-benchmark.py` is the earlier, simpler serial comparison of all executors
on one topology. It is kept for the preliminary results:

```powershell
python scripts\pilot-benchmark.py --topology T1 --rounds 3 --workers 4 --parallel-inference-limit 4 --dataset data\examples\document-analysis-large --output output\pilots\quick
```

### 4.4 Follow-up experiments

**Capacity (8 server slots at c = 8)**, runbook [phase 7](ai_workflows/docs/benchmark-runbook.md#7-capacity-experiment-does-c--8-help).
It needs the 8-bit KV cache to fit in 10 GB:

```powershell
.\scripts\bench-env.ps1 -Apply -OllamaParallel 8 -OllamaKvCacheType q8_0
python scripts\run-benchmarks.py --topologies T1 --executors masterWorker --policies fifo --workers 16 --inference-limits 4 8 --dataset data\examples\document-analysis-large --declared-server-parallelism 8 --campaign-id capacity-t1-q8
python scripts\run-benchmarks.py --topologies T2 --executors masterWorker --policies criticalPath --workers 16 --inference-limits 4 8 --dataset data\examples\document-analysis-large --cost-profile data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.json --declared-server-parallelism 8 --campaign-id capacity-t2-q8
```

**Model size (4B against 8B)**, runbook [phase 8](ai_workflows/docs/benchmark-runbook.md#8-model-comparison-does-the-c--4-speedup-depend-on-model-size):

```powershell
ollama pull qwen3:8b
.\scripts\bench-env.ps1 -Apply -OllamaParallel 4 -OllamaKvCacheType q8_0
python scripts\run-benchmarks.py --model qwen3:4b-instruct --campaign-id models-qwen3-4b-instruct --think false --topologies T1 --executors masterWorker --policies fifo --workers 16 --inference-limits 4 --dataset data\examples\document-analysis-large --declared-server-parallelism 4
python scripts\run-benchmarks.py --model qwen3:8b --campaign-id models-qwen3-8b --think false --topologies T1 --executors masterWorker --policies fifo --workers 16 --inference-limits 4 --dataset data\examples\document-analysis-large --declared-server-parallelism 4
```

Check `ollama ps` shows `100% GPU` after the warm-up; a model partly on the CPU invalidates
the timings.

### 4.5 GPU telemetry (optional)

On NVIDIA GPUs, log the GPU every 5 s in a second terminal while a campaign runs:

```powershell
nvidia-smi --query-gpu=timestamp,pstate,clocks.sm,clocks.mem,power.draw,temperature.gpu,utilization.gpu,memory.used --format=csv -l 5 -f output\benchmarks\campaign-large-q4-gpu.csv
```

## 5. Analyze a campaign

From `ai_workflows`, with the analysis environment:

```powershell
.venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\campaign-large-q4\runs.csv
.venv\Scripts\python scripts\analyze-t1-cache.py --csv output\benchmarks\campaign-large-q4\runs.csv
```

They write `output/benchmarks/<campaign-id>/analysis/`:

- `report.md`: completeness, failures, ranking, and the three metric views
- `summary.csv`: one row per configuration
- `comparisons.csv`: paired-round bootstrap ratios with 95% CIs (speedup, executor, policy,
  workers, limit, topology)
- `t1-cache-comparisons.csv`, `t1-cache-summary.csv`: T1 compared within prompt-cache strata
- `figures/`: diagnostic plots

The interpreted results are in
[ai_workflows/docs/campaign-results.md](ai_workflows/docs/campaign-results.md).

## 6. Rebuild the final report

Everything the report needs is in `reports/final_report/`; no benchmark output is
required. From that folder:

```powershell
cd reports\final_report
..\..\ai_workflows\.venv\Scripts\python scripts\make_report_assets.py
latexmk -pdf main.tex
```

`make_report_assets.py` reads only `data/` and regenerates the report's two-panel
figures, each in two layouts (`figures/combined/side_by_side/` for full width and
`figures/combined/stacked/` for one column, each as PDF and 300 dpi PNG; `main.tex` picks
one per figure), and
`tables/*.tex`, including `tables/numbers.tex`, which defines
every computed number the text quotes. It also runs the statistical tests (bootstrap,
Mann–Whitney U, Cliff's δ, Kruskal–Wallis with Holm correction) and lists every rank test,
with its configurations, sample sizes, statistic, raw and Holm-adjusted p-value, Cliff's δ
and decision, in `tables/statistical-tests.csv`. The bootstrap comparisons are in
`data/campaign/comparisons.csv` and `data/campaign/t1-cache-comparisons.csv`.

For slides, every panel of those figures can also be written as its own slide-sized
file (16:9, larger fonts, own title and legend), as PDF and 300 dpi PNG, in
`figures/separate/`. This uses the same data and drawing code and does not touch the tables:

```powershell
..\..\ai_workflows\.venv\Scripts\python scripts\make_slide_figures.py
```

To use a new campaign in the report, copy its `runs.csv` and `analysis/` CSVs into
`data/` under the names listed in
[reports/final_report/data/README.md](reports/final_report/data/README.md), then rerun
both commands.

## 7. Measured setup and expected durations

| Item | Value |
| --- | --- |
| Host | Ryzen 7 5800X (8 cores), RTX 3080 10 GB, Windows 11 |
| Backend | Ollama 0.40.16, `OLLAMA_NUM_PARALLEL=4`, `OLLAMA_MAX_LOADED_MODELS=1`, model resident |
| Model | `qwen3:4b-instruct`, Q4_K_M, context 8192, 1024 output tokens, temperature 0 |
| Client | `GOMAXPROCS=8` (set by the runner) |
| One run | T1: 12–30 s; T2: 43–90 s, depending on the inference limit |
| Main campaign | 2,940 runs, 36.5 h |
| Capacity experiment | 2 × 90 runs, about 2.5 h |
| Model comparison | 2 × 60 runs, about 50 min |

Absolute times depend on the GPU. The comparisons the report draws (speedups, executor
differences, the effect of workers and policy) are ratios within one host and setup.
