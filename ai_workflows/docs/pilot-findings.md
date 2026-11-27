# Pilot findings and campaign scope decision

This document records what the calibration pilots showed and why the final campaign
measures client inference limits **c = 1 and c = 4 only**. It is written to be quoted
in the final report. Every number comes from the pilot data listed under
[Reproducing these numbers](#reproducing-these-numbers). The final campaign's
results are in [campaign-results.md](campaign-results.md).

## Setup

| Item | Value |
| --- | --- |
| Host | Windows 11, RTX 3080 (10 GB), host prepared with `scripts/bench-env.ps1` |
| Backend | Ollama 0.40.16, `OLLAMA_NUM_PARALLEL=4`, `OLLAMA_MAX_LOADED_MODELS=1`, model resident (7.5 GB VRAM) |
| Model | `qwen3:4b-instruct` (Q4_K_M, digest `0edcdef3…`), context 8192, max 1024 output tokens, temperature 0 |
| Workload | `document-analysis-large` (20 documents, 5 topics). T1: 98 tasks, 45 model requests. T2: 208 tasks, 135 model requests |
| Client | `GOMAXPROCS=8`, FIFO policy, executors masterWorker / forkJoin / mapReducer, workers 4 7 8 16, client limits c = 1 2 4, plus one sequential baseline per topology |
| Pilots | `pilot-large-r1` (1 rep, 74 runs) and `pilot-large-r10` (10 reps, 740 runs, one uninterrupted 10.5 h session) |
| Outcome | 740/740 runs usable; classification accuracy 100% and complete output in every run |

The 10-rep pilot also logged GPU telemetry every 5 s with `nvidia-smi`: SM clock,
memory clock, power, temperature, utilization, and performance state.

## Finding 1: c = 2 gives no reliable benefit on this backend

### What we observed

Makespan per run in seconds, concurrent executors only, n = 120 per cell (3 executors × 4 worker counts × 10 reps):

| Topology | Limit | Median | 5th–95th percentile | Min–max | Median speedup vs sequential |
| --- | --- | --- | --- | --- | --- |
| T1 | c = 1 | 29.7 | 25.7–31.0 | 25.4–31.2 | 0.93 |
| T1 | **c = 2** | **31.0** | **19.6–49.1** | **18.1–52.0** | **0.85** |
| T1 | c = 4 | 16.8 | 12.3–19.2 | 11.7–21.7 | 1.61 |
| T2 | c = 1 | 92.5 | 90.5–94.4 | 88.2–95.3 | 1.00 |
| T2 | **c = 2** | **92.3** | **57.5–122.2** | **56.2–148.6** | **1.11** |
| T2 | c = 4 | 47.3 | 43.5–51.4 | 42.1–53.0 | 1.96 |

Sequential baselines: T1 26.6 s and T2 92.4 s (medians, n = 10).

At c = 2 the median makespan is no better than at c = 1, and the spread is 4–25 times
wider. Workflow-level output throughput agrees:

| | c = 1 | c = 2 | c = 4 |
| --- | --- | --- | --- |
| T1 | 126.6 | 121.3 | 224.6 |
| T2 | 147.3 | 147.7 | 289.4 |

These are output tokens per second of makespan. The width of the 95% CI on speedup at
n = 10 tells the same story. The median width is 0.09 at c = 1, 0.27 at c = 4, and
0.53 at c = 2.

### Why: the backend has two modes at c = 2

Each c = 2 run falls into one of two modes for its whole duration. The workload is the
same in both: the request count is fixed, and output tokens are within ±3%. What
changes is how fast each request generates:

| Topology | Mode (quarter of c = 2 runs) | Generation per stream | SM clock | Power | GPU utilization | Mean makespan |
| --- | --- | --- | --- | --- | --- | --- |
| T1 | slowest quarter | 47 tok/s | 1881 MHz | 248 W | 55% | 45.2 s |
| T1 | fastest quarter | 108 tok/s | 1858 MHz | 292 W | 75% | 22.4 s |
| T2 | slowest quarter | 64 tok/s | 1882 MHz | 267 W | 62% | 116.2 s |
| T2 | fastest quarter | 134 tok/s | 1839 MHz | 307 W | 82% | 59.3 s |

For reference, one stream generates at about 166–168 tok/s at c = 1, and each of four
streams at about 78–85 tok/s at c = 4.

In the slow mode the GPU is **not throttled**. Its clock is slightly higher, and it
stayed in compute state P2 at no more than 65 °C. Power and utilization drop, so the
GPU is idle part of the time and the stall is on the software side, in Ollama's or
llama.cpp's handling of two concurrent sequences. In slow mode the combined generation
rate of the two streams (about 95–130 tok/s) is *below* a single stream at c = 1
(about 167 tok/s).

### The slow mode is not caused by the schedulers under test

The slow mode affected 68% of c = 2 runs (162/240), spread evenly across every
dimension the campaign varies:

| By | Share of c = 2 runs in slow mode |
| --- | --- |
| Executor | masterWorker 53/80, forkJoin 51/80, mapReducer 58/80 |
| Workers | p = 4: 46/60, p = 7: 38/60, p = 8: 39/60, p = 16: 39/60 |
| Round | 13–20 of 24 in every one of the 10 rounds |
| Limit of the previous run | c = 1: 49/78, c = 2: 56/85, c = 4: 57/77 |

The mode has some memory on the server side. A c = 2 run that follows a slow c = 2 run
is slow 75% of the time (48/64), against 38% (8/21) after a fast one. The randomized
round order spreads this across configurations, so it does not favour any of them.

### Decision

c = 2 is **dropped from the final campaign**. The final campaign uses limits 1 and 4
under the same server setting, `OLLAMA_NUM_PARALLEL=4`.

| Matrix | Configurations | Runs at 30 reps | Estimated time |
| --- | --- | --- | --- |
| c = 1 2 4 | 146 | 4,380 | about 64 h, plus up to 11 h of supplemental rounds |
| **c = 1 4** | **98** | **2,940** | **about 43 h, plus up to 7 h of supplemental rounds** |

The reasons:

1. At c = 2 the client limit does not control throughput. A backend mode the
   application cannot see or influence does, so comparing executors, policies, or
   worker counts at c = 2 would mostly measure that mode.
2. The two limits that remain bracket the question cleanly. c = 1 is serialized
   inference with tight spread. c = 4 is the setting where concurrency pays off,
   with a speedup of about 1.6× on T1 and about 2× on T2, and moderate spread.
3. The saved third of the run time is spent on 30 repetitions of configurations that
   can actually be distinguished.

**How to phrase this in the report:** this is a property of this backend
configuration (Ollama 0.40.16, four server slots, one RTX 3080), not of two-way
concurrency in general. The fast mode shows that c = 2 *can* reach 1.3–1.6× the
throughput of a single stream (2 × 108–134 tok/s against about 167). It only did so in
about a third of runs, unpredictably. The pilot data remains available as evidence
(see below).

## Finding 2: prompt-cache reuse makes T1 bimodal, even at c = 1

T1 classification and summary prompts share long prefixes. With four server slots,
the backend reuses a cached prefix only when a request lands in a slot that holds it.

| T1, c = 1 (130 runs including sequential) | High cache reuse | Low cache reuse |
| --- | --- | --- |
| Runs | 59 | 71 (55%) |
| Cached share of prompt tokens | 0.93–0.999 | 0.08–0.21 |
| Prompt evaluation per run | 0.7 s | 5.2 s |
| Median makespan | 26.2 s | 30.4 s |

The sequential baseline is affected too, in 4 of its 10 runs. This explains why T1
concurrent executors at c = 1 measured slightly *slower* than sequential (0.93×): it
reflects cache luck, not scheduling overhead. T2 is not affected in the same way. Its
cache share stays between 0.20 and 0.38 in every run.

**Consequence:** cache reuse is recorded per run (`ollama_cached_prompt_tokens_per_prompt_token`
in `runs.csv`) and must be reported next to T1 timings at c = 1. Paired, randomized
rounds and 30 repetitions keep the comparison fair. Cache reuse is a backend outcome
and is not filtered out.

## Finding 3: the cost profile holds across limits

The frozen profile
[`data/costs/qwen3-4b-instruct-document-analysis-large-sequential-v1.json`](../data/costs/qwen3-4b-instruct-document-analysis-large-sequential-v1.json)
was derived from the pilot's sequential runs. Its sidecar includes a sensitivity table:
concurrent inference time divided by sequential inference time, per family.

| Limit | chunk | classify | combine | document-group | summarize | topic-group |
| --- | --- | --- | --- | --- | --- | --- |
| c = 1 | 1.00 | 1.04 | 1.03 | 1.02 | 1.02 | 0.99 |
| c = 4 | 1.95 | 2.97 | 1.82 | 1.88 | 1.94 | 1.89 |

At c = 1 the profile matches exactly. At c = 4 every inference family slows down
together under shared-GPU contention, by about 1.8–2.0×, so their relative order is
preserved. CPU families stay about three orders of magnitude cheaper. The one shift is
`classify`, which inflates by 3.0×. Under contention, classification is relatively more
expensive than the profile assumes, so critical-path ranks slightly under-weight it.
Mention this when interpreting criticalPath results at c = 4.

## Other checks that passed

- **Health:** no failures, timeouts, or interruptions in 814 pilot runs. The binary,
  model digest, backend version, and corpus were identical throughout.
- **Residency:** the model stayed loaded before every run, with load times of 0.2–0.7 s.
- **Concurrency limits:** peak in-flight HTTP requests always equalled the configured
  limit.
- **Harness overhead:** process start-up adds about 0.14 s per run, outside the
  measured interval. The gap between runs is about 0.05 s.
- **Host:** the backend is reached at `127.0.0.1`. On this host `localhost` resolves to
  `::1` first, which cost the Python harness about 2 s per probe. The Go engine was
  not affected.

## Reproducing these numbers

The pilot artifacts are local (`output/` is not versioned):

- `output/benchmarks/pilot-large-r10/`: `runs.csv`, `campaign.json`, `sessions.jsonl`,
  per-run `run.json` / `results.json`, and `analysis/` (report, summary, comparisons,
  figures)
- `output/benchmarks/pilot-large-r10-gpu.csv`: GPU telemetry every 5 s
- `output/benchmarks/pilot-large-r1/`: the 1-rep fit check

Archive these folders with the final campaign so the report's appendix can cite them.
Regenerate the pilot analysis with:

```powershell
.venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\pilot-large-r10\runs.csv
```

Generation speed per stream is `ollama_backend_output_tokens /
ollama_backend_output_duration_ns`. The GPU columns were joined to runs by each run's
`started_at`/`finished_at` interval.
