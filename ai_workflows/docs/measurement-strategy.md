# Measuring workflow performance

Use workflow makespan to compare executors within the same topology. Run with
`-metrics` to collect it. This enables the in-memory recorder and suppresses
live task output. The configuration and timing summaries print after artifact
finalization. Without the flag, the CLI shows live task progress and leaves
elapsed-time fields null.

The [performance review](metrics/README.md) summarizes the pilots and explains
which comparisons support conclusions about inference concurrency and cache reuse.

## Pilot runner

From the `ai_workflows` directory that contains `engine/`, use Python 3.8+
and Go to run a pilot. Use a new output directory for each campaign.

```sh
python3 scripts/pilot-benchmark.py --output output/pilots/t1-executors \
  --topology T1 --rounds 3 --workers 4

python3 scripts/pilot-benchmark.py --output output/pilots/t1-pool-sweep \
  --topology T1 --rounds 3 --workers 4 \
  --sweep-executor masterWorker --inference-limits 1 2 4

python3 scripts/pilot-benchmark.py --output output/pilots/t1-policy \
  --topology T1 --rounds 3 --workers 4 --parallel-inference-limit 2 \
  --sweep-policy forkJoin --cost-profile data/costs/development.json
```

`--policy fifo|criticalPath` sets the ready policy for the concurrent cases.
`criticalPath`, including `--sweep-policy`, requires `--cost-profile`, which is
forwarded to every critical-path run. Sequential always runs FIFO with one
worker and one inference slot. Run topology or worker-count sweeps as separate
pilot outputs with `--topology` and `--workers`. Each attempt and summary row
records its effective configuration, so separate outputs can be compared
directly.

To inspect the schema without a live model, start the deterministic fake backend
and point the pilot at it. Its timings are synthetic and say nothing about model
performance.

```sh
python3 scripts/fake_ollama.py --port 11497 --delay-ms 5 &
python3 scripts/pilot-benchmark.py --output /tmp/pilot-smoke --rounds 2 \
  --model fake --ollama-url http://127.0.0.1:11497 --parallel-inference-limit 2
```

The runner builds one binary per campaign and runs one CLI process at a time.
It shuffles each round with a recorded seed. The executor comparison uses FIFO
and defaults to one client inference slot across all four executors.
`--parallel-inference-limit` sets the same client limit for the three concurrent
executors while keeping sequential at one worker and one inference slot.
Use the fixed-limit comparison to study scheduling under the same admission
limit. Use the mixed-limit comparison to measure end-to-end gains over
sequential and compare the three concurrent executors under identical limits.
The sweep holds executor and worker count fixed. Use `--dataset`, `--model`, and
`--ollama-url` to set common inputs explicitly.

Each attempt keeps its console log and any run artifacts. The
`pilot-summary.json` file stores commands, outcomes, median makespans, IQRs, and
speedups from matched rounds. Each case also gets a `configuration` (topology,
executor, policy, workers, inference limit, declared server parallelism, cost
profile, instrumentation) and `views` with `cpu_lexical`, `ollama`, and `global`
entries. Each view metric is `{usable_runs, median_of_runs, iqr_of_runs}` computed
from per-run values. For example, `http_elapsed_p95_ns` is the median of the
per-run HTTP p95 values. Unavailable values are excluded rather than counted as
zero. JSON values stay in nanoseconds. `pilot-summary.md` shows the same tables
side by side, with CPU in µs or ms and Ollama and global values in ms or s.

The pilot accepts both instrumentation identifiers. `v1` records keep their
makespan, global timings, and flat request and backend counts. Measurements that
only exist in `v2` (the breakdown and preparation spans) show as unavailable. It flags differences in recorded controls, observed
residency, assignments, task counts by family, request counts, prompt hashes,
and token totals when coverage is complete. Policy and cost profile are part of
the case configuration, not the controls. A difference in cached prompt tokens is
listed under `audit`, because a policy may legitimately change cache reuse. The
run stays in the view statistics. Unknown residency or incomplete token coverage is
flagged separately. Speedup uses matching rounds against sequential, or against
limit 1 for a sweep, and is null when no rounds match. A workload mismatch stays
visible even when the CLI run succeeded.

The default residency mode is `uncontrolled`. Set `--expect-residency resident`
or `--expect-residency unloaded` to require the recorded state before each workflow.
Arrange that state before running. The runner only checks it. Failed or
ineligible attempts remain in the output and cause a nonzero exit status.

These campaigns are marked `purpose: "pilot"` and
`for_final_verdict: false` in the summary. Use them to check the procedure
on the current machine. Keep the final comparison on the intended benchmark
host under controlled load, with output quality checked separately.

## Run a matched comparison

Build one binary from the engine directory and use it for every repetition.
For example, compare sequential and the worker pool on T1 with FIFO and one
inference slot.

```sh
go build -o /tmp/ai-workflows-bench ./cmd/ai-workflows
/tmp/ai-workflows-bench -metrics -topology T1 -policy fifo -executor sequential -workers 1 -inference-limit 1
/tmp/ai-workflows-bench -metrics -topology T1 -policy fifo -executor masterWorker -workers 4 -inference-limit 1
```

1. **Fix the workload.** Use the same corpus, topics, topology, lexical settings,
   chunk and grouping settings, prompt version, model digest, and generation
   settings. Test T1 and T2 separately. When comparing critical-path policies,
   keep the cost profile fixed and record it.
2. **Fix the environment.** Keep the client and backend hosts, `GOMAXPROCS`,
   Ollama version and server settings, and competing load comparable. Record
   backend parallelism separately if you configure it. The workflow's admission
   limit is distinct from the server's capacity.
3. **Control model residency.** Choose and document a warm or cold protocol.
   For warm runs, perform the same untimed warm-up before each measured run.
   For cold runs, verify the model is unloaded before each repetition. Keep
   warm and cold results separate and check the pre-workflow residency
   observation and reported model load time. The CLI itself does not warm up or
   unload the model.
4. **Repeat in mixed order.** Run each configuration once per round and vary the
   order between rounds so drift in load or temperature is less likely to favor
   one executor. Keep the manifests and results. Record failed or canceled
   attempts separately and apply the same output quality checks to each
   configuration.
5. **Check that the work matches.** Compare task counts by family, assignments,
   inference attempts, and reported prompt and output tokens. Generated outputs
   can differ even with the same inputs and settings. Report workload differences
   when interpreting speedup. Check usage coverage before treating token sums as
   totals.

After the fixed-admission comparison, run a separate sweep of inference limits
with enough workers to reach each limit. This tests whether increasing the
number of in-flight requests improves throughput on the chosen backend.

## Read the measurements

| Field | Use |
| --- | --- |
| `workflow_makespan_ns` | Primary comparison. Starts at workflow entry and includes validation, graph construction, scheduling, task work, inference waits, and report construction. Ends at final report publication for sequential execution and at worker join for concurrent execution. |
| `setup_ns`, `artifact_save_ns` | Diagnose input preparation and output persistence separately from the primary comparison. |
| `time_to_failure_ns` | Analyze failures and cancellations separately from successful makespan. |
| Task and request timings | Explain scheduling delays and expensive work. Concurrent durations overlap. Their sums are wall-time totals across observations, not CPU time, GPU time, or utilization. |
| Backend usage | Explain model load, prompt processing, and generation when Ollama reports those fields. Check how many requests reported each field. |

### Read the three views

Each measured `run.json` has `metrics.breakdown` with three independent views.
The [run-record guide](run-records.md#metric-views-metricsbreakdown) defines
every field. This worked example comes from a fake-backend T2 smoke run
(`masterWorker`, 4 workers, inference limit 2, 6 documents). The timings are
synthetic and show how to read the fields, not how fast anything is.

| View | Values | Reading |
| --- | --- | --- |
| CPU/lexical | `task_run_wall_sum_ns` 920,249; `task_run_active_wall_ns` 614,334; `peak_concurrent_tasks` 4 | 18 CPU tasks ran 0.92 ms in total but overlapped, so CPU work was active for 0.61 ms of wall time. |
| CPU/lexical | `source_lexical_ready_ns` 527,333; `lexical_report_ready_ns` 19,910,417 | Source lexical work was done after 0.53 ms. The lexical report waited about 19 ms more, for classification and membership before the per-topic `terms` tasks. |
| CPU/lexical | `lexical_prepare` sum 323,043 (6 samples); `t2_document_plan` sum 72,418 (6 samples) | T2 chunk planning is reported separately, so T1 and T2 preparation can be compared on `lexical_prepare` alone. |
| Ollama | 29 calls; `http_elapsed_ns` p50 6,549,708; `http_intervals.active_wall_ns` 97,227,459; `peak_concurrent` 2 | HTTP was in flight for 97.2 ms, with at most two calls at once (the inference limit). |
| Ollama | `inference_capacity_wait_ns` sum 467,306,544 | Summed across tasks, ready inference tasks waited 467 ms for an admission slot. The waits overlap, so this sum is larger than makespan. |
| Ollama | `prompt_tokens` 12,211 (29/29 reported); `cached_prompt_tokens` null (0/29) | Token totals are complete. Cache reuse is unavailable, so no cache ratio is computed. |
| Global | `workflow_makespan_ns` 97,630,250; `cpu_task_active_wall_ns` 614,334; `http_active_wall_ns` 97,227,459; 53/53 tasks; 15 pairs; 6 assignments | Place makespan next to the active times rather than stacking them. Here the run was almost entirely HTTP-bound. |

### Four comparisons

| Question | Vary | Hold fixed or audit |
| --- | --- | --- |
| What changes between T1 and T2? | `--topology`, as separate pilot outputs | Same corpus, model, executor, policy, workers, and inference limits. Report the change in request counts, tokens, and `lexical_prepare` and `t2_document_plan` work next to elapsed ratios. T2 does different logical work, so the ratio is not a scheduler speedup. |
| What changes with the execution strategy? | sequential, `masterWorker`, `forkJoin`, `mapReducer` (default pilot) | Same topology and workload. Match workers and inference limits across the concurrent cases. If sequential has a lower inference limit, label its speedup as a comparison of full configurations. |
| What changes with the policy? | `fifo` vs `criticalPath` (`--sweep-policy`) | Same concurrent executor, topology, workers, and inference limit. Record the frozen cost profile. Audit prompt hashes, cache reuse, and output tokens. |
| What changes with workers? | `--workers` within one concurrent executor, as separate outputs | Hold the client inference limit and Ollama server settings fixed. Run an inference-limit sweep separately if needed. |

For CPU scaling, use a deterministic generator and a larger lexical fixture so
CPU work is long enough to measure. For live Ollama comparisons, run serial,
randomized repetitions with a documented warm-up protocol. Audit model
residency, cache reuse, prompt hashes, output tokens, and assignments. Keep runs
with workload differences visible for end-to-end analysis, and note the
difference when interpreting scheduler timings.

Report the number of successful repetitions, median makespan, and interquartile
range for each configuration. Define speedup as the sequential median makespan
divided by the concurrent median makespan on the matched workload. When reporting
speedup per configured worker, label it as such. Workers may be blocked on
inference, so that ratio does not measure CPU utilization.

## Check instrumentation overhead

Full metrics include clock reads, mutex acquisition, event recording, and
per-request prompt hashing. Those costs are inside the measured workflow and
can matter when tasks are short. Keep instrumentation identical across the
executor runs you compare. Ordinary runs also print per-task progress, so
comparing them to `-metrics` runs changes two things at once.

From `engine/`, compare recorder-on and recorder-off sub-benchmarks for each
executor with a fixed dataset and deterministic generator.

```sh
go test ./tests/internal/analysis -run '^$' -bench '^BenchmarkRecorderOverhead$' -count=5
```

`-metrics` runs record `instrumentation: "task-and-request-wall-events-v2"`.
v2 adds two preparation spans inside each `prepare:<id>` task, which means two
extra clock reads per span inside the timed workflow. Compare the same benchmark
on the previous commit to measure that change. Snapshot and breakdown
construction happen after the workflow and are measured separately:

```sh
go test ./tests/internal/analysis -run '^$' -bench '^BenchmarkSnapshotSummary$' -benchmem
```

Both modes use the same outer `RunConfigured` timing boundary and disable live
progress. The timer includes result collection. The fixture exercises workflow
recording without HTTP, so this benchmark does not measure Ollama request
observation or prompt hashing. If recorder overhead materially changes the
comparison, a quiet makespan-only mode remains a possible follow-up.

See the [run-record guide](run-records.md) for the persisted fields and the
[code walkthrough](engine/code-walkthrough.md#7-shared-metrics-events-clocks-ownership-and-aggregates)
for the timing hooks.
