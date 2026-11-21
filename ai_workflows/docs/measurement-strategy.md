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

## Benchmark campaigns

For the ordered, step-by-step procedure on the benchmark host, follow the
[benchmark runbook](benchmark-runbook.md). This section explains the tools.

`scripts/run-benchmarks.py` runs the full measured matrix. `scripts/analyze-benchmarks.py`
turns its CSV into statistics, figures, and a report. Each campaign is self-contained:

```text
output/benchmarks/<campaign-id>/
  campaign.json    settings, matrix, exclusions, fingerprints, ranking rule, completion
  schedule.json    seeded rounds; every round runs every configuration once
  sessions.jsonl   session starts, warm-ups, restarts, supplemental rounds
  bin/             the single binary built for the campaign
  warmups/         warm-up artifacts per session
  runs/<slot>-<config>-a<n>/   command.json, console.log, attempt.json, run-*/
  runs.csv         one row per measured attempt, rebuilt from runs/
  analysis/        summary.csv, comparisons.csv, report.md, figures/
```

The runner uses only the standard library. The analyzer needs pandas, numpy, and
matplotlib in a project venv:

```sh
python -m venv .venv
.venv/Scripts/python -m pip install -r scripts/requirements-analysis.txt   # Windows
.venv/bin/python -m pip install -r scripts/requirements-analysis.txt       # Linux/macOS
```

### Plan and estimate

The default matrix is T1 and T2, the three concurrent executors, both policies,
workers `4 7 8 16`, client limit `1`, and one sequential baseline per topology:
50 configurations. `--inference-limits 1 2 4` gives 146. By default, a cell with a
client limit above its worker count is excluded and listed in `campaign.json`.
`--include-saturation-controls` runs those cells and tags them `saturation_control`.
`--dry-run` prints the matrix, run counts, and an ETA from a pilot's measured child
wall times (`--eta-from <pilot>/runs.csv`), or from `--seconds-per-run`.

```sh
python scripts/run-benchmarks.py --dry-run --dataset data/examples/document-analysis-large \
  --cost-profile data/costs/development.json --inference-limits 1 2 4 \
  --eta-from output/benchmarks/<pilot>/runs.csv
```

### Smoke, pilot, campaign

`--purpose campaign` (default) requires at least 30 repetitions. `pilot` and `smoke`
accept fewer and are stamped as such. Keep each purpose in its own campaign folder.
One Ollama server setting applies per campaign. Declare it with
`--declared-server-parallelism` (an integer or `unknown`) and launch a separate
campaign for each server setting. The engine cannot observe that setting, so it is
stored in the campaign metadata, not inferred. Every Go child runs with
`GOMAXPROCS=--gomaxprocs` (default 8), and each run is checked against it.

```sh
python scripts/fake_ollama.py --port 11497 &
python scripts/run-benchmarks.py --purpose smoke --repetitions 2 --workers 4 --inference-limits 1 2 \
  --model fake --ollama-url http://127.0.0.1:11497 --declared-server-parallelism 1 \
  --dataset data/examples/document-analysis --cost-profile data/costs/development.json

python scripts/run-benchmarks.py --purpose pilot --repetitions 3 --declared-server-parallelism 1 \
  --dataset data/examples/document-analysis-large --cost-profile data/costs/development.json

python scripts/run-benchmarks.py --declared-server-parallelism 1 --inference-limits 1 2 4 \
  --dataset data/examples/document-analysis-large --cost-profile data/costs/<frozen-profile>.json
```

### Prepare the Windows host

`scripts/bench-env.ps1` quiets the machine with an allowlist. It keeps:

- everything under `C:\Windows`, which includes the system, display drivers, and audio
- security software
- Ollama, Python, and Go
- your terminal
- Tailscale, unless you change `-Keep`

It closes every other third-party app and stops third-party services. It then sets
`OLLAMA_NUM_PARALLEL` and `OLLAMA_MAX_LOADED_MODELS` for your user and restarts
Ollama. Finally it warns about sleep, the Automatic Maintenance time (which runs the
scheduled Defender scan), Windows Update,
pending reboots, and other GPU users. It reports these but never changes security
or update settings itself.

```powershell
.\scripts\bench-env.ps1                          # dry run: show what would stop
.\scripts\bench-env.ps1 -Apply -OllamaParallel 4 # elevated terminal; save your work first
.\scripts\bench-env.ps1 -Mode Check              # re-check just before starting
.\scripts\bench-env.ps1 -Mode Restore -Apply     # afterwards (or reboot)
```

Use the same preparation for the pilot and the campaign. Pass the same
`-OllamaParallel` value as `--declared-server-parallelism`. A fresh reboot first,
then a few minutes for startup tasks to settle, gives the cleanest baseline.

### Calibrate the cost profile

criticalPath needs a frozen, measured profile before the evaluation campaign.
Run a FIFO-only pilot with the campaign's dataset, model, generation settings, and
client limits. Run it under the same machine conditions as the campaign. Then
derive the profile from the pilot's sequential runs:

```sh
python scripts/run-benchmarks.py --purpose pilot --repetitions 10 --policies fifo \
  --inference-limits 1 2 4 --declared-server-parallelism <q> \
  --dataset data/examples/document-analysis-large
python scripts/calibrate-cost-profile.py --campaign output/benchmarks/<pilot-id>
```

The result is `data/costs/<model>-<dataset>-sequential-v1.json`, plus a
`.calibration.json` sidecar. Pass that file as `--cost-profile` to the campaign. The
same pilot's `runs.csv` also calibrates `--dry-run --eta-from`. See
[data/costs/README.md](../data/costs/README.md#measured-profiles) for the estimator.

### Warm-up and restarts

Each session (new or resumed) runs the warm-up before measuring: per topology, one
sequential run and then one masterWorker run at the largest workers and limit
(`--warmup both`, the default; `sequential` or `max-concurrency` run only one of them).
It uses the real dataset and keeps the artifacts under `warmups/`. With
`--expect-residency resident` (the default except for smoke), the model must be
resident afterwards. Before every measured run, an untimed `/api/ps` probe checks
the backend. If the backend was unreachable or the model is no longer resident,
the runner records `server_restart_suspected` and repeats the warm-up. A model
digest change always stops the campaign. An Ollama version change stops it unless
the resume passes `--allow-backend-change`, which records the change.

### Usable runs, failures, resume

A run is usable when all of these hold:

- Go exits 0, the workflow succeeds, and persistence is complete.
- There is exactly one v2 manifest, with a positive makespan.
- The planned configuration matches.
- Generation settings, binary hash, GOMAXPROCS, model digest, cost profile, and the
  topology's reference controls match. The reference controls are captured from
  the first warm-up.
- Residency matches the expectation.

Failures, timeouts (`--run-timeout`), and interruptions all stay in `runs.csv`.
Answer-key accuracy and output completeness are recorded separately and never
decide usability. After the base rounds, configurations below the target get
supplemental rounds, each with their topology's sequential baseline so speedups
stay paired. There are at most `--supplemental-cap` such rounds. Anything still
short is marked incomplete.

Every run is checkpointed in its own directory. After Ctrl-C, a crash, or a reboot,
continue with `--resume output/benchmarks/<id>`. That command:

- revalidates the dataset, cost profile, binary, and backend
- records a new session ID
- keeps an interrupted attempt as `interrupted` and retries its slot as `a<n+1>`
- never repeats a finalized slot

`--export-only <dir>` rebuilds `runs.csv` from the checkpoints. Timing columns
are integer ns, real zeros stay `0`, and unavailable cells are blank.

### Analyze

```sh
.venv/Scripts/python scripts/analyze-benchmarks.py --csv output/benchmarks/<id>/runs.csv
```

The analyzer checks the CSV against the planned matrix. An unfinished campaign is
labeled **PROVISIONAL**. Speedup is median(sequential)/median(concurrent) over
rounds where both runs are usable and have matching controls. Its 95% CI comes
from a bootstrap that resamples whole paired rounds. The label is
`configuration_speedup` when the concurrent client limit is above 1. The
executor, policy, worker, and limit comparisons use the same paired ratio with the
other settings held fixed. T2/T1 is a makespan ratio, reported next to task and
request counts because the work differs.

The ranking rule is declared in `campaign.json` before data collection. Within each
topology, it picks the lowest median makespan among configurations with at least 30
usable runs, a failure rate at or below `--max-failure-rate` (default 0), and complete
output. When the paired CI against a runner-up includes 1, the report names the
lowest observed median and says the data does not establish a winner. Figures cover:

- makespan box plots with individual runs
- speedup against workers
- throughput and HTTP p95 against client limit
- CPU/lexical timings
- a timeline by execution order showing sessions and supplemental rounds

### Harness overhead

Python waits on one Go child at a time. Build, warm-up, probes, CSV export, and
analysis all happen outside the engine's measured interval. Each attempt records
the Python process CPU time used during the child run (`harness_cpu_ns`) next to the
child's wall time (`child_wall_ns`). On Windows that clock has about 15.6 ms resolution.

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
