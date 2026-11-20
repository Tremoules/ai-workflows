# Run records and measurements

Implemented for sequential, persistent-pool, fixed fork-join and MapReduce T1/T2, reviewed 2026-11-07. The same recording hooks serve all implemented executors. This guide supersedes the original
run-record design draft; benchmark campaigns and hardware utilization
remain future work. Scheduler observations are implemented.

## Files and lifecycle

From `ai_workflows/engine/`, use `-metrics` to record timings and traces:

```sh
go run ./cmd/ai-workflows -metrics -executor sequential -topology T1
go run ./cmd/ai-workflows -metrics -executor sequential -topology T2
```

Each valid run reserves one directory after input/configuration preflight:

```text
output/runs/run-<unique ID>/
  run.json       Schema 1: configuration, identity, environment, metrics, outcome
  results.json   Schema 2: detailed domain results, on workflow success
  report.md      Human-readable analysis findings, on workflow success
```

The initial `run.json` has workflow status `running` and persistence `pending`.
After execution it is replaced with a final record, including on handled failure
or cancellation. Invalid arguments/input preflight errors do not allocate a run.
The CLI prints the run directory and settings after finalization, with an
elapsed/task/request summary when metrics are enabled. All resolved settings
are in the manifest.

Workflow success and persistence success are separate. A save failure does not
turn a completed workflow into a model failure. A failed workflow keeps its
record and observations without publishing complete domain results. Partial
artifact paths are recorded if domain persistence fails. Final-manifest errors
are returned to the caller; the older record can remain `running`. Forced
termination, power loss, and disk failure may leave an incomplete record, which
must not count as a successful measured run.

Updates use a synced temporary sibling file followed by rename/replacement.
Windows replacement behavior is covered by tests on the current host; this is
not a promise of crash/power-loss atomicity on every filesystem. Domain artifacts
use exclusive creation so existing files are not overwritten. `analysis.Save`
still supports standalone callers; the CLI uses `SaveTo` in its reserved directory.

## Schema 1 sections

| Section | Contents |
| --- | --- |
| `identity` | Unique run ID, UTC start/end timestamps, purpose `development`; experiment ID/repetition null |
| `config` | Resolved workflow, lexical, and inference configuration; absolute dataset/output paths, working directory, original arguments, implicit application choices |
| `inputs` | Original file inventory/hashes, normalized corpus identity, ordered topics, counts, original source-byte total |
| `software` | Go/build information, executable hash, VCS build stamp when present, separately observed current checkout revision/dirty state |
| `environment` | Client OS/architecture, logical CPUs, GOMAXPROCS, CPU description when available; explicit unavailable physical-core/backend-GPU fields |
| `backend` | Read-only preflight Ollama/model/residency observations with provenance and unavailable-field reasons |
| `outcome` | Independent workflow/persistence states, errors, and semantic quality status `not_evaluated` |
| `metrics` | Setup/workflow/save durations, workload counts, task observations, correlated client calls, backend usage totals with coverage |
| `artifacts` | Relative paths to the manifest and any available results/report |

Unavailable measurements remain JSON `null`, with reasons in metadata where
appropriate. A reported zero remains zero. Do not interpret null as zero.
Programmatic datasets without file provenance have null original corpus hashes/
byte totals but still have normalized input identity.

### Complete configuration snapshot

`config.workflow`, `config.lexical`, and `config.inference` are copied from the
settings used for execution. Successful `results.json` receives the same values;
the writer rejects a different workflow/lexical snapshot. Generation settings
are assigned from that snapshot at persistence.

All current flags are recorded: executor, topology, chunk/classification/group
limits, dataset/output locations, Ollama URL/model/context/output/timeout, top
terms, overlap/duplicate thresholds, pair-batch size, and maximum reported pairs.
T2 parameters are saved for T1 too, with `t2_parameters_applicable=false`.

Implicit choices include temperature zero, nonstreaming requests, zero application
retries, the input-budget rule/template reserve, exact system-prompt hash, domain
prompt/schema version, lexical/normalization/chunking/grouping versions,
instrumentation/progress mode, and residency protocol. Unsent model options are
labelled backend defaults with unknown effective values.

`workers=1` describes the sequential executor. Scheduler policy and application
inference admission limit are null for sequential, and populated for masterWorker and forkJoin. Declared/observed server
parallelism and server settings are null/unavailable, not inferred from client
environment variables. No placeholder parallel or benchmark flags are added.

### Input and software identity

`analysis.Load` captures each original document's filename, byte count, and SHA-256
at the same read used by the application, plus the original topics-file hash.
The answer key never enters this inventory or inference.

Fingerprinting uses canonical document-ID order and preserves topic order.
It hashes the original inventory and ordered topics separately from normalized
source hashes. Normalization reuses the same BOM/line-ending/edge-whitespace
function as preparation. This does not tokenize or precompute lexical features/
chunks outside timing. Changing raw line endings can change original identity
while retaining equivalent normalized identity. Corpus hashes identify these
versioned JSON inventories, not just a concatenation of file contents.

Build revision/dirty state and current checkout revision/dirty state are separate:
an existing binary may predate current source edits. Git discovery has a shared
two-second budget and is optional. Missing Git/build stamps or CPU descriptions
do not prevent workflow execution. An executable hash identifies the actual binary.

### Backend observations

Before timing, read-only `GET /api/version`, `/api/tags`, and `/api/ps` collect
available version, matching model digest/quantization, and residency information.
The shared probe budget is three seconds, with a one-second timeout per request.
Missing endpoints/fields are recorded as unavailable; generation can still proceed.

Residency is observed before the workflow only. VRAM bytes/context, when present,
are properties reported for the resident model; they do not establish GPU hardware
identity, GPU utilization, or exact offload percentage. Client and server may be
different machines. Probes never load, unload, warm, or reconfigure a model.

The client preserves backend-reported generation durations and token counts using
the [official generation API](https://docs.ollama.com/api/generate). Model inventory
and residency follow the [model-list](https://docs.ollama.com/api/tags) and
[running-model](https://docs.ollama.com/api/ps) responses. Missing fields stay null.

## Measurement boundaries and units

Client elapsed times use Go monotonic-clock subtraction; UTC timestamps identify
the run. Persisted duration/offset fields use integer nanoseconds. The nested
`backend_usage` preserves Ollama field names such as `total_duration` and
`eval_duration`; those duration fields are also nanoseconds.

| Metric | Boundary |
| --- | --- |
| `setup_ns` | After flag parsing through loading/preflight, fingerprinting, metadata, and the initial manifest write |
| `workflow_makespan_ns` | Entry to configured workflow execution after CLI preflight, including repeated validation/canonicalization, graph construction/validation, all scheduled work and routing, through final report publication for sequential; through worker joins for concurrent executors |
| `time_to_failure_ns` | Same execution start through observed failure/cancellation; successful makespan stays null |
| `topic_summaries_ready_ns` | Secondary time until all expected topic roots complete, including empty-topic roots; null if unfinished/unregistered |
| `artifact_save_ns` | Successful-workflow domain artifact save attempt, including serialization/writing; null when not attempted; excludes final manifest writing |

Scheduled CPU preparation, lexical analysis, and T2 chunk planning are inside
makespan. Source loading/metadata and artifact persistence are outside it. The
terminal/join event excludes domain result collection after executor completion.
With `-metrics`, the CLI records `instrumentation: "task-and-request-wall-events-v2"`
and `progress_logging: "disabled"`. Console summaries follow finalization, outside
all measured intervals. With metrics off (the default), it records
`instrumentation: "disabled"` and `progress_logging: "per-task-stdout"`. Timings
are null and task/request observations are absent. Zero observation counters in
this mode carry no workload information. Domain counts such as compared pairs
and validated assignments remain available when their tasks produce them.
Timing around `go run` also measures build/tool overhead and is not this metric;
use a prebuilt binary in future campaigns.

### Tasks, requests, and counters

Each registered task records its resource, dependencies, registration offset,
start, Run finish, publication/terminal finish, Run wall duration, status, and
error. Expansion/validation after Run is coordinator work: it contributes to
makespan and to the interval before publication, but not to task `run_ns`.
Invalid expansion batches are not counted as registered work.

`registered_by_resource` and `registered_by_family` count the graph actually
registered. On failure that may be smaller than the eventual intended graph.
Pending tasks are not marked completed. Pair comparisons remain null until the
overlap result exists; validated assignments count completed per-document
classification outputs even if membership never finishes.

Requests are correlated through task context, with unique IDs, prompt hashes,
offsets, and client/HTTP elapsed times. A local budget rejection is a client call
with no HTTP attempt. An accepted generation response can still fail independent
domain classification validation. HTTP time includes response reading/client
validation; it cannot reveal exact server queue or GPU compute time.

Each backend aggregate stores `observed_sum`, `reported_requests`, and
`total_requests` (all recorded generation calls, including local rejections).
Partial coverage must not be presented as a complete corpus token total.
Backend total/load/prompt/output durations, prompt/cached/output token counts
remain separate. No exact queue time is inferred by subtracting those values.

`task_wall_ns_by_resource` is summed task wall time, not process CPU time.
Parallel spans can overlap and their sum can exceed makespan. HTTP occupation
is not GPU utilization. Readiness/dispatch/admission events are recorded for concurrent executors.
CPU/GPU utilization, profiling and derived worker efficiency remain future work.

### Metric views (`metrics.breakdown`)

Instrumentation v2 adds two things to the existing flat fields: a raw `spans`
trace and a derived `metrics.breakdown` object (`version: 1`) with three views.
Records with `task-and-request-wall-events-v1` have neither. The views are built
after the workflow and artifact save, from the same snapshot as the flat fields,
so values that describe the same interval agree. `breakdown` is `null` on the
initial manifest and when metrics are disabled. A measured failure or
cancellation still gets a breakdown of what was observed before shutdown.

Conventions used throughout:

- Durations and offsets are integer nanoseconds. Offsets are relative to
  workflow start. All durations are wall time, including time a worker spends
  descheduled by the OS.
- A distribution is `{samples, sum_ns, p50_ns, p95_ns}`. Percentiles use the
  nearest-rank rule: sort the samples and take the value at rank
  `ceil(p × n / 100)`. With zero samples the sum and percentiles are `null`, while
  an observed zero is reported as `0`.
- Intervals are half-open, `[start, end)`. A finish and a start at the same
  timestamp leave no gap and do not count as concurrent. `active_wall_ns` is the
  length of the union, so nested or duplicate intervals do not inflate it.
  `span_ns` is last end minus first start and includes gaps.
- Task outcome counts are `registered`, `completed`, `failed`, `canceled`, and
  `unfinished` (pending or running when the snapshot was taken). Timing samples
  include executed tasks that later failed or were canceled. Their status stays in
  the raw `tasks` trace.
- Families are the task ID prefix before `:`, as in `registered_by_family`.
  View membership uses the task `resource`, not the ID.

| Field | Definition |
| --- | --- |
| `cpu_lexical.tasks.{total,by_family}` | Tasks with resource `cpu` (`prepare`, `corpus`, `vector`, `pairs`, `overlap`, dynamic `terms`): outcome counts plus `run_ns`, `ready_to_dispatch_ns`, `dispatch_to_start_ns`, and `run_finish_to_terminal_ns` distributions. A latency sample needs both timestamps, so sequential runs have no ready or dispatch samples. Terminal latency ends at publication or failure. |
| `cpu_lexical.task_run_wall_sum_ns` | Sum of CPU task Run durations. Overlapping tasks each contribute. Equals `task_wall_ns_by_resource.cpu`. |
| `cpu_lexical.task_run_active_wall_ns` | Union of CPU Run intervals `[started_ns, run_finished_ns)`: elapsed time with at least one CPU task running. |
| `cpu_lexical.first_task_start_ns`, `last_task_run_finish_ns`, `task_run_span_ns`, `peak_concurrent_tasks` | First CPU start, last CPU Run finish, their difference (including waits to become runnable or be scheduled), and the peak number of overlapping CPU Runs. |
| `cpu_lexical.source_lexical_ready_ns` | Offset when every CPU task in the initial graph has successfully published. The expected IDs are fixed before execution, so an early `overlap` with no pair batches cannot complete the milestone. `null` until all of them publish. |
| `cpu_lexical.lexical_report_ready_ns` | Offset when `lexical-report` publishes. It can include waiting for classification and membership, because per-topic `terms` tasks depend on membership. `lexical-report` itself is coordination and is not in the CPU task counts. |
| `cpu_lexical.preparation_detail.<span>` | Spans inside `prepare:<id>`: `lexical_prepare` (T1 and T2) and `t2_document_plan` (T2 chunk planning). Each has an `elapsed_ns` distribution, `by_status` counts, and the number of distinct tasks. These are detail beneath the enclosing task and are never added to CPU sums or unions. |
| `ollama.inference_tasks` | Tasks with resource `inference`, with the same fields as the CPU view plus `inference_capacity_wait_ns`, the recorded time a ready task was blocked by the application limit. That wait can overlap worker scarcity, so read it on its own. T2 local reductions and empty chunks are coordination tasks and are excluded even when their IDs look like inference tasks. |
| `ollama.client.{total,by_task_family}` | Recorded generation `calls`, `http_attempts`, `local_rejections`, `accepted_responses`, and `unsuccessful_attempts`, plus `client_elapsed_ns` and `http_elapsed_ns` distributions. Requests without task correlation are grouped as `unattributed`. An accepted response can still fail domain validation, so compare it with inference task outcomes. |
| `ollama.client.http_intervals` | Derived from `[finished_ns − http_elapsed_ns, finished_ns)` for attempted calls, including failed attempts with an observed duration. Local rejections are excluded. Reports `active_wall_ns`, `peak_concurrent` (in-flight calls), first start, last end, and `span_ns`. HTTP duration includes client response handling and can include server queueing. |
| `ollama.backend` | The existing `backend_totals` (`observed_sum`, `reported_requests`, `total_requests`) for load, prompt, and generation durations and for prompt, cached, and output tokens. Read coverage before using a sum. |
| `global.*` | `workflow_makespan_ns`, `time_to_failure_ns`, `workflow_canceled`, `setup_ns`, `artifact_save_ns`, `workers_joined_ns`, `topic_summaries_ready_ns`, task outcome counts, `compared_pairs`, and `validated_assignments`, copied from the flat fields. |
| `global.cpu_task_active_wall_ns`, `global.http_active_wall_ns` | CPU and HTTP active wall time shown next to makespan. These are independent measurements: they can overlap each other, and the workflow also spends time on coordination, graph expansion, and barriers. Do not stack them as parts of makespan. |

The raw `spans` array records `name`, `task_id`, `started_ns`, `elapsed_ns`, and
`status` for audit. Generic aggregation lives in `internal/metrics`
(`summary.go`, `span.go`). The domain milestone and span names are in
`internal/analysis/breakdown.go`, and `internal/runrecord/breakdown.go` assembles
the JSON. The span hooks are no-ops when metrics are disabled. They make no clock
reads and allocate nothing. Sorting and aggregation run only after the workflow ends.

## Package boundaries and extension

- [metrics](../engine/internal/metrics/README.md): mutex-owned generic observations,
  task/request context correlation, injectable clock, owned snapshots and coverage.
- [runrecord](../engine/internal/runrecord/README.md): configuration and identity,
  metadata, initial/final manifest, and artifact lifecycle.
- [workflow](../engine/internal/workflow): executors register validated batches
  and emit task lifecycle observations without filesystem writes.
- [analysis](../engine/internal/analysis/run.go): supplies terminal/milestone task IDs
  and starts/ends workflow timing; domain task signatures stay unchanged.
- [Ollama adapter](../engine/internal/ollama/generate.go): records attempted/accepted
  generation calls and preserves optional backend usage fields.
- [CLI](../engine/cmd/ai-workflows/run.go): resolves one configuration snapshot,
  performs preflight, owns cancellation, and finalizes the run.

Persistent-pool workers publish observations concurrently through `metrics`; they
still must not mutate the coordinator's result map. New executors should reuse
these boundaries/contexts and add readiness/dispatch/admission events explicitly.
The collector takes terminal/milestone IDs from the domain; it has no built-in
document/topic naming convention.

## Comparisons, tests, and remaining work

See the [measurement strategy](measurement-strategy.md) for the benchmark protocol
and the [performance review](metrics/README.md) for results from the live pilots.

Current runs are labelled `development` with `residency_protocol=uncontrolled`.
They do not automatically warm the model or subtract model loading after the fact.
A cold observation and a resident observation are not controlled paired benchmarks.
Semantic quality remains unevaluated even when schema/report checks pass.

Later campaigns must fix topology, inputs, prompts, grouping, model digest and
settings, CPU/backend controls, logging/instrumentation, and residency protocol.
T1 and T2 differ in logical work: their duration ratio is not scheduler speedup.
Compute speedup/efficiency, medians, and IQR over matched successful quality-accepted
repetitions outside individual manifests. Record live assignment/graph differences.

Tests cover controlled timing boundaries, dynamic registration and failed
expansion, snapshot ownership, concurrent observations, raw/normalized corpus
identity, configuration agreement, missing/zero usage, read-only metadata, partial
persistence, cancellation/failure records, and end-to-end T1/T2 CLI runs against
a fake backend. See the [testing guide](../engine/tests/README.md).

Physical-core/backend-GPU discovery,
controlled residency, purpose/experiment/repetition flags, comparison export,
repetition harness, and optional CPU/GPU profiling remain future work. Existing
output folders without `run.json` are preserved as legacy artifacts.

## Persistent-pool observations

The [pool guide](engine/persistent-pool.md) defines implemented ready/dispatch/worker/capacity-wait fields, effective worker count and FIFO policy. Backend q remains separate. Capacity wait may overlap worker scarcity. Sequential fields remain null. Parallel profiling and controlled campaigns remain future work.

## Critical-path audit

The [critical-path guide](engine/critical-path.md) specifies workflow_config.policy/cost_profile and metrics.rank_updates. Profile values/path/SHA-256 are frozen before execution; rank maps and hypothetical tails are recorded after initial registration and subsequent nonterminal completions. FIFO history is empty. Ranking/audit overhead is included in makespan, not task Run time. Development example estimates are not pilot calibration.

## Fixed fork-join and joined timing

The [fork-join guide](engine/fixed-fork-join.md) defines four nonoverlapping
`metrics.regions` events (ID/name, workers, start/end, status/error) and per-task
`region_id` / `partition_id`. These IDs are one-based. The assigned worker ID
equals its partition ID; worker IDs restart per region. Policy identity is
`fifo-static-regions-v1` for FIFO or
`critical-path-static-regions-conservative-tails-v1` for criticalPath; `config.fixed.partition_rule` identifies the frozen
document/topic/pair mapping. Both policies share that mapping and all region joins.
CriticalPath adds the same frozen profile identity and rank-update snapshots as
the pool. These ranks describe logical dependencies, not extra structural joins. Other executors leave placement fields null and the
region list empty. Region-relative readiness excludes earlier barrier waiting.

Concurrent success now ends after executor shutdown, recorded in
`metrics.workers_joined_ns` with `config.fixed.timing_boundary=workflow-joined-v2`.
This includes worker creation/join overhead and excludes domain result collection
and persistence. Sequential remains `workflow-report-v1`, ending at report
publication with no workers-joined event. Older pool manifests without the timing
marker used report publication; comparisons must account for the boundary change.
Failure timing includes executor cleanup. Schema 1 gains additive fields;
consumers should tolerate absent fields in older manifests.


## MapReduce stages and shuffle

The [MapReduce guide](engine/map-reduce.md) freezes the implemented task mapping
and extra barriers. `fixed.stage_plan=keyed-bulk-stages-v1` and
`fixed.partition_rule=keyed-topic-groups-no-worker-affinity-v1` distinguish this
structure. Scheduler identity is `fifo-map-reduce-stages-v1` or
`critical-path-map-reduce-stages-conservative-tails-v1`.

`metrics.stages` records observed one-based ID, name/kind, zero-based phase/round,
worker count, start/end, status/error. Workers persist between stage spans.
Per-task `stage_id` is assigned on activation; `map_reduce_key` records logical
ownership independently of worker assignment. Stage readiness excludes waiting
at earlier barriers. Fixed-region/partition fields remain null for this executor.

`metrics.shuffles` records accepted publication offset, membership producer,
stage ID, ordered key/input-reference groups and exact `input_count`. Empty topics
remain explicit empty groups. Snapshot copies own nested slices/pointers.
An invalid shuffle is not published. Shuffle validation/index work contributes
to producer terminal duration, its stage and makespan; no isolated shuffle
duration or byte-transfer measurement is inferred.

These additive schema-1 fields are empty/null for other executors; older manifests
may omit them. Existing results/report schemas, request coverage, logical task
counts and `workflow-joined-v2` measurement boundaries remain unchanged.
