# Run records and measurement plan

Design draft, 2026-10-22. No manifest or timing instrumentation is implemented by
this document. The current executor writes `report.md` and `results.json` only.
This plan extends the [experimental strategy](strategy.md#implementation-sequence-and-acceptance-gates)
and applies to every executor/topology combination.

## Artifact layout

```text
output/runs/run-<unique ID>/
  run.json       Run identity, resolved configuration, environment, and metrics
  results.json   Detailed domain outputs and resolved task graph on success
  report.md      Human-readable analysis findings on success
```

Give `run.json` its own schema version, initially 1, independent of the domain
result schema. Use JSON for comparisons and later CSV/table generation; do not
make a second manually maintained configuration text file. Print a compact
configuration summary before execution and a metrics/output summary afterwards.
The analysis report can link to its sibling run record without duplicating it.

The manifest is the complete run-level comparison record. Existing configuration
fields in `results.json` remain for compatibility, but both files must receive
the same resolved snapshot. Serialize the effective values, including defaults,
fixed application choices, and parameter applicability; the original command
alone cannot reproduce them.

## Record structure

| Section | Proposed contents |
| --- | --- |
| `identity` | Unique run ID, UTC start/end timestamps, purpose (`development`, `pilot`, `measurement`, or `diagnostic`), optional experiment ID and repetition index |
| `software` | Git revision and dirty state when available, binary/build identity, Go version, prompt/algorithm/chunking versions or hashes |
| `config` | Resolved application settings, explicit constants and requested backend controls, plus the original argument array |
| `inputs` | Corpus identity, file inventory, topic definitions/order, source hashes, document/topic counts, total source bytes |
| `environment` | Client OS/architecture, CPU identity, physical/logical core counts when discoverable, Go CPU budget, backend host information and hardware when available |
| `backend` | Model tag, resolved digest/quantization when available, Ollama version, observed residency/offload and relevant server settings, collection provenance |
| `outcome` | Workflow status, artifact persistence status, error/cancellation details and failed task, quality-validation status |
| `metrics` | Clearly named durations, task/request/token counters, workload outcomes, and later scheduling metrics |
| `artifacts` | Relative paths to available domain results/report and any later optional diagnostic trace |

Unavailable fields are `null` with a reason/provenance where useful, never zero
or a guessed machine property. Distinguish unavailable from not applicable.
Client hardware is not necessarily backend hardware: the Ollama URL may refer to
another machine. Discovery is best effort outside primary timing and must not
prevent functional execution. Exact backend discovery methods need verification
when implemented; do not assume every version exposes the same metadata.

### Complete configuration snapshot

Record every existing CLI setting:

- Executor and topology; dataset and output locations.
- Chunk-byte cap, classification-byte cap, and reduction group size. Record these
  even for T1, with their T2-only applicability explicit.
- Ollama endpoint, model tag, context size, maximum output tokens, and timeout.
- Top-term count, overlap/duplicate thresholds, pair-batch size, and pair-report limit.

Also record application-controlled choices currently absent from the CLI:
temperature zero, streaming disabled, classification schema/prompt identity,
system-prompt identity, conservative input-budget rule/template reserve,
lexical algorithm/stop-word version, and transport retry policy (currently none).
Record model-supplied defaults as backend defaults/unknown rather than inventing
explicit values for options the application does not send.

Future fields include scheduler policy, worker count `p`, Go CPU budget,
application inference limit `c`, server parallelism `q`, and other relevant
server controls. Keep requested, externally declared, and observed values
distinct. A semaphore limit does not establish actual backend concurrency.
Do not expose placeholder parallel flags before implementing their behavior.

Use stable corpus hashing over a canonically ordered inventory of document IDs,
relative filenames, original file-byte hashes, and topic definitions. Also hash
normalized inference/CPU source content and record its normalization version;
this distinguishes changed input files from equivalent normalized text.
Keep topic presentation order and deterministic grouping rules in that identity.

## Measurement boundaries

Use Go's monotonic clock for elapsed durations and UTC wall-clock timestamps for
identity. Persist durations as integer nanoseconds (`*_ns`), counts as integers,
and bytes as integers. Console summaries can format durations for readability.

| Metric | Boundary and interpretation |
| --- | --- |
| `setup_ns` | CLI setup/configuration, loading and input validation, fingerprinting, and metadata collection before workflow release |
| `workflow_makespan_ns` | Immediately before initial task construction/registration and graph validation, through successful completion of the final report task |
| `time_to_failure_ns` | Same workflow start through observed failure/cancellation; successful makespan remains null for a failed run |
| `topic_summaries_ready_ns` | Optional secondary elapsed time from workflow start until all final topic summaries complete; does not replace full-report makespan |
| `artifact_save_ns` | Writing domain results/report after workflow completion; excludes serializing/writing the final manifest itself |

Lexical preparation and T2 chunk planning remain scheduled CPU work inside
makespan. Initial graph construction/validation, classification, dynamic expansion
and validation, local joins, CPU analysis, and final report assembly are included.
Loading source files, preflight validation, metadata discovery, optional future
warm-up, and artifact persistence are excluded. If validation is also performed
inside execution, its execution-time cost remains included; do not subtract it.
Document any later movement of work across these boundaries before comparing runs.

These definitions refine the strategy's workload-release boundary: source loading
and preflight validation are complete, but scheduled preparation/chunk planning is
not. Do not precompute lexical features/chunks outside timing for one executor.
Metadata and the manifest's own serialization must not be counted as task work.

Keep progress logging consistent across comparisons and record its mode. Timing
around `go run` includes build/tool overhead and is not workflow makespan; use a
prebuilt binary for measurement campaigns. Detailed tracing/profiling is optional
diagnostic work and its instrumentation mode must be recorded.

### Task and request observations

Record task IDs, resource labels, registration/start/finish offsets, and execution
status. Task wall duration spans `Run`; coordinator expansion/validation contributes
to workflow makespan separately. Later parallel executors add dependency-ready,
dispatch, worker-start, and inference-admission timestamps with consistent hooks.
Readiness cannot precede registration, even when predecessors already completed.

Report completed/failed tasks and registered graph size, counts by resource/task
family, chunks/reduction nodes, documents/topics, and unique CPU pair comparisons.
On failure, registered task count may be smaller than the eventual intended graph;
never label unregistered tasks as completed or infer an unknown final graph size.

At the inference adapter, distinguish logical inference tasks, HTTP attempts,
successful responses, and rejected requests. Local budget rejection makes no HTTP
attempt; invalid classification can follow a successful HTTP response. Future
retries must not be hidden by a single task count. Correlate requests with task IDs.

Capture HTTP elapsed duration and backend-reported durations/token counts when
available, preserving their source and units. Do not infer exact server queue time
by subtracting reported durations from HTTP elapsed time. Missing token counts
are null; incomplete aggregates need coverage counts rather than implying a full
total. Record model loading observations separately when available.

Task resource labels are requirements, not utilization measurements. The sum of
CPU-labelled task wall durations is not process CPU time; HTTP/task occupation is
not GPU compute time. Concurrent durations overlap and can exceed makespan, so
never add CPU/inference totals to reconstruct it. CPU/GPU utilization and process
CPU time require separate instrumentation, deferred from the first implementation.

## Model residency and comparison validity

Functional runs do not automatically warm, unload, or reconfigure Ollama. Record
residency handling as `uncontrolled` unless an explicit protocol is actually used.
Current development runs are useful diagnostics, not warm-state benchmark results.
Do not subtract model loading from HTTP/workflow time after the fact: concurrency
and queue interactions make that an invalid substitute for a controlled protocol.

For measured campaigns, define and record an explicit cold/warm protocol, verify
the relevant residency conditions, and apply it consistently outside the primary
interval. Keep pilot/model-selection runs separate from evaluation repetitions.

Compare schedulers against sequential using the same topology, source/prompt and
algorithm versions, chunk/group rules, model digest, generation settings, backend
controls, CPU budget, and measurement protocol. T1 and T2 differ in logical work;
their timing ratio is not a scheduler speedup. Live assignments and expanded graph
sizes are recorded outcomes; classification changes can affect comparability.

Store raw measurements per run. Compute speedup, worker efficiency, medians, and
IQR later over matched successful, quality-accepted repetitions. A single manifest
does not invent a baseline. Schema validation/complete output is not a semantic
quality assessment; quality initially remains `not_evaluated` unless checked.
Failures stay visible and are not accepted as fast successful runs.

## Failure and persistence lifecycle

The future run writer should allocate a unique directory after valid CLI/input
preflight and before workflow release. Write an initial `running` manifest outside
timing, then finalize it on success, workflow failure, or handled cancellation.
Failed workflows keep their manifest and available counters/error details without
publishing a complete `report.md` or `results.json`. This extends current behavior:
today the CLI only calls `analysis.Save` after a successful workflow.

Keep workflow outcome separate from artifact persistence failure. A complete
workflow whose report cannot be saved is not an ordinary fully persisted success.
Write manifest updates via a temporary sibling file and replacement with platform
behavior tested on supported systems. Best-effort finalization can itself fail;
surface that error and do not claim the record exists. Forced termination, power
loss, or disk failure can leave a `running`/incomplete record, which later readers
must never count as successful. Invalid CLI/preflight failures need a console error
but do not require a run directory in the first version.

## Implementation order and acceptance

1. Add versioned typed manifest/configuration types and one resolved snapshot.
   Include input/software identity and best-effort metadata with explicit unknowns.
2. Add run-directory lifecycle/finalization, linking existing successful artifacts
   without changing task behavior. Cover failure/cancellation and persistence errors.
3. Add monotonic workflow/task/request observation hooks and initial metrics.
   Keep execution state coordinator-owned; collect future concurrent observations
   through a safe collector rather than worker mutation of shared maps.
4. Preserve backend token/duration data at the adapter boundary, with presence and
   coverage information, without coupling the generic scheduler to Ollama.
5. Add console summaries and update setup/engine guides with the implemented schema,
   metric boundaries, and examples. A reader should understand a run from its folder.
6. Later add parallel scheduling/admission events, controlled residency protocols,
   repetition harness, comparison export, and optional profiling.

Tests should prove default and overridden configuration capture, exact snapshot
agreement with domain outputs, schema round trips, deterministic corpus identity,
timing boundary inclusion/exclusion, request/task correlation, missing metadata,
failure/cancellation records, and persistence-error handling. Use fake inference
and controllable clocks/events; do not assert fragile real-time thresholds.
Retain existing T1/T2 domain and dependency tests. No live model or GPU is required
to establish measurement-record correctness.
