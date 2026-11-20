# Metrics collector

Executor-independent, in-memory wall-clock observations. The package does not
import analysis, workflow, Ollama, or filesystem packages. One recorder belongs to
one run and owns its observation state behind a mutex; snapshots own their data.
Published task results remain owned by the workflow coordinator, separately.

The domain supplies a terminal task ID and named milestone dependency sets with
`Configure`, starts timing with `Begin`, and calls `Finish(ctx, err)` afterwards.
`WithRecorder` attaches the optional recorder to the workflow context. The same
context must reach tasks and the model client; do not replace it with a background
context inside a worker.

Executors register each validated task once, use `StartTask` to attach task ID
correlation, call `RunFinished` directly after `Run`, and `TaskFinished` after
coordinator publication or failure. Expansion validation is outside the Run span.
Future parallel executors must wait for workers to stop before final snapshots.
Request observations are local to one client call and published once at return.
The observation handle itself must not be shared by multiple requests.

Every observation reads the injected clock (`time.Now` by default). Tests use a
controllable clock to verify boundaries without sleeps. Collector clock calls are
serialized; caller-supplied clocks must remain monotonic. Offset/duration fields
are integer nanoseconds. Task/request arrays are detailed observations; sums of
overlapping durations are not makespan or utilization.

Omitted backend fields stay null. Aggregates include reported/total request counts
so partial token/duration coverage is visible. Actual zero values are retained.
Named milestones stay null until every expected task successfully completes.

`StartSpan(ctx, name)` records an optional named span inside a task's Run, such
as lexical preparation and T2 chunk planning within `prepare:<id>`. Without a
recorder it returns a shared no-op that makes no clock reads and no allocations.
`summary.go` holds post-run aggregation: nearest-rank distributions, half-open
interval unions and peak concurrency, task/request grouping by family, and span
groups. These run on an owned snapshot after the workflow, never on worker paths.

See the [run-record specification](../../../docs/run-records.md) and
[collector tests](../../tests/internal/metrics/recorder_test.go).

## Scheduler observations

Concurrent workers use `StartWorkerTask`; coordinators emit `Ready`, `Dispatch`
and `Capacity` events. Fixed fork-join additionally uses `Placement` and
`RegionStart` / `RegionEnd`. Region end is recorded after every worker has
stopped; placements and region spans are independent of logical dependency edges.
Region/partition/worker IDs are one-based and snapshots deep-copy their pointers.

After a successful concurrent executor returns, `Joined` captures the end of
worker shutdown before domain result collection. `Finish` uses that offset for
makespan when present, otherwise the configured terminal task publication.
Failure timing includes executor cleanup. Sequential does not emit `Joined`.
The run-record fixed configuration versions these timing boundaries.

All concurrent executors reuse `Priorities` to record owned rank/forecast maps
after initial registration and nonterminal completions. FIFO records no rank
history. Fork-join placements and region spans remain independent of rank graphs:
ranks describe logical dependencies and omit additional structural joins.


MapReduce uses `MapKey`, `TaskStage`, `StageStart` / `StageEnd` and `Shuffled`.
Stage spans end after all stage publications, or after joined cleanup on failure;
the same workers persist across normal stage transitions. Successful shuffle
events record publication offset, producer/stage, ordered groups and exact input
count. They do not claim isolated shuffle duration. Snapshots deep-copy nested
reference slices, task key/stage pointers and stage terminal metadata. Region
and stage events share the `ScopeEvent` span shape; their semantics remain
distinct. Other executors emit empty stage/shuffle lists and null task keys.
