# Sequential executor

This guide follows `-executor sequential` on either [T1](topology-t1.md) or
[T2](topology-t2.md). Start with the [shared application walkthrough](code-walkthrough.md#2-shared-main-the-complete-application-lifecycle), then read the chosen topology guide for the actual task graph. The CLI defaults to sequential T1.

## Selection and configuration

[`main.run`](../../engine/cmd/ai-workflows/main.go#L30) parses `-executor`,
`-topology`, `-policy`, `-workers`, and `-inference-limit`. The
[`WorkflowConfig` validator](../../engine/internal/analysis/planning.go#L34)
requires `workers=1`, `inference-limit=1`, and `policy=fifo` for sequential.
`criticalPath` requires a concurrent executor and a cost profile; a profile with
FIFO is rejected. Here `fifo` is the accepted configuration name, while the
sequential executor uses its own deterministic definition-order traversal.

[`RunConfigured`](../../engine/internal/analysis/run.go#L101) copies and sorts
documents, builds the selected topology's initial tasks, and calls
[`workflow.Execute`](../../engine/internal/workflow/sequential.go#L126).
It does not create workers or apply inference admission. T1 and T2 have the same
logical task builders and result collection as the concurrent executors.

## Graph validation and traversal

[`Order`](../../engine/internal/workflow/sequential.go) validates all registered
IDs, functions, resources, dependencies and cycles before a task runs.
`Execute` repeatedly finds the first definition whose dependencies have all
published. It passes that task a new map containing only its declared predecessor
outputs, invokes its `Run` synchronously, and publishes a successful value.
The task payload's nested maps and slices are immutable by contract.

After a successful producer, [`expandTasks`](../../engine/internal/workflow/sequential.go)
computes the optional `Expand` batch, inserts it directly after the producer in
definition order, and validates the entire candidate graph before registration.
T2 preparation expands chunk and document reduction work; membership expands
topic and report work for both topologies. Failed expansion does not publish the
producer or register part of the batch.

T1's default example runs `prepare:d`, `classify:d`, `summarize:d` for each sorted
document, followed by the shared CPU and topic joins. T2's expansion gives each
document its own chunk and reduction work. These are traversal examples, not new
dependency barriers: the declared graph controls eligibility. See the complete
[T1 trace](topology-t1.md#example-sequential-t1-trace) and [T2 trace](topology-t2.md#example-sequential-t2-trace).

## Completion, errors and observations

The executor checks cancellation before further work and stops on the first task
or expansion error. Already published results can be returned to the caller.
[`RunConfigured`](../../engine/internal/analysis/run.go#L101) collects the typed
result only after success; [`main.run`](../../engine/cmd/ai-workflows/main.go#L30)
finalizes the run record, with a complete report only on success.

[`metrics.Recorder`](../../engine/internal/metrics/recorder.go) records task and
request events. The sequential run has no worker ID, dispatch queue wait, or
inference capacity wait. Its successful makespan ends at report publication;
concurrent executors record the joined-worker boundary. The distinction is
specified in the [run-record guide](../run-records.md).

The [scheduler tests](../../engine/tests/internal/workflow/sequential_test.go)
cover dependency order, invalid graphs, dynamic registration, cancellation and
failure. [Domain tests](../../engine/tests/internal/analysis/run_test.go) and
[T2 tests](../../engine/tests/internal/analysis/t2_test.go) cover the task outputs
and topology behavior. Run `go test ./...` from `ai_workflows/engine/`.

## Detailed executor code trace

### Domain entry before scheduler execution

The public API chain is [Run](../../engine/internal/analysis/run.go#L89) -> [RunWithConfig](../../engine/internal/analysis/run.go#L94) ->
[RunConfigured](../../engine/internal/analysis/run.go#L101). `Run` supplies default lexical settings; `RunWithConfig`
preserves the default T1 workload with explicit lexical settings; `RunConfigured`
accepts both workflow and lexical configuration. The CLI calls the last directly.
Direct API use does not automatically create manifests or an Ollama client.

At `RunConfigured` entry:

1. Find the optional recorder on the context and begin workflow timing.
2. Defer `Finish(ctx, runError)` so all ordinary return paths close timing.
3. Canonicalize topology, initialize the schema-2 result, and validate workflow,
   dataset, lexical settings, and non-nil model again.
4. Copy/sort document order by ID without reordering the caller's slice.
5. Configure terminal task `report` and milestone `topic_summaries` containing
   every expected `combine:<topic ID>` root, including empty topics.
6. Build initial tasks, then select one of four executors with a progress callback. Concurrent executors receive the shared ready policy and any frozen cost forecast.

Repeated validation and graph construction are inside workflow timing; input
loading and CLI preflight were outside it. With no attached recorder the nil-safe
hooks leave the domain API usable, and no timing artifact is written.

### Validate the whole registered graph with Order

[Order](../../engine/internal/workflow/sequential.go#L60) performs validation before any initial task runs:

- IDs cannot be blank/whitespace-only or repeated.
- Each task needs a `Run` function.
- Resources must be omitted or one of the three known labels.
- Every dependency must exist in the registered graph and cannot be repeated
  within one task.
- A stable topological walk must be able to consume the entire graph; otherwise
  a dependency cycle is reported, even if some independent task was runnable.

The walk scans definitions for the first not-yet-ordered task whose dependencies
are already ordered. `Order` returns that valid order, but `Execute` uses it to
validate the graph, not as a precomputed execution schedule. `Execute` performs
its own readiness scan because expansion can change the registered graph.

This is a repeated scanning algorithm, not a linear-time ready-queue algorithm.
The same whole-graph validation runs for each candidate expansion batch.

### Execute exactly one ready task

[Execute](../../engine/internal/workflow/sequential.go#L126) follows this loop:

```text
validate initial graph
register validated initial task observations
copy initial definitions; create empty results map
while published result count < registered task count:
    check context
    scan task definitions from the beginning
    skip completed tasks
    build a fresh map of declared dependency results
    skip any task whose dependency is missing
    choose the first ready task
    call onStart(descriptor); check context again
    attach task ID and record task start
    call Run(taskContext, dependencyInputs)
    record Run finish
    stop on Run error or observed cancellation
    if Expand exists:
        obtain additions from successful output
        insert additions immediately after this producer in a candidate definition list
        validate the entire candidate graph
        register addition observations and replace the definition list
    publish the producer's output to results
    record successful task finish/publication
    restart scanning
return results and the final context status
```

If no ready task exists while unfinished definitions remain, execution returns
`no eligible task remains`. There is no task goroutine launch, worker queue,
work stealing, semaphore, parallel FIFO policy, or critical-path ranking here.
The net/http implementation may use its own goroutines internally; that does
not turn this DAG executor into a parallel scheduler.

### Expansion is atomic registration, not a partial result

T1 expands once after `membership`; T2 also expands after each preparation.
The scheduler checks additions together with **all** existing definitions before
registering any addition or publishing the producer result. New tasks can depend
on completed/existing tasks and siblings from their batch. A failed expansion
does not leave part of the batch executable and does not publish its producer.

Insertion immediately after the producer is a traversal choice: newly ready
descendants can run before unrelated later roots. It does not bypass dependencies.
For T2, new chunks still wait for the pre-existing classification task even
though their definitions were inserted before it.

Task `Run` timing ends before expansion/validation. Task terminal timing includes
the coordinator interval through publication or an expansion failure. Graph
registration and output publication are separate events.

### Progress, errors, and descriptors

The analysis callback appends each supplied descriptor to `Result.Execution`,
then the CLI prints `Running <ID>`. It runs before the second context check and
before `metrics.StartTask`. Thus on cancellation triggered at that boundary a
descriptor/progress message may exist without a task having actually started.
On ordinary successful runs, every task has one descriptor and one output.

Run errors are wrapped with the task ID; expansion errors are wrapped with an
`expand task` context. `%w` preserves error causes for `errors.Is`. Published
earlier outputs are returned on failure; the failed task's returned value is not
published. Panic recovery is not implemented: these guarantees concern returned
errors and handled context cancellation, not arbitrary panics or process death.
