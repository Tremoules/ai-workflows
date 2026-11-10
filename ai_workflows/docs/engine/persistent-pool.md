# Persistent worker pool: T1 and T2

Implemented 2026-11-07. This is `-executor masterWorker`, the persistent-pool
strategy, using the same domain task graph and task bodies as sequential execution.
Both topologies are supported. [Fixed fork-join](fixed-fork-join.md) supports FIFO and criticalPath; [MapReduce](map-reduce.md) supports both policies through a keyed stage controller sharing the persistent coordinator. [Critical-path selection](critical-path.md) is implemented as an alternative pool policy.

## Run

From `ai_workflows/engine/`:

```sh
go run ./cmd/ai-workflows -executor masterWorker -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor masterWorker -topology T2 -workers 4 -inference-limit 2
```

Defaults remain sequential T1, one worker and inference limit one. Both limits
must be positive. Sequential requires both values to be one rather than silently
ignoring them. The pool creates exactly `workers` persistent task goroutines,
in addition to the calling coordinator and runtime/HTTP goroutines. These are Go
goroutines, not pinned OS threads or reserved CPU cores. GOMAXPROCS is unchanged
and recorded separately. Limits larger than available ready work do not invent tasks.

The application limit caps **inference-labelled tasks** in flight, from dispatch
until coordinator receipt of completion. It is independent of Ollama's server
parallelism `q`, GPU capacity, and the number of CPU workers. A higher application
limit does not prove simultaneous GPU execution. Server settings are not changed.

## Shared production code

- [RunConfigured](../../engine/internal/analysis/run.go) constructs the selected topology graph and dispatches to the chosen executor.
- [CPU builder](../../engine/internal/analysis/cpu.go) still calls the exact same
  [lexical algorithms](../../engine/internal/lexical/features.go) and
  [pair comparison/reduction methods](../../engine/internal/lexical/pairs.go).
- [Classification](../../engine/internal/analysis/inference.go),
  [T2 planning](../../engine/internal/analysis/planning.go),
  [hierarchical reductions](../../engine/internal/analysis/hierarchy.go),
  [topic routing](../../engine/internal/analysis/topic.go), report rendering and
  Ollama generation methods are reused. There is no parallel copy of an algorithm.
- [expandTasks](../../engine/internal/workflow/graph.go) is shared by all four executors:
  obtain additions from the producer, insert immediately after it, validate the
  complete candidate graph with `Order`, and return the batch atomically.

Prompts, classification representations, canonical input order, TF-IDF formulas,
pair batches, local aggregation groups, and report presentation do not depend on
worker completion order. Real-model prose/routing may still vary; parity tests
use a deterministic model and compare every published typed task output.

## Coordinator and workers

The [shared coordinator](../../engine/internal/workflow/concurrent.go) validates the
initial graph before launching workers. One coordinator owns registered definitions,
task states, the ready list, idle worker IDs, admission count, and the results map.
Workers never mutate those structures or perform expansion.

Each worker has a capacity-one job channel. The coordinator sends only to known
idle workers, so there is no unbounded prefetch queue and no more than one assigned
job per worker. A job contains a copied dependency-only map and its immutable task
definition. Payload slices/maps/pointers are still immutable by contract, not deep
copied. The shared completion channel has capacity `workers`, allowing all active
workers to finish while the coordinator is validating an expansion or shutting down.

A worker records task start with its one-based worker-slot ID, checks context,
invokes the existing `task.Run`, records Run finish, and sends value/error/context
back. A job canceled before its body starts is observed as canceled without invoking
Run. The coordinator publishes successful values, invokes/validates expansions,
registers new tasks, records terminal status, and discovers newly ready work.
Expansion failures do not publish their producer or partially register additions.
The CLI's progress callback runs only in the coordinator, at dispatch.

## FIFO readiness and admission

Readiness requires all declared predecessor outputs to have been successfully
published. An initial scan enqueues ready roots in registered definition order.
After each successful completion/expansion, another scan appends newly ready tasks
in current definition order. Already queued tasks retain their position. Actual
completion arrival order can change when tasks become ready, as expected in a pool.

Dispatch selects the oldest queued **admissible** task. If the inference limit is
full, inference entries remain queued and the coordinator searches forward for CPU
or coordination work. Workers do not wait on an inference semaphore while CPU work
is ready. After capacity is released, the older blocked entries become admissible
again. This work-conserving policy is recorded as `fifo-admissible-v1`, not strict
head-of-line FIFO, critical-path scheduling, or work stealing.

The ready-list/definition scans and whole-graph expansion validation are intentionally
simple and still have coordinator costs. This is not a linear-time ready-queue
optimization. Fixed task-definition ordering does not force independent tasks to
run serially once dispatched to different workers.

## Topology behavior

T1: each document's preparation unlocks its own classification and then summary.
CPU corpus statistics wait for every preparation, not model summaries. Membership
waits for all classifications, independently of CPU comparison completion. Topic
combination waits only for membership and that topic's summaries; topic terms wait
for membership and the topic's source vectors. Final report joins both branches.

T2: preparation also builds the chunk plan and expands document chunk/reduction
tasks. Its chunks wait only for its own classification. Membership can only finish
after all preparations have expanded their document roots, so routed topic-tree
references already exist. Fixed topic groups require membership and only their own
child summaries. An early ready group can advance before unrelated summaries.
There is no percentage-of-documents gate or all-summary stage added by the pool.

On the supplied default corpus with the expected three populated topics, the
logical work is still T1's 36 tasks/15 model calls or T2's 48 tasks/27 model calls.
Only scheduling changes. Empty/singleton handling and other corpus-dependent count
changes remain exactly those of the shared builders.

## Failure, cancellation, and shutdown

The first error observed by the coordinator stops further dispatch and cancels a
derived worker context. Context cancellation also stops dispatch. All job channels
are closed; every active completion is drained and all workers are joined with a
WaitGroup before return. This prevents workers from being abandoned trying to send
completions. Previously published outputs are preserved; in-flight outputs during
shutdown are discarded and their terminal observations retained. The initiating
error remains the returned workflow error; peer cancellation does not replace it.

Task cancellation is cooperative. A custom Run that ignores context and blocks
forever can prevent shutdown; panic recovery is not added. These constraints also
apply to the other concurrent executors. Domain functions and HTTP requests already
receive the derived cancellation context. No results map is shared with workers.

## Run records and metrics

The same schema-1 `run.json`, schema-2 results, saving methods, and timing boundaries
are used. `workflow_config` now includes worker count and inference limit.
`run.json.config` records the effective worker count, application limit, and FIFO
policy. Sequential retains null policy/application-admission metadata and its
single-worker settings. Backend `q` remains independently unknown unless observed
or declared by a future feature.

Pool task observations add nullable `ready_ns`, `dispatched_ns`, `worker_id`, and
`inference_capacity_wait_ns`. Existing sequential records leave these absent/null.
Ready is first observed dependency readiness; dispatch is assignment to an idle
worker; existing `started_ns` is the worker's actual start. Their differences
separate coordinator queue time from worker handoff delay. Run duration excludes
completion handling/expansion, which remain in terminal task time and makespan.

Capacity waiting sums coordinator-observed intervals while a queued inference task
faces a full application limit. Those intervals may overlap worker scarcity and
include coordinator handling delays; they are not exact backend queue time or a
causal decomposition of all queue delay. Zero is a measured absence of observed
capacity blocking; null means the metric is inapplicable/unobserved. Worker task
occupation can include HTTP waiting and is not CPU/GPU utilization. Parallel task
durations overlap and must not be summed to reconstruct makespan.

## Verification

[Pool scheduler tests](../../engine/tests/internal/workflow/pool_test.go) use channels
to prove worker/admission bounds and CPU progress around blocked inference, atomic
expansion, cancellation, and join-before-return failure shutdown.
[Topology parity tests](../../engine/tests/internal/analysis/pool_test.go) compare
every typed output/report against sequential T1/T2 for 1, 2, 4, and 8 workers.
[CLI tests](../../engine/tests/cmd/ai-workflows/cli_test.go) exercise both pool
topologies against a fake HTTP backend, including manifest/configuration capture.
Run `go test -race ./...`, `go vet ./...`, and the standard build from `engine/`.
No model or GPU is required for these correctness checks.

## Critical-path alternative

Use -policy criticalPath with an explicit -cost-profile. [The policy guide](critical-path.md) covers ranks and future-route forecasts. Worker/admission limits, Run closures, expansion and shutdown are shared. FIFO remains the default; its queue semantics above are unchanged.

## Shared worker runner and timing boundary update

The pool and [fixed fork-join](fixed-fork-join.md) share
[worker startup](../../engine/internal/workflow/worker.go) and
[ready-task selection](../../engine/internal/workflow/priority.go).
The pool still creates one persistent worker region and chooses globally eligible
work; fork-join fixes ownership and creates/joins four structural regions.
FIFO and criticalPath now share the same `ReadyPolicy` state component in
`priority.go`, including validation, rank/forecast updates and audit history.
Fork-join applies either policy only within its current region and idle fixed lanes. Lexical/model work and graph expansion are unchanged.

Successful concurrent makespan now ends after all workers are joined, using
`metrics.workers_joined_ns` and `config.fixed.timing_boundary=workflow-joined-v2`.
It still excludes later domain result collection and persistence. Older pool
records ended at report publication; their missing timing marker identifies the
previous boundary. Task Run and publication spans retain their existing meanings.


## MapReduce coordinator reuse

`ExecutePoolWithPolicy` delegates global-ready scheduling to
[executeConcurrent](../../engine/internal/workflow/concurrent.go). MapReduce supplies a
separate controller that validates placements, restricts readiness to one bulk
stage, validates/publishes a keyed shuffle and routes reducer inputs through it.
A nil controller preserves global pool behavior. Workers, inference admission,
policy state, dependency snapshots, expansion/publication and joined shutdown are
shared. Fixed fork-join retains its separate fixed-lane/region coordinator.

## Application integration notes

### Persistent pool integration

The [pool guide](persistent-pool.md) documents the persistent executor flow. RunConfigured selects the executor after constructing the same graph. All four share expandTasks, Order, Describe, all Run closures and lexical/inference algorithms. Only the coordinator publishes results or expands graphs. Ready/Dispatch/Capacity/StartWorkerTask observations separate queue and worker events. runrecord.Resolve records the supplied workers/admission and FIFO policy. The example traces above describe sequential execution; pool dispatch order depends on readiness and completion arrival. See the source and test indexes in the [shared walkthrough](code-walkthrough.md) for its implementation.
