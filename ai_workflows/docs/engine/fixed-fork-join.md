# Fixed fork-join: FIFO and critical path on T1 and T2

Implemented 2026-11-07. This fixed fork-join variant is selected with
`-executor forkJoin`. It runs the same task graph, lexical methods, inference
prompts, T2 chunk plans and aggregation trees as sequential and the persistent
pool. Scheduling fixes tasks to worker lanes and divides execution into explicit
fork/join regions. Both FIFO and criticalPath are supported. Priority uses the
same frozen costs and forecasts as the pool, within fixed placement constraints.

## Run it

From `ai_workflows/engine/`, with the configured model available in Ollama:

```sh
go run ./cmd/ai-workflows -executor forkJoin -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor forkJoin -topology T2 -workers 4 -inference-limit 2
```

`-policy fifo` is optional because it is the default. For critical-path selection:

```sh
go run ./cmd/ai-workflows -executor forkJoin -topology T1 -workers 4 -inference-limit 2 -policy criticalPath -cost-profile ../data/costs/development.json
go run ./cmd/ai-workflows -executor forkJoin -topology T2 -workers 4 -inference-limit 2 -policy criticalPath -cost-profile ../data/costs/development.json
```

The supplied development costs are illustrative and unmeasured. See the
[shared policy guide](critical-path.md) for strict profile validation and forecasts.
A missing/invalid profile fails preflight; FIFO rejects an unused cost profile. Worker count `p` bounds
simultaneously active task goroutines. The application inference limit `c` bounds
dispatched inference tasks until the coordinator receives their completions.
These settings remain distinct from Ollama's server-side parallelism `q`. This
executor does not modify Ollama settings, create models, or infer GPU utilization.

## How the program reaches the executor

1. [CLI run](../../engine/cmd/ai-workflows/run.go) resolves flags, loads and validates
   input/configuration, probes read-only metadata, reserves the run directory and
   attaches a recorder. These setup steps remain outside workflow timing.
2. [RunConfigured](../../engine/internal/analysis/run.go) begins workflow timing,
   canonicalizes document order, configures report/topic milestones, and builds the
   same initial tasks used by the other executors. It constructs a fixed plan with
   [fixedForkPlan](../../engine/internal/analysis/forkjoin.go). The same `ReadyPolicy`
   and `priorityForecast` configuration is passed to either concurrent executor.
3. [ExecuteForkJoinWithPolicy](../../engine/internal/workflow/forkjoin.go) validates the graph
   using `Order` and validates every initial placement before starting workers.
   It registers task observations, computes initial ranks for criticalPath, and
   executes each region in order. `ExecuteForkJoin` remains a FIFO wrapper.
4. On success the executor has joined all its workers. The domain records `Joined`,
   collects typed outputs into the same `Result`, and finishes timing. Existing
   run-record/artifact writers persist the result and observations.

The domain determines ownership; the generic workflow executor does not parse
document/topic IDs or know about Ollama, datasets, reports or files.

## Four structural regions

| Region ID | Recorded name | Work admitted in this region |
| --- | --- | --- |
| 1 | `documents` | Preparation, classification, document summaries; T2 chunks and document reduction groups |
| 2 | `source-analysis-and-membership` | Corpus statistics, vectors, pair batches, overlap merge and membership |
| 3 | `topics` | Topic terms, T1 combinations, T2 topic reduction groups and combination roots |
| 4 | `report` | Lexical report assembly and final report assembly |

Each region forks exactly `p` lane goroutines using the shared `startWorkers`.
The coordinator dispatches ready tasks to their assigned lanes. When all work in
the region is published, it closes the lane channels, drains active completions,
waits for all goroutines, and records the join before starting the next region.

A successful workflow therefore creates `4p` task goroutines over its lifetime,
with at most `p` alive at once. A failed workflow can stop before creating later
regions. This differs from the persistent pool's one set of `p` reusable workers
for the entire workflow. Go goroutines are not pinned CPU threads.

```mermaid
flowchart LR
    D["Fork p document lanes"] --> DJ["Join all document-region workers"]
    DJ --> C["Fork p source-analysis / membership lanes"]
    C --> CJ["Join all source-analysis workers"]
    CJ --> T["Fork p topic lanes"]
    T --> TJ["Join all topic-region workers"]
    TJ --> R["Fork p report lanes"]
    R --> RJ["Join all report-region workers"]
```

This diagram describes executor structure. The [topology diagrams](../topologies.md)
continue to describe logical dependencies shared across executors.

## Frozen ownership

Placements use canonical source IDs and configured topic order; observed costs,
model latency, live assignment counts and completion arrival do not rebalance work.

| Task family | Zero-based lane calculation |
| --- | --- |
| `prepare`, `classify`, `summarize` | Document index in sorted ID order modulo `p` |
| T2 `chunk`, `document-group` | Same lane as their document |
| `vector` | Same canonical document index modulo `p`, in region 2 |
| `pairs` | One-based batch number minus one, modulo `p` |
| `terms`, `combine`, T2 `topic-group` | Topic index in configured topic order modulo `p` |
| `corpus`, `overlap`, `membership`, `lexical-report`, `report` | Lane zero |

Persisted region, partition and worker IDs are **one-based**. A task's partition
identifies its fixed lane, and its `worker_id` must equal `partition_id`. Worker
IDs are reused in successive regions; the region ID disambiguates worker lifetimes.

For six documents and four workers, document lanes are `1,2,3,4,1,2` in sorted
document order. For three topics, topic lanes are `1,2,3`. Lane 4 can be idle in
the topic region even if the other lanes have pending work. A single topic cannot
occupy two workers in this initial variant.

There is no work stealing or task migration. An idle lane cannot execute another
lane's work, even when that work is ready. This fixed placement is the main
experimental distinction from globally load-balanced master-worker dispatch.

## Policy scope, dependencies and admission

The coordinator owns one ready list for the current region. It scans task
definition order to discover dependency readiness and appends each eligible task
once. Newly ready tasks go behind entries already queued. Expansion batches are
inserted immediately after their producer in definition order, exactly as in the
other executors.

Selection uses the shared `readyPolicy.choose` and
[selectReady](../../engine/internal/workflow/priority.go) helpers with an
executor-specific admissibility test:
the fixed lane must be idle, and inference tasks also require available application
inference capacity. FIFO selects the first admissible queued task. CriticalPath
selects the greatest upward rank among those same admissible entries, preserving
FIFO insertion order for equal ranks. Tasks on busy
lanes or waiting for inference capacity stay queued; CPU/coordination work on
other permitted idle lanes can advance. This is admissible FIFO, not strict
head-of-line blocking. On one lane, blocked inference can also be bypassed by
later ready CPU work while that lane is idle.

Dependencies remain mandatory. Each dispatched task receives a fresh map of only
its declared predecessor outputs. Payloads are immutable by contract. Workers run
the same `Task.Run` closures; they never inspect or mutate the coordinator's
global results map, ready list, placement table, or execution-order slice.

No separate classification-to-summary barrier is added: a document's summary
(or T2 chunks) can start after its own validated classification while another
document is still being classified, provided its lane is available.

### Shared critical-path state and rank updates

The reusable [ReadyPolicy and readyPolicy](../../engine/internal/workflow/priority.go)
component owns validation, forecast invocation, `UpwardRanks` computation,
`metrics.rank_updates` audit history, and final policy selection. Both executors
use it; no ranking or domain forecast is copied into the fork-join implementation.
The older `PoolPolicy` type name remains a compatibility alias for `ReadyPolicy`.

Ranks are computed over the registered **logical DAG**, including nodes in later
regions, with the same conservative future tails until membership publishes the
complete graph. Extra fork-region barriers, fixed-lane contention and inference
capacity are not synthetic edges in this rank graph. These are priority estimates,
not an exact critical path or duration prediction for the constrained executor.

Selection is across admissible entries throughout the current region, not just
one lane's queue. A high-rank task in another region cannot run yet. A high-rank
task whose assigned lane is busy stays queued; an available lane may execute
lower-ranked work. Priority never migrates work or bypasses the inference bound.
It is nonpreemptive: newly updated ranks affect subsequent dispatch only.

After initial registration and each successful nonterminal completion, the shared
policy recomputes ranks and records an owned snapshot before more tasks dispatch.
This includes validated expansions and newly published classification/preparation
information. The last document-region completion also refreshes state before the
next region; region transitions alone add no duplicate rank update. Membership
publication removes hypothetical tails, and the actual complete DAG is used for
topic/report work. FIFO skips forecasts/ranking and has an empty rank history.
A forecast/rank error stops dispatch and follows the same regional cancellation,
drain and join path as a Run/expansion error.

## Additional barriers and T2 scope

The region joins deliberately impose constraints beyond the logical DAG:

- Source corpus/vector/pair work waits for the whole document region, including
  summaries. The pool can overlap that CPU work with document inference.
- Membership runs in region 2 after document work, although its logical dependency
  set only requires classifications.
- All topic work waits for the region-2 join, including source comparisons.
  The pool can start a ready topic branch while unrelated work continues.
- Lexical report assembly waits for the topic-region join, although it depends
  only on CPU topic terms and overlap findings.

T2 still uses the exact same chunk boundaries, fixed child groups and reduction
levels. Within a region, a group requires only its declared child outputs; no
percentage gate replaces those edges. However, all descendants of a document or
topic stay on that branch's lane. This is a **flat fixed-region implementation**:
it does not recursively fork additional workers for sibling groups within one
document/topic. Its region joins also delay topic groups until all document
branches are done. These are executor barriers, not new T2 workload dependencies.

Consequently this version may expose less T2 parallelism than the pool and may
perform poorly on skewed branches. The evaluation must record that restriction,
rather than interpreting a result as proof about every possible fork-join
implementation. A recursive fixed-subtree variant would need its own frozen
placement rule, synchronization design, tests and recorded identity.

## Expansion and validation

A worker completion returns to the coordinator. After a successful Run, the shared
`expandTasks` invokes the producer's expansion callback and validates the combined
candidate graph with `Order`. Before publication, fork-join additionally validates
the complete candidate placement table:

- Every task maps to an existing region and lane.
- Existing tasks retain exactly the same placement.
- No new task enters an earlier, already joined region.
- No task depends on work in a later region.

If any check fails, the producer is not published as complete and no new batch is
registered. On success, additions are registered with their placements, the
producer value is published, and readiness is rescanned. T2 preparation adds work
in the current document region. Membership adds future topic/report work, which
becomes dispatchable only after the relevant structural joins.

## Cancellation, errors and joins

On context cancellation, task failure or invalid expansion, the coordinator stops
dispatching, cancels the current region's derived context, closes all lane channels,
drains every active completion and waits for every regional worker. It returns
the initiating error and already published results. Peer outputs received during
shutdown are discarded, with terminal task observations retained. Future regions
are never forked. Region completion status records failure/cancellation after
cleanup, and partial run records remain available through the existing writer.

As with the pool, cancellation is cooperative; a custom task that ignores context
can block shutdown. Returned errors are handled; panic recovery is not added.

## Metrics and record identity

Existing task/request timings, counts, artifacts and CPU findings are reused.
Fixed fork-join adds `metrics.regions` entries containing region ID/name, worker
count, start/end offsets, status and optional error. Task observations add nullable
`region_id` and `partition_id`. Region spans include fork and join overhead and
do not overlap. Future-region readiness is recorded only when that region opens,
so its ready-to-dispatch duration excludes earlier structural barrier waiting.

`config.scheduler_policy` is `fifo-static-regions-v1` for FIFO or
`critical-path-static-regions-conservative-tails-v1` for criticalPath.
`config.fixed.partition_rule` is
`canonical-doc-topic-round-robin-pairs-round-robin-joins-lane1-v1`.
The workflow configuration records `executor=forkJoin` and the chosen policy;
criticalPath also preserves frozen profile values, path and SHA-256.

Successful concurrent runs now record `metrics.workers_joined_ns` and use
`config.fixed.timing_boundary=workflow-joined-v2`. Makespan ends after executor
shutdown and before domain result collection/persistence. Sequential keeps
`workflow-report-v1` and terminal report publication. Older pool records without
the new marker ended at report publication; account for that boundary difference
before comparing them. Failure timing includes cooperative shutdown.

## Reused components and verification

[worker.go](../../engine/internal/workflow/worker.go) shares lane creation,
context/correlation handling, Run invocation, completion transport, and joining
with the persistent pool. [priority.go](../../engine/internal/workflow/priority.go)
provides their shared FIFO and critical-path selection. Graph validation, task
descriptors, expansion, domain task construction, lexical algorithms, model
transport, recorder and artifact writers are also shared. Region traversal,
placement validation and lane-specific eligibility belong to the new executor.

[Scheduler tests](../../engine/tests/internal/workflow/forkjoin_test.go) prove
per-document pipeline progress, fixed ownership, nonoverlapping region joins,
failure cleanup and invalid-plan/expansion rejection. Shared admission tests
exercise CPU progress around blocked inference under both policies with the same
worker/capacity bounds used for the pool. Shared policy tests prove asymmetric
ordering, FIFO ties and future-tail selection for pool and fork-join. Dedicated
[fork-join policy tests](../../engine/tests/internal/workflow/forkjoin_priority_test.go)
prove busy-lane/future-region restrictions, rank updates after expansion, invalid
policy rejection, and joined shutdown after a forecast error.
[Domain parity tests](../../engine/tests/internal/analysis/forkjoin_test.go) compare
every typed output and report against sequential T1/T2 under both policies at
1, 2, 4 and 8 workers,
including uneven branches, multiple reduction levels, empty and singleton topics.
[CLI tests](../../engine/tests/cmd/ai-workflows/cli_test.go) exercise both topologies
against a fake HTTP backend and inspect manifest placements, regions and timing
identity. Metrics tests verify snapshot ownership and the joined timing boundary.

Run `go test -race ./...`, `go vet ./...` and the normal build from `engine/`.
These correctness tests use fake inference and do not evaluate model quality,
GPU throughput or benchmark speedup.

## Application integration notes

### Fixed fork-join integration

The [fork-join chapter](fixed-fork-join.md) follows fixed fork-join from CLI
selection through frozen domain placement, generic execution, observations and
persistence. `analysis/forkjoin.go` maps sorted document IDs and configured topic
indices to lanes; `workflow/forkjoin.go` validates complete placement tables and
runs four explicitly joined regions. It reuses `Order`, `expandTasks`, `Describe`,
the original task bodies, the runner in `worker.go`, and the selector in `priority.go`.
The persistent pool still has one worker lifetime and global load balancing.

Region forks/joins are extra scheduling barriers, recorded separately from DAG
edges. All T2 groups retain document/topic lane affinity; no recursive subgroup
forks are implemented. Policy selection considers dependency-ready tasks on idle
assigned lanes with available inference capacity. FIFO selects the earliest;
criticalPath selects greatest logical rank with FIFO ties. Upward ranks omit
extra executor barriers and lane/resource contention. The chapter explains why this
can idle workers and reduce overlap compared with the pool.

`metrics.Placement`, `RegionStart` and `RegionEnd` capture one-based ownership and
region lifetimes. `Joined` records successful concurrent shutdown, excluding later
domain result collection. `Finish` uses it for makespan; sequential retains report
publication. `runrecord.Resolve` records `workflow-joined-v2` and the frozen
partition/policy identities. This additive record change distinguishes the
previous pool report-publication boundary. Source/test indexes include the new
executor, reusable worker infrastructure, parity and lifecycle checks.

### Shared policy integration for fixed fork-join

[ReadyPolicy](../../engine/internal/workflow/priority.go) now names the generic
policy configuration; `PoolPolicy` remains an alias so existing callers compile.
Its private `readyPolicy` state holds the frozen configuration, recorder and
current ranks. `newReadyPolicy` validates names and required costs. The `update`
method invokes the unchanged domain forecast, runs `UpwardRanks` and records
owned maps. The `choose` method calls the shared `selectReady` with the executor's
admissibility predicate. FIFO skips all rank/forecast computation.

[RunConfigured](../../engine/internal/analysis/run.go) builds one identical policy
configuration before selecting the concurrent executor. No prompts, lexical
methods, T2 chunking/groups or routing callbacks change. Generic executors need
no document or model knowledge. [ExecuteForkJoinWithPolicy](../../engine/internal/workflow/forkjoin.go)
wraps the same region traversal as FIFO; the original `ExecuteForkJoin` remains
its FIFO convenience wrapper.

Fork-join initializes ranks after registration and before the first fork, then
updates after each successful nonterminal publication, including expansion.
Each next dispatch uses the updated state. No extra update is added solely for
crossing a region boundary. A rank/forecast error follows the same cancellation,
drain and join cleanup path; previously published values remain available.

Ranks cover the logical graph and forecasts, including future-region nodes, but
only current-region tasks on idle assigned lanes with inference capacity can
compete. Later regions cannot open early and tasks cannot migrate. The policy
therefore prioritizes logical criticality under structural constraints rather
than predicting the exact critical path of the final resource-limited schedule.

`runrecord.Resolve` saves
`critical-path-static-regions-conservative-tails-v1` for this variant, together
with the original frozen partition rule, joined timing boundary and profile
values/path/hash. The same `metrics.rank_updates` audit shape is reused. See the
[policy guide](critical-path.md) and [fork-join chapter](fixed-fork-join.md) for
commands, validation, limitations and test references.
