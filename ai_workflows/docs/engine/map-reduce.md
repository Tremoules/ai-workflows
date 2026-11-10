# MapReduce on T1 and T2

Implemented 2026-11-07 for T1/T2 with FIFO and criticalPath.
The executor reuses the existing logical DAG and task bodies. One persistent set
of p workers executes one stage at a time; an idle worker can take any admissible
task in that stage. Stage barriers and keyed shuffle distinguish it from the
globally pipelined pool and the fixed-worker fork-join variant.

| Phase | Stage | Tasks |
| --- | --- | --- |
| 0 | Document map | prepare, classify; T1 summarize or T2 chunk |
| 1 | Document reduction rounds (T2) | document-group, ordered by existing level |
| 2 | Document roots (T2) | summarize |
| 3 | Shuffle and corpus reduction | membership and corpus |
| 4 | Vector map | vector |
| 5 | Pair map | pairs |
| 6, round 0 | Lexical reductions | terms, overlap |
| 6, round 1+ | Topic reduction rounds (T2) | topic-group, ordered by existing level |
| 7 | Topic roots | combine |
| 8 | Presentation | lexical-report, report |

Empty phases/rounds are skipped. Hierarchy levels come from scheduled preparation
and membership expansion, not eager chunk planning or model output arrival.
There is no classification-to-summary stage barrier: each document or chunk can
advance after its own classification within phase 0. All maps finish before
document reductions/shuffle; later levels wait for all tasks in the preceding
stage. These are additional executor barriers, not changes to the logical DAG.

Membership supplies a canonical topic-to-document-summary index, including empty
topics. The shuffle stores references to immutable published summary values.
Topic reducers obtain leaf inputs through this index and intermediate inputs only
from reducers of the same topic key. Membership remains a declared gate. The
existing fixed T2 groups/order are preserved, irrespective of worker/policy order.
CPU topic terms reuse the same domain grouping and original vectors.

FIFO is the default. CriticalPath uses the shared ReadyPolicy and
forecast/rank history, restricted to the active stage. Inference admission remains
independent of p and backend q. Stage spans, keys, shuffle contents/counts and
joined timing are recorded. Errors/cancellation stop dispatch, drain
completions and join every worker before return.

Validation compares every typed output against sequential for both topologies,
policies and worker counts, and tests stage barriers, keyed routing, pipeline
progress, bounded admission, invalid expansion/shuffle and joined failure cleanup.


## Run commands

Run from `ai_workflows/engine/` with Ollama and the configured model available:

```sh
go run ./cmd/ai-workflows -executor mapReducer -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor mapReducer -topology T2 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor mapReducer -topology T1 -workers 4 -inference-limit 2 -policy criticalPath -cost-profile ../data/costs/development.json
go run ./cmd/ai-workflows -executor mapReducer -topology T2 -workers 4 -inference-limit 2 -policy criticalPath -cost-profile ../data/costs/development.json
```

The supplied cost profile is illustrative/unmeasured. Missing/invalid critical-path
costs fail preflight; FIFO rejects an unused profile. All existing lexical/model/
chunk/group flags apply. No backend configuration or warm-up is introduced.
`p` bounds simultaneous tasks, `c` bounds admitted inference, and Ollama server
parallelism `q` remains separate and is not inferred from either count.

## Application and package flow

1. [CLI run](../../engine/cmd/ai-workflows/run.go) performs the existing
   loading/configuration preflight, optional cost loading, read-only metadata and
   initial run-record reservation. Setup remains outside workflow timing.
2. [RunConfigured](../../engine/internal/analysis/run.go) begins timing, sorts a
   private document slice into canonical order, configures report/topic milestones,
   builds the same graph and constructs the same `ReadyPolicy` as other executors.
   It selects `ExecuteMapReduceWithPolicy` with the domain plan.
3. [mapReducePlan](../../engine/internal/analysis/mapreduce.go) maps each shared
   descriptor to a phase/round, descriptive stage name/kind, logical key and routed
   flag. Keys identify documents, topics, comparison batches or corpus/report
   scope. Only topic summary reducers are marked routed through the shuffle.
4. [ExecuteMapReduceWithPolicy](../../engine/internal/workflow/mapreduce.go)
   constructs a coordinator-owned `mapReduceState` and invokes the shared
   [executeConcurrent](../../engine/internal/workflow/concurrent.go). The public
   `ExecuteMapReduce` API is its FIFO convenience wrapper.
5. The common coordinator owns readiness, idle workers, admitted inference,
   graph expansion and output publication. The MapReduce controller validates
   placement, opens/closes stages, restricts readiness, publishes the shuffle and
   supplies reducer dependency snapshots. Workers run original `Task.Run` bodies.
6. On success, all workers are joined before the domain records `Joined` and
   collects the usual typed `Result`. Existing finalization saves `run.json`,
   `results.json` and `report.md`. Failure retains the available run observations.

There is no duplicated model transport, lexical algorithm, task builder, report
renderer or policy implementation. [groupDocuments](../../engine/internal/analysis/topic.go)
is shared by the topic builder and shuffle planner, so both preserve configured
topic order and canonical document membership. Generic workflow code has no
document, Ollama or filesystem knowledge.

## Persistent workers and explicit stage barriers

The shared worker runner creates exactly `p` task goroutines for the whole
workflow. They persist across stages and are joined once at shutdown. A stage
transition requires every registered task assigned to the current stage to be
successfully published. Consequently no job from that stage remains active when
the next stage opens. A stage end is a completion barrier, not a worker shutdown.

New work is assigned to any idle worker. Keys do not imply permanent worker
ownership or serial execution of one key: independent T2 groups of the same topic
at the same reduction level may run concurrently. There is no work stealing;
the coordinator dispatches from its active-stage queue.

Stage coordinates are ordered by `(phase, round)`. Observed stage IDs are one-based
ordinals, independent of these zero-based phase coordinates. Initial tasks expose
stage 0, later CPU stages and membership. Preparation registers T2 chunk/document
trees while stage 0 is still active. Membership registers future topic/report
stages. The controller selects the smallest unfinished coordinate, so dynamically
discovered rounds fit in order without a fixed guessed depth or eager chunking.

The supplied corpus has seven observed stages in T1 and eight in default T2.
T2's two chunks per document combine directly at document roots; its two documents
per topic combine directly at topic roots. Larger trees add the existing
intermediate document/topic levels as stages, without adding logical tasks.

Additional barriers include:

- All document maps finish before any document reduction round or shuffle.
- Every document reduction round finishes across all documents before the next
  round. Shallow document roots wait for the deepest intermediate level.
- Document roots finish before membership/shuffle and corpus statistics.
- All vectors finish before pair comparisons; all pair batches finish before
  lexical reductions.
- Lexical terms/overlap finish before topic intermediate rounds, and every topic
  round finishes globally before the next round and final topic roots.
- All topic roots finish before presentation. Within presentation, the existing
  lexical-report/final-report dependencies remain mandatory.

These barriers sacrifice some dependency-driven CPU/inference and branch overlap.
That effect belongs to the execution-structure comparison. T1/T2 topology diagrams
remain logical DAGs; they do not acquire synthetic edges for executor barriers.

## Shuffle publication and reducer input isolation

After membership Run succeeds, its expansion builds the usual topic/report tasks.
The shared `expandTasks` validates the combined graph with `Order`. Before any
producer result/new task is published, `mapReduceState.accept` also validates
candidate placements and the complete proposed shuffle.

The domain revalidates membership and returns one `KeyGroup` per configured topic,
including empty topics. Each group lists `summarize:<document>` references in
canonical document order. All those summaries are published because document
map/reduction stages have already closed. The controller builds an immutable
per-key subset of values; the original results remain coordinator-owned.

Shuffle validation rejects empty/duplicate keys, unpublished or repeated input
references (including repetition across keys), missing reducer keys and reducer
edges that read outside their key. A routed reducer may depend on the named
membership producer, its own key's shuffled document summaries, and already
published routed intermediate reducers of the same key. Other inputs fail.
Empty topics keep a real empty group and the existing no-model root behavior.

At dispatch, `mapReduceState.inputs` actually reads summary leaves from that
key's shuffle subset, not from the global result map. Same-key intermediate
reductions and membership gates come from published predecessor outputs. Workers
receive a new map containing only declared dependencies, never the full index.
The resulting task outputs and prompts remain identical to the reference.

CPU topic terms consume original vectors through ordinary declared dependencies;
their membership is constructed by the same shared domain grouping helper.
Their values are not model summaries and are not copied into the summary shuffle.

## Placement validation and policy scope

The controller validates a whole candidate before changing live state. Stage
coordinates must be nonnegative; names/kinds/keys must be valid. Descriptive
metadata must agree for identical coordinates. Existing placements cannot change,
new work cannot reopen an earlier/closed stage, routed reducers must follow the
shuffle producer, and dependencies cannot point to later stages. Dynamic additions
to the current stage are permitted and hold its barrier open.

FIFO selects the oldest admissible ready entry in the active stage. Capacity-
blocked inference remains queued while eligible CPU/coordination work may run.
CriticalPath uses the same frozen costs, conservative domain forecasts,
`UpwardRanks`, FIFO ties and `rank_updates` as the other executors. Ranks update
after initial registration and successful nonterminal publications. They describe
the logical DAG, including future stages, and omit bulk barriers, worker/resource
contention and backend queueing. A high-rank future-stage node cannot run early.

Whole-graph scans/placement validation and rank-history copies have coordinator
CPU/memory overhead. This implementation prioritizes explicit correctness and
inspectable semantics over a specialized large-graph queue optimization.

## Errors, cancellation and synchronization

Only the coordinator mutates result, queue, stage and shuffle maps. Workers own
dependency-map snapshots and communicate completions through bounded channels.
Published payloads are immutable by contract. Metrics owns its observations behind
a separate mutex; workers never write artifacts.

Task errors, expansion/placement/shuffle failures, rank errors and parent context
cancellation stop dispatch. The shared shutdown cancels workers, closes channels,
drains active completions and joins all workers before ending a failed/canceled
stage. In-flight outputs during shutdown are discarded; prior published values
remain available. The initiating error is retained. A failed shuffle/expansion
does not publish its producer, index or registration batch.

Cancellation remains cooperative. Custom tasks that ignore context can block
joining; panic recovery/retries/checkpointing are not introduced.

## Metrics and saved identity

Schema-1 records gain additive fields:

- `metrics.stages`: observed ID, phase, round, name, kind, workers, start/end,
  status and optional error. Spans do not overlap. Workers persist across spans.
- Per-task `stage_id` and `map_reduce_key`. Future-stage tasks have a logical key
  when registered and no observed stage ID until activation. Region/partition
  fields remain null because there is no fixed-lane affinity.
- `metrics.shuffles`: publication offset `at_ns`, producer, stage ID, exact ordered
  groups and total input count. This is an accepted-publication event, not an exact
  isolated shuffle-duration measurement. Shuffle work contributes to the producer
  terminal span, its stage and makespan.
- `config.fixed.stage_plan=keyed-bulk-stages-v1` and
  `partition_rule=keyed-topic-groups-no-worker-affinity-v1`.
- `config.scheduler_policy=fifo-map-reduce-stages-v1` or
  `critical-path-map-reduce-stages-conservative-tails-v1`.

Existing task/request/resource counts, backend coverage, domain artifacts and
`workflow-joined-v2` timing are reused. Makespan includes stage/shuffle and final
worker shutdown, excluding later domain result collection/persistence. Ready time
is observed only in the active stage, so ready-to-dispatch delay excludes waiting
at earlier stage barriers. Null timing/usage semantics remain unchanged.
Stage/shuffle/task-key snapshots own their nested slices/pointers.

## Verification

[Workflow tests](../../engine/tests/internal/workflow/mapreduce_test.go) prove
document pipeline progress under both policies, barriers even for independent
future-stage work, shuffled input isolation, current-stage expansion, rejection
of invalid/backward expansion, bad shuffle keys/inputs, cross-key reducer reads,
and joined cleanup after Run, cancellation, forecast or shuffle failure.
Shared admission tests prove four workers can execute same-key independent work
while the inference limit remains one, under both policies.

[Parity tests](../../engine/tests/internal/analysis/mapreduce_test.go) compare every
typed task output/report to sequential T1/T2 for both policies at 1, 2, 4 and 8
workers. They cover deep uneven document trees, topic intermediate levels,
empty/singleton groups, stage order, exact shuffle coverage/order and rank-history
transition. Shared priority tests check asymmetric ordering, ties and forecasts.
[CLI tests](../../engine/tests/cmd/ai-workflows/cli_test.go) exercise all four
executor/topology-policy combinations against a fake HTTP backend and inspect
stage/shuffle/configuration artifacts. Collector tests verify snapshot ownership.

From `engine/` run `go test -race ./...`, `go vet ./...` and the normal build.
Correctness tests require no model/GPU. Live runs remain development smoke tests
with uncontrolled model residency and unmeasured example costs.

## Application integration notes

### MapReduce integration: normal flow and package boundaries

The [MapReduce chapter](map-reduce.md) is the complete MapReduce executor walkthrough,
including commands, task-family stage mapping, extra barriers, keyed input
routing, cancellation and schema fields. Read shared main/preflight and domain
sections above first: source normalization, inference prompts, lexical formulas,
T2 groups, membership validation and result persistence remain shared.

### Domain plan and shared grouping

[RunConfigured](../../engine/internal/analysis/run.go) selects
`ExecuteMapReduceWithPolicy` with the same initial graph and `ReadyPolicy`.
[mapReducePlan](../../engine/internal/analysis/mapreduce.go) assigns descriptors
to ordered phases/rounds and keys. Document maps include classification and their
own direct/chunk summaries, preserving the existing pipeline. T2 document and
topic intermediates retain their existing level/group IDs and child order.

[groupDocuments](../../engine/internal/analysis/topic.go) now factors canonical
membership grouping used both by topic-task construction and shuffle planning.
The plan's membership callback validates the assignment set and returns one
topic key with ordered document-summary references, including empty topics.
It does not perform inference, eagerly chunk sources or change typed task outputs.

### Generic stage/shuffle controller and worker coordinator

[MapReducePlan](../../engine/internal/workflow/mapreduce.go) describes placement
and the named shuffle callback without document-specific types. The controller
`mapReduceState` owns positions, current/last stage, observed ordinal and accepted
per-key immutable value subsets. `validate` checks complete candidate placements
and forward stage edges. `accept` validates expansion and shuffle before state
publication; duplicate keys/values, unpublished references and out-of-key reducer
reads fail atomically. `advance` opens the smallest unfinished coordinate only
after all current-stage work is published. Empty stages are skipped.

The pool's [ExecutePoolWithPolicy](../../engine/internal/workflow/pool.go) and
MapReduce now delegate persistent-worker mechanics to `executeConcurrent`. A nil
stage controller gives the unchanged global-ready pool. A nonnil controller
restricts enqueuing, observes key/stage activation, validates candidate expansion
and supplies routed dependency snapshots. No second copy of idle-worker tracking,
inference admission, publication, policy state or joined cleanup is introduced.

At dispatch, `mapReduceState.inputs` obtains topic summary leaves through the
accepted key index. Only membership gates and same-key intermediate reductions
use ordinary published predecessor values. Unrouted CPU/coordination tasks use
the shared `dependencyInputs` helper, also reused by fork-join. A worker receives
only a new declared-input map. It cannot inspect the global result/shuffle index.

The worker set persists across all stages. Bulk barriers wait for successful
publications rather than shutting down/forking workers at each transition.
Keys are logical routing groups, not worker ownership: same-key independent T2
groups can occupy several workers. Critical-path selection uses logical DAG ranks
only among currently eligible active-stage tasks, retaining FIFO ties.

### Observations, shutdown and persistence

`metrics.ScopeEvent` supplies the common span fields. `RegionEvent` is a
compatibility alias for fork regions; `StageEvent` adds phase/round/kind. MapReduce
uses `MapKey` / `TaskStage` and `StageStart` / `StageEnd`; workers remain alive
between successful stage spans. `Shuffled` records successful publication offset,
producer/stage, canonical key/reference lists and exact input count. Snapshots
deep-copy task pointers, stage terminal metadata and nested shuffle input slices.

The shared deferred shutdown cancels/closes/drains/joins workers before ending a
failed/canceled current stage. Prior published outputs survive; invalid producers
or in-flight shutdown values do not become successful results. `Joined` still
marks successful executor shutdown before domain result collection. Existing
writer/finalization APIs and result schemas remain unchanged.

`runrecord.Resolve` records `keyed-bulk-stages-v1`, the keyed no-worker-affinity
rule and stage-scoped FIFO/critical-path identities. Generic task/request counters
are unchanged; no shuffle pseudo-task inflates logical work. See the updated
production declaration/test indexes and [run-record specification](../run-records.md).
