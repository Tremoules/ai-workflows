# Shared critical-path selection across concurrent executors

Implemented for all three concurrent executors on T1/T2, 2026-11-07. This is a ready-task policy, not another
executor or a change to lexical/inference work. FIFO remains the default.

## Run

From `ai_workflows/engine/`:

```sh
go run ./cmd/ai-workflows -executor masterWorker -topology T1 -workers 4 -inference-limit 2 -policy criticalPath -cost-profile ../data/costs/development.json
go run ./cmd/ai-workflows -executor masterWorker -topology T2 -workers 4 -inference-limit 2 -policy criticalPath -cost-profile ../data/costs/development.json
```

Use `-policy fifo` for the default pool policy. Sequential accepts only its default
`fifo` setting (its reference traversal is unchanged); criticalPath requires
`masterWorker`, `forkJoin` or `mapReducer`. Substitute either executor name in the commands. A cost profile is mandatory for criticalPath and rejected for FIFO rather
than silently ignored. The supplied [development profile](../../data/costs/README.md)
is explicitly unmeasured, not a calibrated pilot or benchmark conclusion.

## Frozen costs and validation

[LoadCostProfile](../../engine/internal/analysis/priority.go) strictly decodes named
JSON estimates in preflight, outside makespan. Every known task family is required,
even families used only by later T2 expansions. Values are positive estimated
nanoseconds, bounded at 10^12 per family. Missing/invalid costs fail before task
execution. The snapshot includes the values, source path and original-byte hash.
The [Costs type](../../engine/internal/workflow/priority.go) is shared by selection
code and recorded configuration; no estimate is learned from the measured run.

The example uses uniform per-family values to exercise mechanics. Freeze separate
pilot estimates for a given corpus/model/generation setup before performance work.
Changing estimates changes policy configuration, not the task bodies. Family
estimates also apply to empty/singleton coordination reductions, so predictions
can overestimate those instances; they are not precise CPU/GPU times.

## Upward rank and dispatch

The reusable [UpwardRanks](../../engine/internal/workflow/priority.go) method uses
reverse topological order over the registered graph:

```text
rank(v) = estimated_cost(v) + max(0, future_tail(v), rank(each successor))
```

A sink without a forecast has rank equal to its own cost. Future tails represent
the continuation **after** a node, without counting its cost twice. The graph is
validated and sums are checked for integer overflow. Unknown task families or
invalid hypothetical-tail targets are errors, not zero-cost fallback.

[ExecutePoolWithPolicy](../../engine/internal/workflow/pool.go),
[ExecuteForkJoinWithPolicy](../../engine/internal/workflow/forkjoin.go), and
[ExecuteMapReduceWithPolicy](../../engine/internal/workflow/mapreduce.go) select the greatest
rank among ready, currently admissible entries. Equal ranks retain ready-queue
insertion order; that order is unique, so no further task-ID tie occurs in this
queue representation. Initial/batch readiness uses stable definition order.
Priority never bypasses dependencies or the inference limit. A high-rank inference
task blocked by capacity stays queued while admissible CPU work can advance.

Each executor retains its own coordinator structure, dependency snapshots, Run
closures, expansion/publication and shutdown path across policies. All share
`ReadyPolicy` / `readyPolicy` for policy validation, forecasts, rank computation,
audit snapshots and selection; `PoolPolicy` is a compatibility alias. The existing
`ExecutePool`, `ExecuteForkJoin` and `ExecuteMapReduce` APIs remain FIFO wrappers. No work stealing is added.

### Fork-join eligibility and rank interpretation

The pool considers globally ready work. Fixed fork-join restricts candidates to
the active region and idle assigned lanes, then applies the same greatest-rank
selection across that permitted set. Both respect inference admission; equal
ranks preserve FIFO ties. A high-rank task in a busy lane/future region cannot
block lower-ranked admissible work or migrate to another lane. Existing region
joins and flat T2 branch affinity remain exactly as documented in the
[fork-join guide](fixed-fork-join.md).

Upward ranks and future tails describe the logical DAG; they do not add synthetic
edges for region joins or model fixed-lane contention, resource capacity or GPU
queueing. Thus criticalPath is a constrained ready-task heuristic, not the exact
critical path of the executor's final schedule. Logical graph/costs remain shared
across strategies; eligibility and extra barriers determine how priority can act.

## Unknown routing and dynamic T2 structure

Ranking only the initially registered DAG would undercount not-yet-created document
and topic trees. [priorityForecast](../../engine/internal/analysis/priority.go)
therefore provides conservative priority-only continuations until membership
expansion registers the full graph:

- For an unclassified document, consider the largest possible topic population:
  maximum known topic population plus all unclassified documents.
- For a classified document, use its own topic's known population plus every
  still-unclassified document, since all could join it.
- Estimate topic reduction height from that upper population and the fixed group
  size. T1 has one direct topic root; T2 includes intermediate levels and its root.
- Before a T2 preparation publishes its plan, loaded source byte length bounds
  chunk count conservatively: each nonempty chunk has at least one byte and
  normalization cannot enlarge this loaded source. This is deliberately loose,
  not eager chunking or a claim of precise predicted duration.
- After preparation, the registered chunk/document tree is exact; its summary
  root needs only the hypothetical topic continuation.
- Missing terms/lexical-report/final-report continuations are also represented
  from vectors, overlap, and membership, so the CPU branch is not treated as
  artificially finished before its future joins.

Each successful completion can reveal preparation/routing data, so ranks are
recomputed using the same frozen costs. No answer key is read. Membership is
published only after validated topic expansion; forecasts then disappear and
ranks follow the actual complete registered DAG. No final redundant recomputation
is done after every task has completed.

Forecasts are longest-potential-path estimates under the implemented conservative
population/height rule, not exact predictions of every unknown group assignment
or all source-dependent costs. They affect priority only: they are never extra
execution dependencies or phantom runnable tasks. Completed routing/plan data
refines them without using measured Run durations.

## Audit and measurement

`workflow_config.policy` and `cost_profile` are recorded in results and `run.json`.
The pool scheduler identifier is `critical-path-conservative-tails-v1`;
fork-join uses `critical-path-static-regions-conservative-tails-v1` and retains its
existing partition rule and region/placement observations.
The metrics snapshot contains `rank_updates`, each with workflow offset `at_ns`,
`ranks_ns` for registered tasks, and `future_tails_ns`. These owned snapshots
permit inspection of rank changes alongside task completion/classification data.
FIFO records an empty rank history. Request/task observations retain their existing
meanings and limits; the application still does not infer backend `q` or GPU use.

Rank recomputation and auditing are coordinator work included in makespan, outside
individual task Run durations. Current whole-graph recomputation uses `Order` and
stores complete maps after updates. It has measurable CPU/memory overhead that
can grow with the graph, and should be assessed before large benchmark campaigns.
Do not assume criticalPath is faster or treat an unmeasured profile as pilot data.

## Tests

[Policy tests](../../engine/tests/internal/workflow/priority_test.go) verify exact
upward ranks, asymmetric ordering against FIFO, stable ties, future-tail priority,
missing/invalid estimates and owned rank-history snapshots. Admission tests run
both policies and prove CPU progress around blocked model capacity.
[Pool parity](../../engine/tests/internal/analysis/pool_test.go) and
[fork-join parity](../../engine/tests/internal/analysis/forkjoin_test.go) compare every
typed task output and the final report against sequential for both topologies.
[CLI integration](../../engine/tests/cmd/ai-workflows/cli_test.go) exercises both
critical-path topologies for all three executors, frozen profile identity, and transition from forecast
tails to the complete graph. All use deterministic/fake models; no GPU is needed.


## MapReduce scope

[MapReduce](map-reduce.md) supplies the same shared `ReadyPolicy` and unchanged
domain forecasts, with candidates restricted to one active phase/round. Future
stages cannot open early, and priority never changes the frozen shuffle membership,
T2 grouping or input order. Logical ranks omit stage barriers and resource/worker
contention, as they omit extra fork-region barriers.

The scheduler identifier is
`critical-path-map-reduce-stages-conservative-tails-v1`. Stage/shuffle records
complement the same profile identity and rank-update audit. Shared policy tests
now run ordering/tie/forecast assertions through all three concurrent executors;
MapReduce parity/CLI tests exercise both topologies with the complete-graph
transition after membership publication. Costs remain frozen before execution.

## Application integration notes

### Critical-path integration

The [critical-path guide](critical-path.md) documents the policy shared by the pool, fixed fork-join and MapReduce. analysis/priority.go loads strict frozen cost profiles and forecasts unregistered continuations from plans/classification outputs. workflow/priority.go computes reverse-topological upward ranks. ExecutePoolWithPolicy, ExecuteForkJoinWithPolicy and ExecuteMapReduceWithPolicy share ReadyPolicy state for validation, forecasts, rank updates, audit and selection. The pool admits globally ready work; fork-join admits only the current region's tasks on idle fixed lanes. All three select highest logical rank and retain FIFO ties within their admissible scope. metrics records owned rank_updates. Main accepts -policy and -cost-profile; runrecord preserves all estimates and source identity. Full graph ranks replace conservative tails after membership expansion. No live Run duration updates costs.
