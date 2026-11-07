# Critical-path selection in the persistent worker pool

Implemented for T1 and T2, 2026-11-07. This is a ready-task policy, not another
executor or a change to lexical/inference work. FIFO remains the default.

## Run

From `ai_workflows/engine/`:

```sh
go run ./cmd/ai-workflows -executor masterWorker -topology T1 -workers 4 -inference-limit 2 -policy criticalPath -cost-profile ../data/costs/development.json
go run ./cmd/ai-workflows -executor masterWorker -topology T2 -workers 4 -inference-limit 2 -policy criticalPath -cost-profile ../data/costs/development.json
```

Use `-policy fifo` for the default pool policy. Sequential accepts only its default
`fifo` setting (its reference traversal is unchanged); criticalPath requires the
pool. A cost profile is mandatory for criticalPath and rejected for FIFO rather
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

[ExecutePoolWithPolicy](../../engine/internal/workflow/pool.go) selects the greatest
rank among ready, currently admissible entries. Equal ranks retain ready-queue
insertion order; that order is unique, so no further task-ID tie occurs in this
queue representation. Initial/batch readiness uses stable definition order.
Priority never bypasses dependencies or the inference limit. A high-rank inference
task blocked by capacity stays queued while admissible CPU work can advance.

The same coordinator, exactly-p workers, dependency snapshots, Run closures,
shared expansion method, publication rules and shutdown path serve both policies.
The existing `ExecutePool` API remains a FIFO wrapper. No work stealing is added.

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
The run-level scheduler identifier is `critical-path-conservative-tails-v1`.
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
[Topology parity](../../engine/tests/internal/analysis/pool_test.go) compares every
typed task output and the final report against sequential for both topologies.
[CLI integration](../../engine/tests/cmd/ai-workflows/cli_test.go) exercises both
critical-path topologies, frozen profile identity, and transition from forecast
tails to the complete graph. All use deterministic/fake models; no GPU is needed.
