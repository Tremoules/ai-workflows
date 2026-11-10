# FIFO ready-task policy

FIFO is the default `-policy` value. This guide describes the shared policy for
the three concurrent executors on [T1](topology-t1.md) and
[T2](topology-t2.md). The [sequential guide](sequential.md) explains its stable
definition-order traversal: sequential accepts `policy=fifo` but has no
concurrent ready queue.

## Configuration and shared selector

[`main.run`](../../engine/cmd/ai-workflows/run.go#L21) parses the policy;
[`WorkflowConfig.Validate`](../../engine/internal/analysis/config.go#L37)
rejects an unknown name or a cost profile with FIFO. No frozen estimates are
needed. [`RunConfigured`](../../engine/internal/analysis/run.go#L66) creates
`ReadyPolicy{Name: "fifo"}` and passes it to the selected executor.

[`newReadyPolicy`](../../engine/internal/workflow/priority.go#L83) validates the
name. Its [`update`](../../engine/internal/workflow/priority.go#L97) returns
without forecasting or ranking, and its `choose` method calls
[`selectReady`](../../engine/internal/workflow/priority.go) with the executor's
admissibility predicate. Selection returns the first admissible entry in the
ready list. It does not reorder entries or emit rank updates.

## When entries enter and leave the queue

The coordinator first validates the registered graph. It enqueues initial roots
in definition order. After a successful completion and any atomic expansion, it
scans definitions again and appends newly ready tasks. Already queued entries
keep their positions. A task is ready only after every declared predecessor is
published. Completion arrival can therefore change when independent tasks enter
the queue; FIFO is relative to observed readiness, not task ID or source order.

An inference task blocked by the application inference limit stays queued while
the selector considers later admissible CPU or coordination tasks. It becomes
eligible again when capacity returns. This is the recorded
`fifo-admissible-v1` behavior, not strict head-of-line blocking.
The code path is visible in [`executeConcurrent`](../../engine/internal/workflow/concurrent.go#L13)
and the shared [`selectReady`](../../engine/internal/workflow/priority.go).

## Executor scope

| Executor | Eligible entries before FIFO selection | Code path |
| --- | --- | --- |
| [Persistent pool](persistent-pool.md) | Globally ready tasks, subject to idle worker and inference capacity | [`ExecutePoolWithPolicy`](../../engine/internal/workflow/pool.go#L14) |
| [Fixed fork-join](fixed-fork-join.md) | Ready tasks in the current region on idle assigned lanes, subject to inference capacity | [`ExecuteForkJoinWithPolicy`](../../engine/internal/workflow/forkjoin.go#L69) |
| [MapReduce](map-reduce.md) | Ready tasks in the active bulk stage, subject to idle worker and inference capacity | [`ExecuteMapReduceWithPolicy`](../../engine/internal/workflow/mapreduce.go#L51) |

The three executors expose FIFO convenience wrappers, while the application
calls the policy-aware forms. FIFO does not change task bodies, graph edges,
fixed lane ownership, MapReduce stage barriers or keyed reducer inputs. The
[critical-path guide](critical-path.md) explains the alternative choice among
the same currently admissible tasks.

## Verification and records

[`priority_test.go`](../../engine/tests/internal/workflow/priority_test.go)
checks selection and tie rules. The [pool](../../engine/tests/internal/workflow/pool_test.go),
[fork-join](../../engine/tests/internal/workflow/forkjoin_test.go), and
[MapReduce](../../engine/tests/internal/workflow/mapreduce_test.go) suites exercise
their respective eligibility constraints. Run records preserve the configured
policy and executor; FIFO produces no rank history. Scheduling depends on task
completion order, so a deterministic graph does not promise one concurrent
execution order.
