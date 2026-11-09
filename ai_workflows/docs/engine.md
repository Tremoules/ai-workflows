# Engine overview

This document describes the shared architecture and execution contracts. Detailed
behavior for each executor/topology combination belongs in the implementation
[guides below](#implementation-guides). Installation is covered in [setup.md](setup.md);
planned experiments and scope are covered in [strategy.md](strategy.md).

For a detailed source-level tour, read the [complete code walkthrough](engine/code-walkthrough.md).
It follows main/preflight, shared packages, executor selection, metrics and
persistence, with declaration and test indexes. The topology guides contain
concrete sequential reference traces.

Both T1 and T2 have sequential references.
Persistent worker pool, fixed fork-join and MapReduce support both topologies and policies.

## Implementation guides

| Dimension | Status | Documentation |
| --- | --- | --- |
| T1 topology | Implemented for all executors | [T1 graph guide](engine/topology-t1.md) |
| T2 topology | Implemented for all executors | [T2 graph guide](engine/topology-t2.md) |
| Sequential executor, T1/T2 | Implemented reference traversal | [Sequential executor](engine/sequential.md) |
| Persistent worker pool, T1/T2 | Implemented, FIFO / critical path | [Pool walkthrough](engine/persistent-pool.md) |
| Fixed fork-join, T1/T2 | Implemented, FIFO / critical path, fixed lanes and four regions | [Fork-join walkthrough](engine/fixed-fork-join.md) |
| MapReduce, T1/T2 | Implemented, FIFO / critical path, keyed bulk stages | [MapReduce walkthrough](engine/map-reduce.md) |
| FIFO policy | Default, all concurrent executors | [FIFO policy](engine/fifo.md) |
| Critical-path policy | All concurrent executors; frozen costs required | [Critical-path policy](engine/critical-path.md) |

The CLI selects these independently with `-executor sequential|masterWorker|forkJoin|mapReducer`
and `-topology T1|T2` (choose one value per flag). Defaults are `sequential`
and `T1`. All four executors are implemented. `masterWorker` means the persistent worker pool, `forkJoin` the
fixed fork-join strategy, and `mapReducer` MapReduce. Successful artifacts record
the selection in `workflow_config.executor`.

Topology defines the work and dependencies. The executor defines how eligible
work runs. Sequential T2 therefore executes chunk/group aggregation;
it must perform the same logical work as parallel T2 to provide a fair reference.

## Shared architecture

```text
CLI -> domain workflow builder -> executor -> task implementations
                                 |           |-- CPU lexical analysis
                                 |           |-- inference adapter -> Ollama
                                 |           |-- coordination/report assembly
                                 |-- coordinator-owned state and results
```

| Component | Responsibility | Current source |
| --- | --- | --- |
| CLI | Configuration, input paths, cancellation, invocation, saving | [cmd/ai-workflows](../engine/cmd/ai-workflows/main.go) |
| Domain workflow | Task construction, classification rules, topic routing, report content | [internal/analysis](../engine/internal/analysis/run.go) |
| Workflow engine | Typed task contracts, dependency validation, registration, execution | [internal/workflow](../engine/internal/workflow/sequential.go) |
| CPU algorithms | Source features, weighting, comparisons, stable reductions | [internal/lexical](../engine/internal/lexical/README.md) |
| Inference transport | Cancellable HTTP requests and response/input checks | [internal/ollama](../engine/internal/ollama/client.go) |

The generic workflow package has no document, model, or filesystem dependency.
The domain uses a small `Generator` interface, allowing fake inference in tests.
Task implementations and input-generation rules are reused across executors;
strategies must not silently change prompts, algorithms, or logical work.

## Task and result contracts

`Task[V]` declares a unique ID, dependency IDs, a resource label, a typed `Run`
function, and an optional `Expand` callback. `Results[V]` maps completed task IDs
to typed values. Local tasks communicate through these values, not JSON strings.
JSON is used at inference and artifact boundaries.

| Resource | Meaning |
| --- | --- |
| `cpu` | Scheduled computational work |
| `inference` | A model request; concurrent dispatch also requires inference admission |
| `coordination` | Membership joins and presentation/control work |

Labels describe requirements, not measured hardware utilization. The current
sequential executor records them without creating workers or enforcing a separate
inference semaphore. Specific model settings and workflow task IDs belong in the
implementation guides and configuration documentation.

A task sees only its declared predecessor outputs in a new dependency map.
Published payloads must be treated as immutable: nested slices/maps are not
recursively copied. The coordinator owns registration, completion state, and
result publication. Workers return outputs instead of mutating shared maps.

## Dependency management

Validate registered graphs before execution: reject blank/duplicate IDs, missing
functions, invalid resources, missing/repeated dependencies, and cycles. Readiness
requires successful completion of every declared predecessor. Priority can never
override dependencies.

Some routing is discovered at runtime. After a successful task, its `Expand`
callback runs in the coordinator and returns a complete registration batch. Check
the combined graph atomically before any added task executes. New tasks can refer
to existing/completed tasks and siblings in their batch, but cannot replace IDs or
reference unknown future tasks. New batches are inserted immediately after their
producer in definition order, allowing early branch progress. A failed expansion
is not published as completion.

The existing sequential executor chooses the first eligible task in definition
order and runs it synchronously. That is a stable reference, not a concurrent
FIFO scheduler. The concurrent executor guides describe ready queues, partitions, barriers and
admission behavior.

## Cancellation and failures

Pass one context through the executor, CPU tasks, and inference requests. Stop
subsequent work on failure or cancellation and propagate the cause. Completed
outputs may be returned to callers; the CLI saves only successful reports.
Concurrent implementations stop dispatching and wait for worker
shutdown. Progress callbacks, expansion, and result publication need explicit
ownership rather than unsynchronized access from workers.

Model transport validates input/response constraints; the domain separately
validates classifications and report prerequisites. Structural correctness does
not establish semantic model accuracy. Refer to the specific guide for current
prompt budgets, schema behavior, and failure limitations.

## Outputs and verification

Successful execution writes a complete Markdown report and structured results in
a fresh run directory. Current artifacts use schema version 2 with task outputs,
configuration, resolved dependency/resource descriptors, and execution order.
These descriptors are not a timed trace. Saving can leave partial artifacts if
filesystem writes fail; it does not overwrite previous runs.

The implemented [run record](run-records.md) saves a separate schema-1 `run.json`
with configuration, identity, metadata, and task/request observations. Failed or
canceled workflows retain this record without a complete domain report. Read-only
metadata probes, initial/final record writes, and domain saving are outside primary
timing. The thread-safe collector records parallel dispatch/admission events; controlled
campaigns remain future work.

Tests use deterministic CPU fixtures, fake inference, and local HTTP servers.
All suites live in the mirrored [tests tree](../engine/tests/README.md), separate
from production packages, and exercise their public interfaces.
Shared checks cover invalid graphs, dependency isolation, runtime registration,
cancellation, and result ownership. Domain/executor-specific checks and numerical
rules are documented alongside their implementation.

Run checks from `ai_workflows/engine/`:

```sh
go test ./...
go vet ./...
go build -o ../output/bin/ai-workflows ./cmd/ai-workflows
```

## Documentation layout and maintenance

The [code walkthrough](engine/code-walkthrough.md) is the shared entry point.
Read one [topology](engine/topology-t1.md) or [T2 topology](engine/topology-t2.md)
guide, one executor guide from the table above, and one applicable policy guide.
Source and test links in each guide trace the implementation; the walkthrough
contains the complete declaration and test indexes. Keep these guides aligned
when dispatch or graph construction changes.

Related documents: [mixed workload](mixed-workload.md), [topology diagrams](topologies.md),
[CPU algorithm specification](../engine/internal/lexical/README.md), and
[experimental strategy](strategy.md). These separate application behavior from
experimental plans and future capabilities.

## Ready-task policies

All concurrent executors support [FIFO](engine/fifo.md) and [critical-path selection](engine/critical-path.md).
They use the same rank/forecast component; fork-join filters candidates to the
current region and idle assigned lanes before priority selection. MapReduce
filters candidates to its active bulk stage and routes topic leaves through an
accepted keyed shuffle. Logical ranks
do not include its extra executor barriers or predict a resource-constrained schedule. Critical path requires frozen positive family estimates, uses conservative continuations for unresolved routing, and records rank changes; it never changes readiness dependencies.
