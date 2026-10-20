# Execution strategies and measurement roadmap

Status reviewed on 2026-10-20: only the sequential engine is implemented. This
document describes future approaches and evaluation, not completed experiments.
For current behavior and source references, see [engine.md](engine.md).

The subsequent [agreed strategy](strategy.md), dated 2026-10-20, settles the main
choices previously left open here: two principal topologies, all five execution
strategies on both, policy scopes, synchronization ownership, and worker values.
It is the decision record for future implementation; this roadmap supplies
background. Pilot-dependent resource and workload limits remain to be frozen.
The agreed future classification design is per-document and pipelined: each
validated classification releases its document/chunk summaries. Topic combination
waits for all classifications to finalize membership and for its own summaries.
The current two-phase engine described below has not yet been changed.

The implementation establishes current behavior.
[`gustavo_tips.txt`, lines 1–8](../../gustavo_tips.txt#L1) guides the provisional
roadmap. The [formal proposal](../../project_proposal/main.tex#L41) records the
submitted methodology. The roadmap broadens that proposal; documenting an
approach alone did not commit to every combination. The agreed strategy now
defines the selected primary matrix and its policy-scope qualifications.

## Contents

- [Current workload and implementation status](#current-workload-and-implementation-status)
- [Separate the experimental dimensions](#separate-the-experimental-dimensions)
- [Execution structures](#execution-structures)
- [Work distribution and ready-task policies](#work-distribution-and-ready-task-policies)
- [Workers and model-call concurrency](#workers-and-model-call-concurrency)
- [Experiment direction](#experiment-direction)
- [Measurements and controls](#measurements-and-controls)
- [Integration with the current engine](#integration-with-the-current-engine)
- [Roadmap versus formal proposal](#roadmap-versus-formal-proposal)
- [Initial inference setup and maintenance](#initial-inference-setup-and-maintenance)

## Current workload and implementation status

The example has six text documents and three predefined topics. The engine
classifies documents, validates assignments, summarizes each document, combines
summaries by topic, and assembles a Markdown report. Classification is a phase
boundary because it determines the remaining graph's topic dependencies.

After classification, document summaries are independent. Each topic combination
needs only its own document summaries; the report needs all combinations. Empty
topics return a fixed explanation without inference. Group sizes are unrestricted.
The [engine walkthrough](engine.md#classification-and-workflow-construction)
explains the actual task construction.

| Capability | Status |
| --- | --- |
| Generic tasks, graph validation, sequential execution | Implemented. |
| Loading, classification, summaries, topic combination, saved report | Implemented. |
| Parallel master–worker or persistent worker pool | Planned candidates. |
| Fixed/dynamic fork–join and MapReduce | Exploratory execution structures from the tips. |
| Work stealing | Exploratory distribution strategy. |
| Concurrent FIFO ready queue | Planned policy; absent from the sequential engine. |
| Critical-path priority | Planned; cost estimates and priority scheduling absent. |
| Application model-call concurrency controls | Planned; no current concurrency flag or admission limiter. |
| Synthetic workloads, timing, warm-ups, repeated benchmark runner | Planned; not implemented. |
| Multiple-model experiments | Optional investigation. |

The current baseline executes at most one task at a time. Its stable topological
ordering breaks ties using task-definition order, without estimating durations.
There is no worker pool, and its ordering is not a concurrent FIFO scheduler.

## Separate the experimental dimensions

The tips mention concepts at different levels. Keep these levels explicit so
comparisons answer a clear question:

| Dimension | Question | Candidates |
| --- | --- | --- |
| Execution structure | How is work organized and joined? | Master–worker, pool, fixed/dynamic fork–join, MapReduce. |
| Distribution | Where does ready work wait, and how do workers obtain it? | Central dispatch/queue, worker-local queues with stealing. |
| Ready-task policy | Which eligible task should be selected next? | FIFO, critical-path priority. |
| Inference concurrency | How many requests may be outstanding and processed? | Application admission limit and backend parallelism. |
| Workload | What graph and task costs are executed? | Topologies, widths, cost distributions, document sets. |

For example, a persistent master–worker pool can use a centralized FIFO queue or
a priority queue. Work stealing usually introduces local queues and therefore
changes how a global priority policy can be enforced. MapReduce naturally fits
summary/aggregation stages, but does not by itself define a general DAG policy.
Compare selected compatible configurations rather than assuming a full Cartesian
product is necessary or meaningful.

## Execution structures

The following are candidate meanings for experiments, not existing code APIs.
Because “master–worker” is often used to include pools, define the distinction
explicitly when implementing a comparison.

| Approach | Coordination and dependencies | Intended use and tradeoff |
| --- | --- | --- |
| Master–worker with per-task workers | A coordinator starts a bounded number of task goroutines, receives completions, and releases dependents. Each goroutine ends with its task. | Simple dynamic dispatch for arbitrary DAGs; compare per-task goroutine lifecycle overhead against reuse. Go goroutines are not necessarily OS threads. |
| Master–worker with a persistent pool | A coordinator maintains readiness; a fixed set of long-lived workers repeatedly takes eligible tasks. Completions unlock dependents. | Reuses workers and makes the in-flight task bound explicit; central coordination can become a bottleneck for very short tasks. |
| Fixed fork–join | Predetermined branches or partitions execute concurrently under a concurrency bound, followed by an explicit join. | Suits known independent batches; fixed partitions can leave workers idle with skewed costs, and stage-wide joins can delay eligible work. |
| Dynamic fork–join | Branches can create or subdivide further work at runtime, with bounded execution and joins before parents complete. | Can adapt task granularity and uneven workloads, but adds coordination overhead. Define equivalent work before comparing it to a predefined DAG. |
| MapReduce | Map operations summarize documents; reduce operations combine summaries by validated topic key, followed by report assembly. | Natural fit for this case study; group skew and stage barriers can limit overlap. A structured workload model rather than a universal DAG scheduler. |

In future versions, each document's classification precedes its own summaries,
but independent classification and summary tasks may overlap. All classifications
must complete before topic membership is final and topic combinations can start.
A MapReduce version must preserve this pipeline, membership rules, and source
isolation. A fixed fork–join version must document any extra barriers, without
silently adding a classification-to-summary stage barrier.

For dynamic fork–join, distinguish runtime decomposition of predefined work from
model-driven invention of new workflow steps. The proposal studies predefined
workflows. If decomposition changes task count or meaning, evaluate it separately
rather than attributing differences solely to scheduling.

## Work distribution and ready-task policies

### Central dispatch and work stealing

Central dispatch maintains a shared view of dependency counts and eligible work.
Workers receive only tasks whose predecessors completed successfully. It is a
straightforward starting point for both FIFO and critical-path comparisons.

Work stealing gives workers local queues; an idle worker obtains eligible work
from another worker. It can help uneven workloads, but synchronization and stealing
have costs. Dependency readiness still needs coordination: placing an unready
task in a queue cannot make it executable. Document stealing order and interaction
with priority in any implemented variant.

### FIFO

A concurrent FIFO policy dispatches tasks in the order they enter the ready queue.
It must not dispatch a blocked task just because it appears earlier in the input.
For reproducibility, document initial insertion order and ordering of simultaneously
released tasks; concurrent completion can affect arrival order. The baseline's
static topological ordering alone does not implement this behavior.

### Critical-path priority

The [proposal, line 42](../../project_proposal/main.tex#L42) ranks ready tasks by
estimated longest remaining path cost, including their own estimated duration,
using estimates from separate pilots. For a task `v`, the intended rank is:

```text
rank(v) = estimated_duration(v) + max(rank(successor))
rank(v) = estimated_duration(v)                         when v has no successors
```

Dispatch the highest-ranked ready task when capacity becomes available. Rank
never overrides readiness. Document tie-breaking and missing-estimate handling
when implementing the policy; neither exists today. This adapts HEFT's upward
ranking without heterogeneous processor assignment. It can favor long dependent
sequences competing for limited workers, but inaccurate estimates and shared
inference contention can reduce its benefit.

## Workers and model-call concurrency

A workflow worker executes one task at a time. Worker count `p` limits tasks in
progress. A worker is not a model instance, CPU core, or GPU core. An inference
task submits an HTTP request and waits for output.

| Control | Meaning |
| --- | --- |
| Workflow workers `p` | Application task concurrency. |
| `GOMAXPROCS` | Limit on simultaneous execution of Go code on CPU threads; not goroutine count. |
| Application inference limit `c` | Possible future bound on outstanding model requests; not implemented. |
| Backend model parallelism `q` | Concurrent inference capacity configured in Ollama, commonly through `OLLAMA_NUM_PARALLEL`. |
| Inference CPU threads | Backend CPU execution setting, separate from Go workers. |

Each inference task issues one synchronous request, so at most `p` requests could
be outstanding in a future parallel executor; an additional admission limit would
bound this by `min(p, c)`. The report and empty-topic tasks issue no requests.

With `p = 4` and backend capacity `q = 1`, four eligible inference tasks could have
outstanding requests while only one is processed and the others wait, subject to
backend admission limits. Record actual backend settings and behavior; do not
infer effective capacity from worker count alone.

Concurrent inference shares GPU compute and VRAM. A single inference already uses
GPU resources internally, so GPU core count is not an appropriate basis for `p`.
More workers or greater backend parallelism may increase queueing, memory use,
or contention instead of reducing makespan. The application currently neither
changes Ollama settings nor measures backend queue time or GPU utilization.

## Experiment direction

### Worker counts

The [tips, line 1](../../gustavo_tips.txt#L1) suggest at least four distinct values:
roughly half capacity, one below capacity, capacity, and above capacity. Add a
sequential baseline regardless of those choices.

Define reference capacity `N` before choosing values. For CPU-bound synthetic
work, it can be a stated CPU execution budget aligned with `GOMAXPROCS`. With
`N = 8`, the agreed set is `{4, 7, 8, 16}`, plus the sequential baseline. The
reference is eight physical cores and `GOMAXPROCS=8`; recheck hardware before
running. For another machine, explicitly redefine the grid rather than silently
changing what capacity means.

For model workloads, a CPU-relative worker grid can still be studied, but does
not describe GPU inference capacity. Record `p` and backend parallelism separately.
Backend capacity remains a pilot decision separate from the agreed CPU-relative
worker values.

### Workloads and topology

Begin with CPU-bound synthetic tasks to control work amounts and duration skew,
then use document analysis to study shared inference constraints. A sleep simulates
waiting rather than CPU work and should not replace a CPU-bound synthetic task.

The [tips, line 7](../../gustavo_tips.txt#L7) suggest two principal topologies.
The agreed choices are topic fan-out/fan-in DAG and nested hierarchical DAG,
with balanced and irregular variants. T2 includes document chunk aggregation and
grouped intermediate topic aggregation with local input joins. Its name does not
prescribe a fork-join executor; all five strategies are tested on both topologies.
A chain remains a small correctness control.
See [strategy.md](strategy.md#selected-topologies) for their precise definitions.
Document graph size, width, depth, and uniform/skewed costs so comparisons are
interpretable. Six documents remain a functional example, not the final workload.

### Model concurrency and model choice

First compare scheduling while holding model-call capacity fixed. Then vary
inference concurrency separately, recording workers and backend settings. An
application admission limiter, if added, is distinct from backend capacity.

The [tips, line 8](../../gustavo_tips.txt#L8) optionally suggest two or three models
because task suitability can vary. Keep each scheduler comparison within a fixed
model configuration. Record classification and summary quality as well as time:
a model that quickly produces unsuitable output is not equivalent useful work.
Model tags, quantization, and feasible concurrency need pilots before the matrix
is finalized.

## Measurements and controls

None of this instrumentation exists yet. The
[proposal, lines 46–48](../../project_proposal/main.tex#L46) supplies the starting
methodology:

| Measurement | Intended interpretation |
| --- | --- |
| Makespan `T_p` | Elapsed time from defined workload start to successful completion under `p` workers. |
| Speedup `T_seq / T_p` | Improvement over sequential execution for equivalent work and fixed controls. |
| Worker efficiency `T_seq / (p * T_p)` | Application efficiency relative to worker count; not GPU utilization. |
| Task queue delay | Time from dependency readiness to dispatch/start; define timestamp locations consistently. |
| Worker busy time | Time occupied executing/waiting for tasks; an HTTP wait counts as occupation, not CPU execution. |

Record loading, classification, graph construction, execution, and saving boundaries
so the makespan interval is explicit and consistent across policies. If both
scheduling-only and end-to-end times are reported, label them separately.

A future inference limiter would need admission timestamps to separate its waiting
from dispatch delay. HTTP elapsed time combines network, backend waiting, and
inference; it cannot establish GPU utilization or exact backend queue time.

The initial measurement protocol is:

- Use warm-ups and exclude model loading from timed inference runs; define cache
  and model-residency handling consistently.
- Start with 30 synthetic and 10 AI repetitions per configuration, randomized
  policy order, medians, and interquartile ranges, as proposed.
- Hold inputs, graph membership, seeds, prompts, model configuration, context and
  output limits, backend threads, and inference parallelism fixed within a
  controlled fixed-graph comparison. For the agreed live-classification experiment,
  membership is instead a recorded outcome; compare resulting graphs before
  attributing differences solely to scheduling. The proposal specifies `GOMAXPROCS=8`.
- Record hardware, software versions, settings, run order, and failures. Verify
  dependencies and successful completion; do not count incomplete output as a
  successful fast run.
- Control competing load and check feasibility during pilots, particularly GPU
  memory and sustained load/heat. Interpret synthetic and AI results separately.

### Keeping the graph comparable

Model-generated classification defines topic membership. Reclassification can
change fan-in and useful work. The agreed primary future experiment includes
per-document classification and dependency-driven overlap with summarization;
retain generated assignments and graphs so these differences can be detected.
Topic combination requires finalized membership and all of its own summaries.
There is no primary staged-classification alternative.

Use deterministic routing in synthetic experiments. An auxiliary scheduler-only
AI experiment may prepare validated membership and reuse it, with the exclusion
of classification explicitly labelled. The current CLI cannot load saved
classification. Never silently replace runtime output with the example answer key.
Fix pilot cost estimates independently of measured runs and examine output quality;
temperature zero alone does not establish identical outputs or execution times.
See [strategy.md](strategy.md#experiment-matrix-and-measurement-protocol) for the
primary timing boundary, which includes classification through report completion.

## Integration with the current engine

Reusable boundaries already exist:

- [`Task` and `Results`, sequential.go line 11](../internal/workflow/sequential.go#L11)
  separate dependencies from task implementations.
- [`analysis.Run`, run.go line 43](../internal/analysis/run.go#L43) owns the
  classification boundary; [`buildTasks`, line 99](../internal/analysis/run.go#L99)
  constructs the document-analysis graph.
- [`Generator`, run.go line 16](../internal/analysis/run.go#L16) separates model
  calls from workflow logic; the client and fake generators can support later executors.

Future needs include executor selection, bounded dispatch, synchronized results
and dependency release, coordinated failure/cancellation, and measurement metadata.
Preserve declared-input isolation, validation before executing each graph, and
report order independent of completion order. Concurrent workers must not mutate
the current ordinary results map without synchronization. Decide whether progress
callbacks are serialized before reusing them in parallel execution.

Exploit each topic's own dependencies rather than accidentally imposing an
all-documents summary barrier, except for documented structure-specific joins.
Enforce the separate all-classifications membership gate before topic combination,
while allowing summaries to start after their own classification. A global
classification-to-summary barrier is optional future work, outside primary scope.
Add behavioral checks for concurrency bounds, dependencies, cancellation, and
output equivalence as implementations arrive. No new public API or CLI flag is
defined here.

## Roadmap versus formal proposal

| Topic | Formal proposal | Current provisional direction from the tips |
| --- | --- | --- |
| Strategies | Sequential, FIFO, critical-path priority. | Also explore master–worker variants, fixed/dynamic fork–join, MapReduce, and work stealing; distinguish structures from policies. |
| Worker counts | `{1, 2, 4, 8}`. | Agreed `{4, 7, 8, 16}` plus sequential, using eight physical cores as reference. |
| Topologies | Chain, fork–join, layered DAGs. | Agreed topic fan-out/fan-in DAG and nested hierarchical DAG with grouped topic aggregation; chain as a small control. |
| Model | Fixed model for controlled comparisons. | Pilot four candidates, then retain two or three suitable models for controlled comparisons. |
| Inference concurrency | Held fixed as a control. | Also study it separately, not invisibly between policy comparisons. |
| Measurements | Makespan, speedup, worker efficiency, queue delay, busy time; repeated controlled trials. | Retain as the starting methodology and refine with pilots. |

The proposal remains unchanged. The [agreed strategy](strategy.md) settles the
principal scope and matrix. Freeze pilot-dependent settings and detailed execution
rules before the measured campaign. These future plans do not change the current
implementation walkthrough.

## Initial inference setup and maintenance

Previously recorded user output confirmed Ollama 0.40.6, `qwen3:4b-instruct` with
ID `0edcdef34593`, 100% GPU placement on an RTX 3080 with 10 GiB VRAM, a 4096-token
context, a 3.2 GB reported loaded size, and the `llamacpp` backend. These describe
the initial smoke test, not a fresh verification or frozen benchmark configuration.
The current CLI defaults to an 8192-token context.

As strategies arrive, update status, interfaces, line references, and experiment
decisions here and in [engine.md](engine.md). Keep implemented behavior and
exploratory choices distinct. For future backend configuration work, consult the
[Ollama concurrency reference](https://docs.ollama.com/faq#how-does-ollama-handle-concurrent-requests)
and verify behavior against the installed version; this roadmap assumes no backend
defaults.
