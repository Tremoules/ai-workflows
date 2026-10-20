# Agreed experimental strategy

Agreed on 2026-10-20. This is the decision record for the next implementation and
evaluation phases. It describes planned work, not capabilities already present.
Only the sequential baseline is implemented today. See [engine.md](engine.md)
for current behavior and [design.md](design.md) for background and the relationship
to the submitted proposal and Gustavo's feedback.

Classification decision: the primary future workflow includes per-document
classification with dependency-driven pipelining. A separate classification-to-
summarization stage barrier is outside the primary scope and optional only if
time permits. This decision does not change the existing two-phase implementation.

## Research objective and hypotheses

Compare every selected execution strategy on both selected DAG topologies. Measure
which configurations perform best and worst under stated conditions, and explain
the interaction between topology, task costs, policy, synchronization, and inference
capacity. Do not assign one strategy exclusively to its apparently natural topology.

The hypotheses established before implementation are:

- Broad independent work is a natural structural fit for master-worker execution.
- Nested decomposition is a natural structural fit for fork-join execution.
- Dynamic assignment may handle uneven costs better than fixed partitions.
- Critical-path priority may help when long remaining paths compete for capacity;
  symmetric graphs with equal costs may offer little distinction from FIFO.
- Shared inference capacity may dominate AI execution time and obscure differences
  that are visible with CPU-bound synthetic tasks.

These are testable expectations, not predicted winners or conclusions. A persistent
pool may perform well on both topologies; MapReduce may also suit summary aggregation.
Equivalent performance or an unexpected ranking is a valid result. Conclusions must
state the measured workloads, implementation choices, and resource limits.

## Selected topologies

See [DAG visualizations](topologies.md) for complete paired Mermaid examples with
eight documents, including the classification gate and local topic-group joins.

### T1: topic fan-out/fan-in DAG

Classify each document, release its summary immediately after its classification
has been validated, combine summaries within each topic, and assemble the report.
Eligibility does not guarantee immediate dispatch: worker/inference capacity and
the selected scheduling policy still decide when a ready task starts.

```mermaid
flowchart LR
    C1[Classify A] --> D1
    C2[Classify B] --> D2
    C3[Classify C] --> D3
    C4[Classify D] --> D4
    C1 --> M[Membership finalized]
    C2 --> M
    C3 --> M
    C4 --> M
    D1[Document A summary] --> TA[Topic A combination]
    D2[Document B summary] --> TA
    D3[Document C summary] --> TB[Topic B combination]
    D4[Document D summary] --> TB
    M --> TA
    M --> TB
    TA --> R[Report]
    TB --> R
```

This generalizes the current case study. Each topic combination depends only on
its own summaries and finalized membership, not other topics' summaries. It uses
one direct combination per populated topic, so selected workloads must fit that
request's context budget. The topology is called fan-out/fan-in, not swarm: the
tasks do not constitute autonomous agents communicating or planning their own work.

### T2: nested hierarchical DAG

Classify each document and then release its predefined chunk-summary tasks.
Combine chunks by document, combine groups of document summaries within each
topic, combine the intermediate results into a final topic summary, and assemble
the report. Both document and topic aggregation are hierarchical. Finalized
membership is required before constructing the topic aggregation groups.

```text
Report
  Topic A
    Final topic summary
      Group A1 summary
        Document A: classification -> chunk summaries -> document summary
        Document B: classification -> chunk summaries -> document summary
      Group A2 summary
        Document C: classification -> chunk summaries -> document summary
        Document D: classification -> chunk summaries -> document summary
  Topic B
    Final topic summary
      Intermediate group summaries from Topic B's documents
```

Arrows in execution flow go from chunk summaries toward the report. The outline
shows containment, not an instruction to execute the report first. Use balanced
and irregular variants: vary documents per topic, chunks per document, chunk
lengths, topic-group sizes, and aggregation levels. This is a nested decomposition,
not an arbitrary DAG with cross-branch dependencies. Its name describes structure,
not the fork-join executor: every selected strategy must also be tested on T2.

### Deterministic topic aggregation groups in T2

After membership finalization, order a topic's document IDs canonically and form
fixed groups bounded by a configurable maximum input count. Each intermediate
combination depends only on the summaries in its assigned group. For eight
documents and maximum group size four:

```mermaid
flowchart LR
    S1[Document summaries 1-4] --> G1[Group A summary]
    S2[Document summaries 5-8] --> G2[Group B summary]
    G1 --> T[Final topic summary]
    G2 --> T
```

Group A may run when summaries 1-4 are complete even if summaries 5-8 are still
running. The final topic task joins both group summaries. If the intermediate
outputs cannot fit one final request, use additional predefined aggregation levels
with the same bounded grouping rule. Stable group IDs and input order are part
of the workload definition, not choices made by the executor.

Use maximum group size rather than a completion percentage as the initial
configuration. Require a maximum of at least two to permit shrinking reductions.
A percentage could later help determine group size from finalized membership, but
it must never mean whichever fraction finishes first. That would make the tree
depend on execution order and change the work across scheduling strategies.

Count limits alone do not bound tokens: freeze summary length limits and a
conservative input-token budget that reserves space for instructions and output.
Group construction must be independent of task completion order and live summary
length variation. Use predetermined grouping based on those budgets, and report
an over-budget request rather than silently regrouping it for one executor.
Define small/singleton group handling consistently before final experiments.

Hierarchical summarization can lose details or compound omissions. Evaluate its
quality alongside performance; more aggregation levels are not automatically
better. T1 and T2 must use the same source corpus for paired comparisons where
both are feasible, while keeping their different aggregation work explicit.

Document/chunk boundaries and task IDs are established before a run. Topic routing
is discovered from classification results; the coordinator resolves the relevant
topic dependencies as those results arrive. For controlled scheduler-only runs,
prepared membership can additionally fix routing. Each strategy uses the same
task-generation rules and inference operations within a topology. Chunking rules
and aggregation fan-in limits must respect context budgets; freeze numeric limits
during pilots.

### Membership finalization and required joins

For document `d`, a validated `classify:d` completion makes `summarize:d` (T1)
or its `summarize-chunk:d:*` tasks (T2) eligible. These tasks do not wait for other
documents to finish classification. A free worker receives eligible work from its
coordinator; this requires no work stealing and no permanent document ownership.
Classification remains a prerequisite even if a generic summary prompt could
technically run independently; this is the agreed workflow contract.

The document set is known at loading time, but its topic membership is not.
Topic aggregation follows these dependency rules:

1. Every document classification must complete and pass validation before topic
   membership and topic aggregation groups can be finalized. No unclassified
   document can then join a topic or change its groups.
2. In T1, `combine-topic:t` waits for every document summary assigned to topic `t`.
3. In T2, each intermediate group task waits only for its own assigned input
   summaries, plus finalized membership. A document summary itself joins all of
   its chunk summaries. Higher aggregation levels join their assigned child outputs;
   the final topic task joins the roots needed to cover the entire topic.

Represent the first condition with a Go-only membership-finalization dependency
or an equivalent explicit coordinator condition. This is a required synchronization
point before topic combination, not a barrier blocking early summarization.
Empty topics can be declared empty only after membership is finalized.

These are local dependency joins, not arbitrary percentage-completion thresholds.
An intermediate T2 group need not wait for the remaining document summaries in
its topic. Transitively, the final topic summary still covers every assigned
document. Topic A does not otherwise wait for Topic B's summaries. The final report joins
all topic combinations. Its assembly is deterministic Go work but remains a task
included in primary execution timing. A separate all-classifications-before-any-
summary mode is optional future work, not an additional experiment dimension now.

A small chain is an additional correctness/control workload, not a third principal
experimental topology. It exposes no task-level parallelism.

## Execution strategies and policy scope

Keep the existing sequential executor as the reference. Add all five strategies
below and evaluate each on both T1 and T2 with FIFO and critical-path selection.
Worker means an application execution slot; Go goroutines are not OS threads.

| Strategy | Definition | Ready-task policy scope |
| --- | --- | --- |
| Master-worker | Coordinator launches a fresh goroutine per dispatched task, with at most `p` active tasks. | Global eligible-task selection. |
| Master-worker with persistent pool | Exactly `p` reusable worker goroutines receive work from a coordinator. | Global eligible-task selection. |
| Fixed fork-join | Predetermined branches/partitions run under the same execution bound, with explicit joins and no work migration. | Eligible work within fixed partitions or the current fork region. |
| Dynamic fork-join | Predefined nested work is released/assigned at runtime as capacity becomes available, with explicit joins and bounded active tasks. | Eligible work within the active dynamic fork regions. |
| MapReduce | Map summaries and keyed reduce aggregations execute through explicit stages; T2 includes document and intermediate/final topic reductions. | Eligible tasks within the active map or reduce stage. |

All five structures preserve the classification-to-summary pipeline. In MapReduce,
classification and summarization belong to document map processing with explicit
task dependencies, rather than separate global classification and summary stages.
Fixed fork-join also permits a branch to advance after its own classification.
Record any additional summary/reduce or fork-region barriers imposed by a structure;
do not introduce a global classification-to-summary barrier as an implementation
shortcut. Such additional barriers are distinct from the required membership gate.

Dynamic fork-join must not invent extra model operations or use different chunk
sizes from other strategies in the same comparison. Runtime decomposition exposes
an already specified task tree. Adaptive granularity that changes the logical
workload would be a separate experiment, outside the primary comparison.

For fixed fork-join, freeze deterministic partition and branch traversal rules
before measured runs. For every implementation, record the exact policy scope,
partition mapping, join placement, and any extra barriers. A locally enforced
priority is not described as global priority. Barrier effects are part of the
execution-structure comparison, not evidence solely about FIFO versus priority.

Work stealing is an optional later extension, not a sixth required primary strategy.
Using it must be explicit; dynamic fork-join does not silently imply work stealing.

### FIFO and critical path

FIFO selects the earliest enqueued eligible task. Establish canonical initial
insertion order from the task definitions and deterministic ordering within a
batch of released tasks. Record actual event order because concurrent completion
order can differ across runs.

Critical-path priority selects the eligible task with greatest upward rank:

```text
rank(v) = estimated_duration(v) + max(rank(successor))
rank(v) = estimated_duration(v)                         for a sink
```

Compute ranks on the shared logical DAG using separate pilot estimates, not times
learned from the measured run. Reuse those ranks across execution structures for
the same workload/model configuration. Extra stage barriers remain separately
documented execution constraints. Break rank ties by ready-queue insertion order,
then stable task ID. Missing estimates are a configuration error before execution.

Neither policy dispatches tasks with unfinished dependencies. In constrained
strategies, apply the same ordering rule to their permitted selection set. Include
cases where both policies induce the same ordering; do not manufacture a claimed
priority benefit when the graph offers none.

Live classification introduces unknown routing before labels are returned. The
priority implementation must account for that explicitly: estimate unresolved
paths using the greatest remaining cost among their possible topic routes, then
update ranks as routing becomes known, using the same frozen pilot cost estimates.
Potential routes inform priority only; they are not extra execution dependencies.
Use the same update rule in every strategy, record routing/rank changes, and never
read expected labels to obtain advance knowledge. Prepared-membership experiments
can compute exact structural ranks on their fixed graph before execution.

## Synchronization and ownership

Use a common correctness contract across strategies while keeping their execution
structures distinguishable. Synchronization mechanisms serve explicit purposes:

| State/event | Selected mechanism |
| --- | --- |
| Completed results and dependency counters | One coordinator owns and updates these maps; workers send completion messages through channels. |
| Worker inputs | Fresh snapshots containing only declared predecessor outputs; workers treat them as read-only. |
| Task dispatch/completion | Channels or equivalent explicit coordinator messaging. |
| Worker shutdown | `sync.WaitGroup`; all workers must exit before returning. |
| Fork regions and MapReduce stages | Explicit joins/barriers where required by that strategy, not a universal all-documents barrier. |
| Topic membership finalization | All classification results validated before any topic combination; summarization remains pipelined. |
| T1 topic join | Wait for all document summaries of that topic, not other topics' summaries. |
| T2 aggregation joins | Each document/group/parent waits for its own declared inputs; the final topic root transitively covers all assigned documents. |
| Outstanding inference | Counting semaphore or equivalent coordinator-owned admission counter. |
| Failure/interruption | Shared cancellation context, stop dispatching, cancel in-flight work, collect worker termination, return the failure. |

Workers do not concurrently mutate the shared results map. A mutex is allowed for
state that genuinely needs shared access, with its purpose documented, but is not
added merely to demonstrate locking. Never hold a results lock during inference.
Comparing mutex ownership against channel ownership is not another primary axis.
Serialize progress callbacks and reporting, and keep report order independent of
task completion order.

Bound active executable tasks, not recursive coordination frames. A parent waiting
for children must not retain a scarce execution slot needed by those children.
Failure must unblock joins and admission waits; returning early while worker
goroutines remain blocked is incorrect.

## Worker and inference configuration

Use the proposal machine's eight physical cores as the stated CPU reference,
distinguishing them from its 16 logical processors. Confirm hardware when running.

| Setting | Decision |
| --- | --- |
| Main worker counts `p` | `4, 7, 8, 16`: half, one below, equal to, and above eight physical cores. |
| Sequential reference | One task at a time, in addition to the four parallel worker settings. |
| CPU budget | `GOMAXPROCS=8` for the primary CPU experiments. |
| Application inference limit `c` | Explicit configurable bound on outstanding model requests. |
| Ollama parallelism `q` | Explicit recorded backend configuration, independent of `p` and `c`. |

Expose worker and inference settings through future configuration; these are not
current CLI flags. The CPU-relative worker grid does not represent GPU capacity.
At most `min(p, c)` synchronous model calls may be outstanding. Go-only tasks do
not acquire inference permits.

Make inference admission part of dispatch: reserve capacity before submitting a
model request and release it on completion, error, or cancellation. Avoid a deep
backend queue that removes ready-task priority decisions from the application.
Preserve dependency readiness and explicitly record admission waiting separately.

Pilot `q` values such as `1, 2, 4` for each model/context where feasible. For the
primary strategy comparison, freeze a tested `(c, q)` setting within each model
configuration. Investigate inference capacity separately afterward. Do not assume
four requests fit in VRAM or that more parallel requests improve throughput.

## Workload scale and classification

Retain six documents as a functional smoke test. Pilot larger corpus sizes of
approximately `12, 48, 96` documents, initially keeping the same three topic names.
These sizes are starting candidates, not a promise to run every size in the final
matrix. Ensure selected performance workloads expose enough ready work for `p=16`.

Include balanced and skewed topic populations, uniform and skewed task costs, and
balanced/irregular nested decompositions. Record graph node/edge counts, width,
depth, document lengths, chunk counts, topic-group membership, aggregation levels,
and aggregation fan-in. Document generation
seeds and source provenance. Model input/output limits must remain controlled.

Implement classification as one scheduled request per document in both topologies,
with incremental grouping in the coordinator. It participates in the same worker
and inference bounds as summarization. This replaces the current all-documents
request and avoids growing one unbounded classification prompt. Long documents
still require a documented bounded input
representation or chunk-based classification rule; per-document calls alone do
not guarantee context fit. Freeze that rule before experiments.

The primary experiment includes live classification and pipelining. Retain the
assignments and resulting graph for every run: output variation can change fan-in
and useful work. Compare routing and output quality before attributing differences
solely to scheduling. Do not discard classification errors or relabel them using
the answer key to preserve an expected graph.

Synthetic workloads use deterministic classification/routing to isolate scheduling.
An auxiliary AI scheduler-only experiment may reuse prepared, validated membership,
with classification excluded and clearly labelled. It is not the primary pipeline
or a staged-classification variant. Preparation can itself be parallel. The answer
key evaluates classification and never silently replaces model output.

Use CPU-bound synthetic implementations of both topologies first to control work
amounts and duration skew. Sleeps are useful for some correctness tests but do not
substitute for CPU work in performance experiments. AI and synthetic timings answer
different questions and must be analyzed separately.

## Model pilot and retention

Test these initial candidates before retaining two or three:

| Candidate | Pilot purpose |
| --- | --- |
| [qwen3:4b-instruct](https://ollama.com/library/qwen3:4b-instruct) | Existing functional reference. |
| [llama3.2:3b](https://ollama.com/library/llama3.2:3b) | Smaller candidate from another model family. |
| [gemma3:4b](https://ollama.com/library/gemma3:4b) | Similar parameter scale from another family; use text inputs only. |
| [qwen2.5:7b](https://ollama.com/library/qwen2.5:7b) | Larger quality/resource tradeoff candidate. |

These are pilot candidates, not a ranking or a claim about the newest models.
Evaluate classification accuracy, schema validity, summary faithfulness, important
fact coverage, completion failures, latency, GPU placement/memory, and feasible
concurrency. Define the quality rubric and acceptance rules before inspecting
pilot outcomes. Keep selection examples separate from final evaluation examples.

Retain two or three models meeting useful-output requirements and representing
informative quality/resource tradeoffs, not simply the fastest responses. If fewer
qualify, document that result instead of keeping unsuitable models to meet a quota.
Record exact model digest, quantization, backend, context, generation settings,
and software versions. Keep one model loaded at a time for isolated comparisons.

## Experiment matrix and measurement protocol

The core parallel matrix is:

```text
2 topologies x 5 strategies x 2 policies x 4 worker counts
= 80 parallel configurations per selected workload variant and model/backend setting
```

Add a sequential reference for each equivalent workload/model setting. Add the
chain as a small control. Repeat the matrix for the selected balanced/skewed
variants and retained models only after feasibility pilots. This multiplicative
cost is why workload sizes and backend settings are screened first. Retain all
five strategies on both principal topologies rather than screening out strategies
because they do not match the expected winner. Report any infeasible combination
and its reason; never silently omit an unfavorable result.

Start from the proposal's 30 synthetic and 10 AI repetitions per configuration,
randomized configuration order, medians, and interquartile ranges. Estimate the
total run budget after pilots; record any revision before the final campaign.
Separate pilot estimates and model-selection data from measured evaluation runs.

Measure makespan, speedup against sequential, worker efficiency, readiness-to-
dispatch delay, inference admission waiting, and worker occupation. Record task
start/completion and structural barrier events so observed differences can be
explained. Worker occupation includes HTTP waiting; it is not CPU or GPU utilization.
HTTP elapsed time cannot separate exact backend queue time from GPU computation.

Primary execution timing starts after loading and validating source inputs and
predeclared document/chunk structure, immediately before classification tasks are
released. It ends when the report task finishes. Include classification, incremental
routing/dependency construction and validation, summary tasks, required joins, and
topic combinations. Save artifacts outside that interval. An optional secondary
metric ends at the last topic combination; it does not replace primary makespan.
Auxiliary classification-excluded experiments must label their different boundaries.
Use equivalent boundaries and task functions across strategies. Exclude model
loading through explicit warm-up/residency handling when measurement begins;
no warm-up feature is needed merely to continue functional development.

Hold inputs, routing rules, prompts, aggregation order, seeds, context/output limits,
model digest, backend settings, CPU budget, and other relevant controls fixed
within a comparison. Document cache handling, background load, temperature/load
conditions, and failures. Do not count incomplete or invalid output as a fast
successful run. Temperature zero does not guarantee identical outputs across runs.
Assignments are held fixed in synthetic/prepared-membership experiments; in live
classification experiments they are recorded outcomes rather than assumed controls.

Report best/worst configurations within stated conditions, dispersion, useful-
output quality, and whether differences are meaningful at the observed variability.
Do not declare statistical significance from median ordering alone. Distinguish
topology effects from task-size/imbalance changes and structure-imposed barriers;
the two document topologies differ in task decomposition as well as shape.

## Implementation sequence and acceptance gates

1. Define reusable, deterministic workload descriptions for T1 and T2, with the
   chain control, stable task IDs, validated dependencies, fixed aggregation order,
   and deterministic fake per-document classification. Define incremental routing,
   the membership-finalization gate, and deterministic T2 topic aggregation groups,
   while keeping early summaries and locally ready group combinations eligible.
2. Define executor/policy contracts and add the two master-worker variants with
   bounded dispatch, coordinator ownership, cancellation, and inference admission.
3. Add fixed/dynamic fork-join and staged MapReduce without changing logical work;
   test their join/partition semantics and make policy scope inspectable.
4. Add critical-path estimation/ranking and synthetic tasks; verify readiness,
   bounds, failure shutdown, and stable report assembly before measuring.
5. Add scalable classification/chunking and configuration, then run model and
   resource pilots and freeze retained models and numeric workload limits.
6. Add the repeatable measurement harness and execute the predeclared final matrix.

Use fake tasks, controlled channels, and a fake model to prove concurrency bounds,
dependency correctness, cancellation, declared-input isolation, and no leaked
workers. Use race detection where supported. Compare exact outputs with deterministic
fake/synthetic tasks; evaluate semantic quality rather than requiring byte-identical
live model prose. Keep the sequential implementation as the correctness reference.

Before final benchmarking, freeze partition rules, fork thresholds that preserve
the predefined workload, barrier placement, chunk/context budgets, maximum topic
group size, singleton handling, aggregation-tree construction rules, pilot cost
estimates, quality criteria, retained models, `(c, q)`, corpus variants, and run
budget in a versioned experiment configuration. These pilot-dependent values are
the remaining decisions; the topology/strategy comparison and ownership contracts
above are agreed now. No implementation or benchmark results are implied by this doc.

The sequential reference must be adapted to the same per-document classification
and task definitions before performance comparisons. The current one-call,
all-document classification baseline performs different work and is not a fair
timing reference for the future pipelined workload without that adaptation.
