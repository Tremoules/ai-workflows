# Agreed experimental strategy

Current implementation update (2026-11-07): [persistent worker pool](engine/persistent-pool.md) supports FIFO and criticalPath on T1/T2. [Fixed fork-join](engine/fixed-fork-join.md) supports FIFO and criticalPath on both topologies, with frozen branch lanes and four explicit region joins. Domain/CPU/model methods, worker running, policy selection and recording are shared. [MapReduce](engine/map-reduce.md) now supports both topologies and policies with persistent workers, explicit bulk stages and a keyed summary shuffle. Controlled benchmark campaigns remain future work.

Agreed on 2026-10-20; scope revised on 2026-10-22 for the approximately six-week
delivery window. This is the decision record for the next implementation and
evaluation phases. It describes planned work, not capabilities already present.
Mixed T1 and T2 sequential references are implemented as of 2026-10-22. The persistent pool, fixed fork-join and MapReduce with both policies are implemented;
benchmark infrastructure remains future work. See [engine.md](engine.md)
for shared architecture, [sequential T1](engine/sequential-t1.md) for current
behavior, and [design.md](design.md) for background and the relationship
to the submitted proposal and Gustavo's feedback.

Classification decision: the primary future workflow includes per-document
classification with dependency-driven pipelining. A separate classification-to-
summarization stage barrier is outside the primary scope and optional only if
time permits. T1 now implements the dependency contract sequentially; it no longer
uses one all-documents classification phase.

The required parallel strategies are now persistent worker pool, fixed fork-join,
and MapReduce, with the mixed sequential executor as reference. Fresh-goroutine
master-worker and dynamic fork-join are optional extensions, not deliverables.
The mixed report adds useful CPU lexical analysis alongside AI inference; see
[mixed-workload.md](mixed-workload.md) for its tasks, joins, and report fields.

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

Prepare each document with CPU preprocessing, classify it, release its summary
immediately after its classification has been validated, combine summaries within
each topic, and assemble the report. The compact diagram below shows only the
inference spine; the linked full visualization includes CPU preparation/analysis.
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

Prepare each document with CPU preprocessing, classify it, and then release its
predefined chunk-summary tasks.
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
T1 and T2 describe the inference/aggregation spine. In mixed experiments, both
also include the same corpus-analysis CPU side graph, which introduces its own
cross-document joins. The complete mixed DAG is not a purely nested tree.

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
document. Topic A does not otherwise wait for Topic B's summaries. The final report
joins all topic combinations and the CPU lexical findings. Its assembly is
deterministic Go work but remains a task
included in primary execution timing. A separate all-classifications-before-any-
summary mode is optional future work, not an additional experiment dimension now.

A small chain is an additional correctness/control workload, not a third principal
experimental topology. It exposes no task-level parallelism.

## Execution strategies and policy scope

Adapt the existing sequential executor as the reference. Add all three strategies
below and evaluate each on both T1 and T2 with FIFO and critical-path selection.
Worker means an application execution slot; Go goroutines are not OS threads.

| Strategy | Definition | Ready-task policy scope |
| --- | --- | --- |
| Persistent worker pool | Exactly `p` reusable worker goroutines receive work from a coordinator. | Global eligible-task selection. |
| Fixed fork-join | Predetermined branches/partitions run under the same execution bound, with explicit joins and no work migration. | Eligible work within fixed partitions or the current fork region. |
| MapReduce | Map summaries and keyed reduce aggregations execute through explicit stages; T2 includes document and intermediate/final topic reductions. | Eligible tasks within the active map or reduce stage. |

All three structures preserve the classification-to-summary pipeline. In MapReduce,
classification and summarization belong to document map processing with explicit
task dependencies, rather than separate global classification and summary stages.
Fixed fork-join also permits a branch to advance after its own classification.
Record any additional summary/reduce or fork-region barriers imposed by a structure;
do not introduce a global classification-to-summary barrier as an implementation
shortcut. Such additional barriers are distinct from the required membership gate.

Fresh-goroutine master-worker is excluded because its extra lifecycle comparison
is lower priority than workload, policy, and resource effects. Dynamic fork-join
is excluded because bounded recursive coordination and policy semantics add
implementation/validation cost and may overlap with the pool's dynamic dispatch.
If later implemented, neither may change chunk sizes or logical work in an
executor comparison. Work stealing is optional as well.

For fixed fork-join, freeze deterministic partition and branch traversal rules
before measured runs. For every implementation, record the exact policy scope,
partition mapping, join placement, and any extra barriers. A locally enforced
priority is not described as global priority. Barrier effects are part of the
execution-structure comparison, not evidence solely about FIFO versus priority.

Fixed fork-join and MapReduce must remain distinguishable: the former uses frozen
branch partitions and explicit joins, while the latter organizes keyed map/reduce
stages. Do not give the same dispatcher three names. Synchronization primitives
are correctness mechanisms, not a separate primary benchmark dimension.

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
| CPU lexical analysis | Worker-local feature/comparison outputs; coordinator merges in stable order, then publishes read-only corpus statistics/vectors. |
| Complete mixed report | Join all final AI topic summaries and the CPU lexical report fields. |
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

Worker and application inference settings are exposed through `-workers` and
`-inference-limit`. Backend parallelism remains independently configured. The CPU-relative worker grid does not represent GPU capacity.
At most `min(p, c)` synchronous model calls may be outstanding. Go-only tasks do
not acquire inference permits.

CPU tasks require a worker slot; inference tasks require a worker slot and an
inference permit. The coordinator itself does not reserve a CPU core or require
subtracting one from `p`. Synchronization is required with any concurrent workers,
not only when the count exceeds physical cores. Effective active inference is
also limited by backend capacity and the number of ready inference tasks.

With `p=8`, `c=4`, and feasible `q=4`, four workers may be occupied by inference
requests while up to four others execute ready CPU tasks. This is an opportunity,
not a utilization guarantee: dependency readiness and measured CPU task sizes
determine actual overlap. Profile the lexical work instead of adding artificial
loops to justify the worker grid. Go dispatch/admission controls GPU request
concurrency, not GPU kernels, streams, or hardware scheduling.

Make inference admission part of dispatch: reserve capacity before submitting a
model request and release it on completion, error, or cancellation. Avoid a deep
backend queue that removes ready-task priority decisions from the application.
Preserve dependency readiness and explicitly record admission waiting separately.

Pilot `q` values such as `1, 2, 4` for each model/context where feasible. For the
primary strategy comparison, freeze a tested `(c, q)` setting within each model
configuration. Investigate inference capacity separately afterward. Do not assume
four requests fit in VRAM or that more parallel requests improve throughput.

In an inference-only run, worker counts above both admission/backend capacity may
produce effectively the same inference concurrency. Mark these as saturation
controls rather than claiming different GPU parallelism. The four CPU-relative
worker counts remain the main CPU and mixed-workload grid; CPU work does not by
itself prove that more workers help. Test models separately rather than loading
multiple models on the GPU to manufacture additional capacity.

## Mixed CPU and inference workload

The report will contain AI-generated topic summaries, important terms per topic,
document pairs with substantial lexical overlap, and potential duplicate content
for human inspection. The CPU branch uses original source text, not AI embeddings
or an additional model. It does not remove documents or alter topic grouping.

Tasks include normalization and deterministic lexical counts per document, corpus
document-frequency reduction, per-document TF-IDF vector construction, bounded
batches of pairwise cosine comparisons, per-topic term aggregation, and stable
merging of report fields. The detailed contract and dependency visualization are
in [mixed-workload.md](mixed-workload.md).

CPU preparation releases each document's classification independently. Corpus
statistics wait for all document feature counts, but only on the CPU side graph;
this is not a new classification-to-summary barrier. Topic term aggregation also
requires finalized membership. Final report assembly joins CPU analysis and AI
topic results, so both are meaningful work contributing to completion.

Use the same CPU source-analysis graph, algorithms, and parameters in T1 and T2
for a given corpus. Keep AI aggregation differences explicit. Lexical similarity
flags overlap rather than proving semantic equivalence, plagiarism, factual
accuracy, or a definitive duplicate. Profile CPU cost and analyze it separately
from HTTP wait and backend inference.

## Workload scale and classification

Retain six documents as a functional smoke test. Pilot larger corpus sizes of
approximately `12, 48, 96` documents, initially keeping the same three topic names.
These sizes are starting candidates, not a promise to run every size in the final
matrix. Ensure selected performance workloads expose enough ready work for `p=16`.

Include balanced and skewed topic populations, uniform and skewed task costs, and
balanced/irregular nested decompositions. Record graph node/edge counts, width,
depth, document lengths, chunk counts, topic-group membership, aggregation levels,
and aggregation fan-in. Document generation seeds and source provenance must be
recorded. Model input/output limits must remain controlled.

Implement classification as one scheduled request per document in both topologies,
with incremental grouping in the coordinator. It participates in the same worker
and inference bounds as summarization. This replaces the current all-documents
request and avoids growing one unbounded classification prompt. Long documents
still require a documented bounded input representation or chunk-based
classification rule; per-document calls alone do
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

Pilot these four candidates with a target of three retained models:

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

Retain three models meeting useful-output requirements and representing
informative quality/resource tradeoffs, not simply the fastest responses. If fewer
qualify, document that constraint and revisit candidates/scope instead of keeping
unsuitable models to meet a quota.
Record exact model digest, quantization, backend, context, generation settings,
and software versions. Keep one model loaded at a time for isolated comparisons.

## Experiment matrix and measurement protocol

### Three evaluation tracks

| Track | Main question | Scope and controls |
| --- | --- | --- |
| Controlled CPU experiments | How do execution structures and policies respond to topology and task-cost skew? | CPU-bound synthetic T1/T2, all three strategies, both policies, `p={4,7,8,16}`, plus sequential; no Ollama or model dimension. |
| Mixed document analysis | How does scheduling behave when useful CPU analysis overlaps shared inference? | T1/T2 with lexical CPU tasks and AI tasks, all three strategies, both policies, four worker counts, three retained models, a small preselected corpus/variant set; fix `(c,q)` and generation settings within each comparison. |
| Inference-capacity investigation | How do admission/backend settings affect feasibility and throughput? | Use the persistent pool with FIFO as reference, representative inputs and controlled `p,c`; investigate feasible `q` values such as `1,2,4` across models, then repeat selected configurations to check transfer to other strategies/policies. |

Do not fully cross all inference settings, model parameters, sizes, and repetitions
with the complete strategy matrix. These tracks preserve the research dimensions
within the delivery window. Freeze the final selection after feasibility and run-
budget pilots; record any excluded/infeasible configuration and its reason.

The core parallel matrix for one workload variant and fixed resource setting is:

```text
2 topologies x 3 strategies x 2 policies x 4 worker counts
= 48 parallel configurations
```

Add a sequential reference for each equivalent workload/model setting. Add the
chain as a small control. Repeat the matrix for the selected balanced/skewed
variants and retained models only after feasibility pilots. This multiplicative
cost is why workload sizes and backend settings are screened first. Evaluate all
three retained strategies on both principal topologies rather than screening them out
because they do not match the expected winner. Report any infeasible combination
and its reason; never silently omit an unfavorable result.

For three retained models, the mixed core is 144 configurations per selected
corpus/variant and resource-setting selection, before repetitions. A naive cross
with three `q` settings and ten repetitions would already produce 4,320 runs;
that is a budget warning, not the planned campaign. Investigate `q` in its separate
track rather than automatically multiplying every core run.

Current context/output/timeout and CPU lexical parameters are configurable.
Temperature remains fixed at zero; no temperature CLI flag exists. Choose generation/context settings during pilots and freeze them for core
strategy comparisons. Any model-parameter sensitivity investigation is secondary,
predeclared, and bounded rather than another full Cartesian product.

Start from the proposal's 30 synthetic and 10 AI repetitions per configuration,
randomized configuration order, medians, and interquartile ranges. Estimate the
total run budget after pilots; record any revision before the final campaign.
Separate pilot estimates and model-selection data from measured evaluation runs.

Measure makespan, speedup against sequential, worker efficiency, readiness-to-
dispatch delay, inference admission waiting, and worker occupation. Record task
start/completion and structural barrier events so observed differences can be
explained. Worker occupation includes HTTP waiting; it is not CPU or GPU utilization.
HTTP elapsed time cannot separate exact backend queue time from GPU computation.
Also record CPU-task execution/CPU profiles, inference-task occupation, admission
waiting, graph sizes, comparison counts, and report quality. Profiling can perturb
timings; use diagnostic runs separately from the primary timed repetitions.

Primary execution timing starts after source loading and CLI preflight validation,
at configured workflow entry, including repeated validation/canonicalization and
initial task construction/registration and graph validation.
Scheduled CPU preparation and T2 chunk planning remain inside this interval.
It ends when the complete report task finishes.
Include CPU feature/statistics/vector/comparison tasks, classification, incremental
routing/dependency construction and validation, summary tasks, required joins, and
topic combinations and CPU report merging. Do not perform lexical preprocessing
outside the interval and then claim it as measured worker work. Save artifacts
outside that interval. An optional secondary metric ends at the last AI topic
combination; it excludes unfinished CPU analysis
and does not replace primary makespan. Synthetic runs use analogous release-to-
completion boundaries without pretending to perform AI calls.
Auxiliary classification-excluded experiments must label their different boundaries.
Use equivalent boundaries and task functions across strategies. Exclude model
loading through explicit warm-up/residency handling when measurement begins;
no warm-up feature is needed merely to continue functional development.

The implemented [run-record layer](run-records.md) saves a separate manifest with
resolved configuration, wall timings, backend usage, missing-data rules, and failure
records. Sequential timing starts at configured workflow entry, including repeated
validation before graph construction. Parallel scheduling/admission observations
and the controlled comparison harness remain future work.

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

1. Redesign the sequential reference around the mixed report: CPU preprocessing,
   lexical features, source-analysis graph, per-document classification, and the
   same T1/T2 task definitions intended for all parallel executors. This is now
   implemented for mixed T1 and T2. T2 uses explicit byte chunks, fixed reductions,
   bounded classification representation, and Go singleton joins; parallel execution
   has not started.
2. Define reusable, deterministic workload descriptions for T1 and T2, with the
   chain control, stable task IDs, validated dependencies, fixed aggregation order,
   and deterministic fake per-document classification. Define incremental routing,
   the membership-finalization gate, and deterministic T2 topic aggregation groups,
   while keeping early summaries and locally ready group combinations eligible.
3. Define executor/policy contracts and add the persistent worker pool with
   bounded dispatch, coordinator ownership, cancellation, and inference admission.
4. Add fixed fork-join and MapReduce without changing logical work;
   test their join/partition semantics and make policy scope inspectable.
5. Add critical-path estimation/ranking and synthetic tasks; verify readiness,
   bounds, failure shutdown, and stable report assembly before measuring.
6. Pilot the implemented bounded classification/chunking configuration, profile real CPU work,
   then run model/resource pilots and freeze retained models and workload limits.
7. Add the repeatable measurement harness and execute the three bounded evaluation
   tracks. Optional strategies and parameter sweeps follow only if time permits.

Use fake tasks, controlled channels, and a fake model to prove concurrency bounds,
dependency correctness, cancellation, declared-input isolation, and no leaked
workers. Use race detection where supported. Compare exact outputs with deterministic
fake/synthetic tasks; evaluate semantic quality rather than requiring byte-identical
live model prose. Keep the sequential implementation as the correctness reference.

Before final benchmarking, freeze partition rules, fork thresholds that preserve
the predefined workload, barrier placement, chunk/context budgets, maximum topic
group size, singleton handling, aggregation-tree construction rules, pilot cost
estimates, quality criteria, retained models, `(c, q)`, corpus variants, and run
budget, CPU tokenizer/weighting rules, comparison batch sizes, keyword/overlap
thresholds, and fixed model settings in a versioned experiment configuration.
These pilot-dependent values are the remaining decisions; the topology/strategy
comparison and ownership contracts
above are agreed now. Implementation status is described in engine.md; no benchmark results are implied.

The mixed T1 sequential reference now includes CPU source analysis and per-document
classification with typed results and membership-triggered registration. Before
T2 parallel comparisons, use the same predefined chunk/group tasks and
classification representation as its implemented sequential reference. The original one-call classification artifact
format has been replaced and is not a fair timing reference for mixed T1.

## Critical-path implementation status

[Critical-path selection](engine/critical-path.md) is implemented for the pool and fixed fork-join on T1/T2. Frozen family estimates are mandatory; the supplied development profile is unmeasured. Conservative route/chunk continuations refine on structural/routing outputs and disappear once the full graph is registered. Rank history is recorded. Pilot calibration and controlled performance evaluation remain future work.

## Fixed fork-join implementation decisions

The [fixed variant](engine/fixed-fork-join.md) supports FIFO and criticalPath with four joined
regions: document processing; source analysis/membership; topic work; report
assembly. Canonical document and configured topic indices map branches round-robin
to fixed lanes; pair batches map round-robin and joins use lane 1. There is no
migration or global classification-to-summary barrier. T2 descendants retain
their document/topic lane, so sibling groups within one branch are serialized.
This flat variant does not recursively fork subgroups. Extra region barriers
delay CPU/topic work relative to the pool; record those effects as structure,
not logical-DAG changes or FIFO-policy effects. The guide freezes exact mapping,
scope, barriers and record identity. Both executors reuse the same policy state, forecasts, ranks and audit history.
Fork-join selects highest logical rank across admissible current-region tasks on
idle assigned lanes. Ranks do not encode extra region barriers or resource
contention; these remain separate execution constraints.

Concurrent makespan now includes all worker joins and is versioned as
`workflow-joined-v2`. Older pool records stopped at report publication. Match
measurement boundaries when comparing runs.

## MapReduce implementation decisions

[MapReduce](engine/map-reduce.md) now implements the agreed third strategy with
one persistent worker set and shared policy/admission/coordinator mechanics.
The frozen `keyed-bulk-stages-v1` plan maps document work, optional T2 document
rounds/roots, shuffle/corpus, vectors, pairs, lexical reductions, T2 topic rounds,
topic roots and presentation to ordered stages. Groups/order/tasks are identical
to the reference; stage-wide barriers are additional execution constraints.

Membership publishes a canonical keyed index of document-summary references,
including empty topics. Topic reducers actually read leaves through their key's
index and may consume only same-key intermediate reducers. Worker assignment
remains dynamic within the active stage; keys do not pin workers. The shared
grouping helper supplies both domain topic construction and shuffle membership.
CPU topic terms still read original vectors. Stage spans, keys, exact shuffle
references/counts, policy identity and joined timing are recorded. The guide
details all added barriers, source references and tests. Critical-path ranks
remain logical-DAG estimates and do not encode stage barriers/resource contention.
