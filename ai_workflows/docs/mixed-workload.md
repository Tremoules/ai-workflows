# Mixed CPU and inference document analysis

Current implementation update (2026-11-07): [persistent worker pool](engine/persistent-pool.md) supports T1/T2 using the same domain and CPU methods, FIFO admission-aware dispatch, worker/inference bounds, and joined shutdown. Remaining planned features below are not implied implemented.

Agreed scope revision: 2026-10-22. Mixed T1 sequential now implements CPU lexical
analysis, per-document classification/summaries, and the complete report. T2
sequential now reuses the CPU branch with explicit chunks and hierarchical reductions.
Persistent pool and fixed fork-join support both policies and topologies; MapReduce remains future work. See [engine.md](engine.md)
for shared architecture, [sequential T1](engine/sequential-t1.md) for implemented
task flow/source references, and [strategy.md](strategy.md) for evaluation tracks.

## Useful report output

The final Markdown report will contain:

1. AI-generated topic summaries.
2. Important terms per topic, computed from source-document lexical statistics.
3. Document pairs with substantial lexical overlap, with scores and document IDs.
4. Potential duplicate content for human inspection, with the rule/threshold used.

Retain machine-readable CPU results and configuration alongside inference outputs.
High lexical similarity is not proof of semantic equivalence, plagiarism, factual
accuracy, or a definitive duplicate. Do not remove, skip, or reassign source
documents based on overlap in the primary workload. This keeps the summarization
work unchanged while adding a useful report section.

## Task families and dependencies

| Task family | Resource | Dependencies and output |
| --- | --- | --- |
| Prepare document | CPU worker | Loaded UTF-8 source; normalize document structure, prepare deterministic chunk boundaries, and compute lexical counts. Preserve a source representation suitable for model input. |
| Classify document | Worker + inference permit | That document's preparation only; return and validate one topic ID. |
| Summarize document/chunks | Worker + inference permit | That document's classification and prepared text/chunks; T1/T2 determine aggregation shape. |
| Finalize membership | Go coordination | All validated classifications; freeze topic membership and T2 aggregation groups. |
| Reduce corpus statistics | CPU worker | All document lexical counts; publish immutable document frequencies and vocabulary. |
| Build document vector | CPU worker | That document's counts and completed corpus statistics; output a sparse normalized TF-IDF vector. |
| Compare pair batch | CPU worker | Vectors for the exact document pairs in the batch; output scored pairs without shared writes. |
| Aggregate topic terms | CPU worker | Finalized membership and vectors for that topic's documents; output ranked important terms. |
| Merge overlap findings | CPU worker | All pair-batch outputs; apply frozen reporting thresholds, stable ranking, and result limits. |
| Assemble lexical report fields | Go coordination | Topic-term results and overlap/duplicate findings. |
| Assemble complete report | Go presentation | All final AI topic summaries and lexical report fields; stable topic/document ordering. |

The task families are implemented for sequential T1 through typed generic tasks.
T2 preparation constructs exact UTF-8-safe chunks and an explicit bounded
classification representation; T1 uses full documents. Model requests use the
client's conservative byte-budget guard; oversized source text fails without
truncation. This is not an exact model tokenizer. Lexical flags are listed in the
[README](../README.md#configuration).

Normalize lexical tokens separately from model input. Lowercasing, stop-word
filtering, and punctuation rules must not silently destroy the original text's
meaning or capitalization before it reaches the model.

## Shared CPU side graph

The following overview compresses many per-document and pair-batch tasks into
families. It is a dependency diagram, not an instruction to finish the whole
preparation family before starting any classification.

```mermaid
flowchart TB
    P["CPU: prepare each document independently"]
    C["Inference: classify each prepared document"]
    S["Inference: document/chunk summaries<br/>after their own classification"]
    M["Go: finalize membership<br/>all classifications"]
    A["Inference: T1 or T2 topic aggregation"]
    I["CPU: corpus document-frequency reduction<br/>all document feature counts"]
    V["CPU: per-document TF-IDF vectors"]
    B["CPU: independent pair-comparison batches"]
    O["CPU: merge overlap and potential-duplicate findings"]
    T["CPU: important terms per topic"]
    L["Go: lexical report fields"]
    R["Go: complete Markdown report"]
    P --> C
    C --> S
    C --> M
    S --> A
    M --> A
    P --> I
    P --> V
    I --> V
    V --> B
    B --> O
    V --> T
    M --> T
    O --> L
    T --> L
    A --> R
    L --> R
    classDef cpu fill:#ffedd5,stroke:#9a3412,color:#111827
    classDef go fill:#dbeafe,stroke:#1e40af,color:#111827
    class P,I,V,B,O,T cpu
    class M,L,R go
```

Corpus statistics require all document feature counts, but this join affects only
the lexical branch. Document classification and summarization continue independently.
Pair comparisons are corpus-wide, including cross-topic pairs, and do not require
classification labels. Topic-term aggregation does require finalized membership.
The final report joins both branches, so unfinished CPU analysis remains part of
primary makespan even after the last model call finishes.

The same source-analysis side graph is added to T1 and T2. Their names describe
the inference aggregation spine; the full mixed DAG also has cross-document
corpus-statistics dependencies. Do not claim the entire mixed graph is a pure tree.

## Deterministic lexical analysis contract

Use source term frequencies and corpus document frequencies to build TF-IDF
vectors, then compare vectors with cosine similarity. These are CPU algorithms
implemented in Go, not embeddings from another AI model. The mathematical method
is described in the [text feature extraction reference](https://scikit-learn.org/stable/modules/feature_extraction.html#text-feature-extraction);
this link does not introduce a Python or scikit-learn runtime dependency.

Implemented version `english-tfidf-v1` uses contiguous Unicode letters/numbers,
lowercasing, minimum token length two runes, and a fixed English stop-word list.
Model-readable text retains its case/punctuation. Raw term counts are weighted
by `ln((N+1)/(df+1))+1`, then L2-normalized. Empty vectors score zero. Topic terms
sum normalized source-vector weights in sorted document order, with term text
breaking score ties. There is no stemming, accent folding, or language detection.
See the [lexical algorithm README](../engine/internal/lexical/README.md) for exact rules.
These implementation defaults still need pilot validation before final experiments.

Partition unordered document pairs into deterministic bounded batches. Each pair
appears once, self-comparisons are excluded, and the batching is identical across
executors for the same corpus. For `D` documents there are `D*(D-1)/2` pairs.
Do not automatically store a dense matrix; keep vectors sparse and use a fixed
reporting/storage policy to bound memory as the corpus grows.

Workers produce local outputs. The coordinator merges counts, publishes immutable
statistics, and reduces comparison results in a stable order. No worker mutates
a shared results map, vocabulary, or vector concurrently. Go coordination work
may still consume CPU, but task resource labels distinguish it from substantial
scheduled CPU analysis and inference calls.

Keyword count, overlap/duplicate-candidate thresholds, comparison batch size,
and result limits are implemented configurable settings. Choose them with separate
pilot data and freeze them within scheduler comparisons. A threshold produces
a candidate for inspection, not a definitive duplicate judgement. Thresholds and
batch sizes are not automatically additional dimensions in the full experiment matrix.

## Resource-aware execution

- A scheduled CPU task requires one of `p` worker slots.
- An inference task requires a worker slot and an admission permit from `c`.
- Ollama's separately configured `q` limits backend per-model request parallelism;
  the GPU's internal execution remains managed by Ollama and its backend.
- Reserve inference capacity before dispatch so workers are not filled by requests
  waiting on an application semaphore while CPU tasks are ready.
- With `p=8`, `c=4`, and feasible `q=4`, up to four inference tasks and four CPU
  tasks can be in progress together, provided dependencies expose enough work.
- `GOMAXPROCS` limits simultaneous execution of Go code, not outstanding HTTP
  requests. CPU workers and an inference backend using CPU resources may contend;
  record actual model placement and backend settings.

The worker grid `{4,7,8,16}` is motivated by the eight-core machine for CPU/mixed
experiments, not by GPU core count. Profile the actual CPU branch first. Pairwise
work grows with the corpus but may still be inexpensive for these datasets; do not
inflate it through pointless repeats. Use controlled CPU-bound synthetic workloads
for interpretable scheduler results if real lexical tasks remain too small.

Use Go CPU/block/mutex profiles in diagnostic runs to distinguish computation,
HTTP waiting, and synchronization. Do not conflate elapsed worker occupation with
active CPU usage or GPU utilization. See [Go diagnostics](https://go.dev/doc/diagnostics#profiling).

## Sequential reference and delivery scope

Mixed T1 is now implemented with these CPU task families, per-document model calls,
late-bound topic tasks, and schema-v2 saved outputs. The supplied corpus executes
36 tasks with 15 model calls and 15 unique pair comparisons at default settings.
Tests cover analytical TF-IDF fixtures, zero vectors, pair coverage, bounded top-K,
stable rankings, validation, cancellation, and complete report joins.

T2 sequential now adds chunk/document and grouped topic aggregation while
preserving these CPU components. See its [guide](engine/sequential-t2.md) for
classification sampling and singleton semantics. A parallel T2 run must later be compared with
sequential T2, not sequential T1. Required future parallel executors are persistent
worker pool, fixed fork-join, and MapReduce. See the
[strategy](strategy.md#experiment-matrix-and-measurement-protocol) for the 48-configuration
core and separate CPU/mixed/inference-capacity tracks. No performance measurements
or parallel executor is implemented by this T1 change.
