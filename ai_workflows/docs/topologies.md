# DAG topology visualizations

Revised 2026-10-22 for the mixed CPU/inference workload and three retained executors.
Both T1 and T2 are implemented sequentially. The diagrams
show dependency structure and potential concurrency, not current parallel execution. Open this Markdown file on GitHub to see the rendered graphs,
or use a Markdown preview with Mermaid support. The diagrams remain editable text
in Git; no image-generation or drawing application is needed.

See [strategy.md](strategy.md) for the full experimental decisions and
[engine overview](engine.md) for shared architecture and
[sequential T1 guide](engine/sequential-t1.md) and
[sequential T2 guide](engine/sequential-t2.md) for implemented behavior.

## Reading the graphs

- An arrow `A --> B` means B requires A's successful completion, not that the
  same worker must execute both tasks.
- All incoming dependencies must finish before a task is eligible. Capacity and
  FIFO/critical-path selection determine when eligible work actually starts.
- Classification and summaries are model calls. Membership finalization and final
  report assembly are Go-only coordination/presentation work. Orange nodes denote
  scheduled CPU analysis; these do not acquire inference permits.
- The membership node requires every classification. It never blocks early
  document or chunk summarization.
- Workers, channels, semaphores, and executor-specific extra barriers are not
  graph nodes here. Both graphs can be executed by the persistent pool, fixed
  fork-join, and MapReduce. CPU task-family boxes compress the detailed side graph
  in [mixed-workload.md](mixed-workload.md); they are not each one indivisible task.

For a readable paired example, both diagrams use eight documents and two topics:
documents 1-4 belong to Topic A, and documents 5-8 belong to Topic B. These labels
illustrate one possible classification result; actual routing is discovered from
the model. This is not a change to the six-document, three-topic sample dataset.

Both inference spines also include the same source-analysis CPU side graph. Corpus
statistics join document feature counts, without blocking classification or summaries.
The complete report joins final AI topic results, important terms, and overlap/
potential-duplicate findings. The complete mixed graph therefore has additional
cross-document dependencies beyond the named inference topology.

## T1: Topic fan-out/fan-in DAG

Each classification releases only its own document summary. A topic combination
waits for finalized membership and all document summaries assigned to that topic.
Topic A does not wait for Topic B's summaries, or vice versa.

```mermaid
flowchart TB
    P1["CPU prepare document 1<br/>text and lexical counts"]
    P2["CPU prepare document 2<br/>text and lexical counts"]
    P3["CPU prepare document 3<br/>text and lexical counts"]
    P4["CPU prepare document 4<br/>text and lexical counts"]
    P5["CPU prepare document 5<br/>text and lexical counts"]
    P6["CPU prepare document 6<br/>text and lexical counts"]
    P7["CPU prepare document 7<br/>text and lexical counts"]
    P8["CPU prepare document 8<br/>text and lexical counts"]
    C1["Classify document 1"]
    C2["Classify document 2"]
    C3["Classify document 3"]
    C4["Classify document 4"]
    C5["Classify document 5"]
    C6["Classify document 6"]
    C7["Classify document 7"]
    C8["Classify document 8"]
    S1["Summarize document 1"]
    S2["Summarize document 2"]
    S3["Summarize document 3"]
    S4["Summarize document 4"]
    S5["Summarize document 5"]
    S6["Summarize document 6"]
    S7["Summarize document 7"]
    S8["Summarize document 8"]
    I["CPU corpus document frequencies"]
    V["CPU per-document vectors<br/>task family"]
    B["CPU pair-comparison batches<br/>task family"]
    O["CPU merge overlap and<br/>potential-duplicate findings"]
    T["CPU important terms per topic<br/>task family"]
    M["Finalize topic membership<br/>Go: validate all classifications"]
    TA["Combine Topic A<br/>documents 1-4"]
    TB["Combine Topic B<br/>documents 5-8"]
    R["Assemble final report<br/>Go: AI summaries and lexical findings"]

    C1 --> S1
    C2 --> S2
    C3 --> S3
    C4 --> S4
    C5 --> S5
    C6 --> S6
    C7 --> S7
    C8 --> S8
    C1 --> M
    C2 --> M
    C3 --> M
    C4 --> M
    C5 --> M
    C6 --> M
    C7 --> M
    C8 --> M
    S1 --> TA
    S2 --> TA
    S3 --> TA
    S4 --> TA
    S5 --> TB
    S6 --> TB
    S7 --> TB
    S8 --> TB
    M --> TA
    M --> TB
    TA --> R
    TB --> R

    P1 --> C1
    P1 --> I
    P2 --> C2
    P2 --> I
    P3 --> C3
    P3 --> I
    P4 --> C4
    P4 --> I
    P5 --> C5
    P5 --> I
    P6 --> C6
    P6 --> I
    P7 --> C7
    P7 --> I
    P8 --> C8
    P8 --> I
    I --> V
    V --> B
    B --> O
    V --> T
    M --> T
    O --> R
    T --> R

    classDef cpu fill:#ffedd5,stroke:#9a3412,color:#111827
    class P1,P2,P3,P4,P5,P6,P7,P8,I,V,B,O,T cpu
    classDef coordination fill:#dbeafe,stroke:#1e40af,color:#111827
    classDef aggregation fill:#dcfce7,stroke:#166534,color:#111827
    class M,R coordination
    class TA,TB aggregation
```

The direct topic combination requires an input budget large enough for all of
its document summaries. There is no classification-to-summary global barrier.

## T2: Nested hierarchical DAG

This example gives every document two chunks and uses a maximum topic group size
of two document summaries. Balanced chunk counts keep the drawing readable;
experiments will also vary chunk counts, lengths, and branch depth.

Each document summary joins its chunk summaries. After membership is finalized,
Topic A has fixed groups `{1, 2}` and `{3, 4}`, while Topic B has groups `{5, 6}`
and `{7, 8}`. Each group can combine as soon as its own two document summaries are
ready. Final topic summaries join their group results; the report joins the topics.

```mermaid
flowchart TB
    P1["CPU prepare document 1<br/>text and lexical counts"]
    P2["CPU prepare document 2<br/>text and lexical counts"]
    P3["CPU prepare document 3<br/>text and lexical counts"]
    P4["CPU prepare document 4<br/>text and lexical counts"]
    P5["CPU prepare document 5<br/>text and lexical counts"]
    P6["CPU prepare document 6<br/>text and lexical counts"]
    P7["CPU prepare document 7<br/>text and lexical counts"]
    P8["CPU prepare document 8<br/>text and lexical counts"]
    C1["Classify document 1"]
    C2["Classify document 2"]
    C3["Classify document 3"]
    C4["Classify document 4"]
    C5["Classify document 5"]
    C6["Classify document 6"]
    C7["Classify document 7"]
    C8["Classify document 8"]
    K11["Summarize chunk 1.1"]
    K12["Summarize chunk 1.2"]
    K21["Summarize chunk 2.1"]
    K22["Summarize chunk 2.2"]
    K31["Summarize chunk 3.1"]
    K32["Summarize chunk 3.2"]
    K41["Summarize chunk 4.1"]
    K42["Summarize chunk 4.2"]
    K51["Summarize chunk 5.1"]
    K52["Summarize chunk 5.2"]
    K61["Summarize chunk 6.1"]
    K62["Summarize chunk 6.2"]
    K71["Summarize chunk 7.1"]
    K72["Summarize chunk 7.2"]
    K81["Summarize chunk 8.1"]
    K82["Summarize chunk 8.2"]
    D1["Combine document 1 chunks"]
    D2["Combine document 2 chunks"]
    D3["Combine document 3 chunks"]
    D4["Combine document 4 chunks"]
    D5["Combine document 5 chunks"]
    D6["Combine document 6 chunks"]
    D7["Combine document 7 chunks"]
    D8["Combine document 8 chunks"]
    I["CPU corpus document frequencies"]
    V["CPU per-document vectors<br/>task family"]
    B["CPU pair-comparison batches<br/>task family"]
    O["CPU merge overlap and<br/>potential-duplicate findings"]
    T["CPU important terms per topic<br/>task family"]
    M["Finalize membership and fixed groups<br/>Go: all classifications validated"]
    GA1["Combine Topic A group 1<br/>documents 1 and 2"]
    GA2["Combine Topic A group 2<br/>documents 3 and 4"]
    GB1["Combine Topic B group 1<br/>documents 5 and 6"]
    GB2["Combine Topic B group 2<br/>documents 7 and 8"]
    TA["Final Topic A summary"]
    TB["Final Topic B summary"]
    R["Assemble final report<br/>Go: AI summaries and lexical findings"]

    C1 --> K11
    C1 --> K12
    C2 --> K21
    C2 --> K22
    C3 --> K31
    C3 --> K32
    C4 --> K41
    C4 --> K42
    C5 --> K51
    C5 --> K52
    C6 --> K61
    C6 --> K62
    C7 --> K71
    C7 --> K72
    C8 --> K81
    C8 --> K82
    K11 --> D1
    K12 --> D1
    K21 --> D2
    K22 --> D2
    K31 --> D3
    K32 --> D3
    K41 --> D4
    K42 --> D4
    K51 --> D5
    K52 --> D5
    K61 --> D6
    K62 --> D6
    K71 --> D7
    K72 --> D7
    K81 --> D8
    K82 --> D8
    C1 --> M
    C2 --> M
    C3 --> M
    C4 --> M
    C5 --> M
    C6 --> M
    C7 --> M
    C8 --> M
    D1 --> GA1
    D2 --> GA1
    D3 --> GA2
    D4 --> GA2
    D5 --> GB1
    D6 --> GB1
    D7 --> GB2
    D8 --> GB2
    M --> GA1
    M --> GA2
    M --> GB1
    M --> GB2
    GA1 --> TA
    GA2 --> TA
    GB1 --> TB
    GB2 --> TB
    TA --> R
    TB --> R

    P1 --> C1
    P1 --> I
    P2 --> C2
    P2 --> I
    P3 --> C3
    P3 --> I
    P4 --> C4
    P4 --> I
    P5 --> C5
    P5 --> I
    P6 --> C6
    P6 --> I
    P7 --> C7
    P7 --> I
    P8 --> C8
    P8 --> I
    I --> V
    V --> B
    B --> O
    V --> T
    M --> T
    O --> R
    T --> R

    classDef cpu fill:#ffedd5,stroke:#9a3412,color:#111827
    class P1,P2,P3,P4,P5,P6,P7,P8,I,V,B,O,T cpu
    classDef coordination fill:#dbeafe,stroke:#1e40af,color:#111827
    classDef aggregation fill:#dcfce7,stroke:#166534,color:#111827
    class M,R coordination
    class D1,D2,D3,D4,D5,D6,D7,D8,GA1,GA2,GB1,GB2,TA,TB aggregation
```

There is deliberately no edge from `D3` or `D4` to `GA1`: group A1 can advance
while the other group is unfinished. All classifications still feed `M`, because
unknown membership could change the fixed grouping. There is no direct `M` edge
to chunk or document summary tasks, so those can progress before membership is
finalized. Final topic coverage of every document follows transitively through
the group dependencies.

For larger topics, additional fixed aggregation levels follow the same local-join
rule. Group size two is an illustration, not the frozen experimental setting.
Maximum group size, token budgets, singleton handling, and exact task counts are
specified by the eventual workload configuration, consistently across executors.
The CPU source-analysis branch is identical between T1 and T2 for the same corpus;
only the AI aggregation structure changes. Lexical findings do not drop documents.

## What the diagrams do not imply

These graphs express dependencies, not a timeline, worker assignment, or a claim
about which strategy wins. Independent branches may overlap, but actual overlap
depends on workers, inference admission, backend capacity, and policy scope.
Document any structure-specific extra barriers separately instead of silently
adding them to one implementation's workload. CPU corpus-statistics synchronization
is not a classification-to-summary barrier. T1 and T2 perform different
aggregation work; comparisons must report that difference and output quality.
