# Final campaign results

These are the results of the final measured campaign, `campaign-large-q4`, written to
be quoted in the report. Pilot evidence and the decision to drop c = 2 are in
[pilot-findings.md](pilot-findings.md). Every number below comes from the campaign's
`runs.csv` and `analysis/`; see [Reproducing](#reproducing).

Ratios are median(reference) / median(candidate) over **paired rounds**, with 95%
bootstrap confidence intervals that resample whole rounds. Above 1 means the candidate
is faster or smaller. "Significant" means the 95% CI excludes 1.

## Campaign

| Item | Value |
| --- | --- |
| Matrix | T1 and T2 × masterWorker / forkJoin / mapReducer × FIFO / criticalPath × workers 4 7 8 16 × client limits c = 1 and 4, plus one sequential baseline per topology: 98 configurations |
| Repetitions | 30 usable runs per configuration, in 30 seeded, randomized rounds: **2,940 runs** |
| Outcome | 2,940 / 2,940 usable; no supplemental rounds; one uninterrupted 36.5 h session (25–27 Nov 2026) |
| Backend | Ollama 0.40.16, `OLLAMA_NUM_PARALLEL=4`, `OLLAMA_MAX_LOADED_MODELS=1`, `qwen3:4b-instruct` Q4_K_M (digest `0edcdef3…`), model resident before every run |
| Generation | context 8192, max 1024 output tokens, temperature 0, 5 min request timeout |
| Client | `GOMAXPROCS=8`; frozen cost profile `qwen3-4b-instruct-document-analysis-large-sequential-v1` |
| Workload | `document-analysis-large`: 20 documents, 5 topics. T1: 98 tasks, 45 model requests. T2: 208 tasks, 135 model requests. 50 CPU tasks per run in both |
| Quality | Classification accuracy 100% and complete output in all 2,940 runs. Summary quality not evaluated |
| GPU | RTX 3080 in compute state P2 throughout; max 65 °C; power ≤ 323 W (limit 320 W); 8.0 GB VRAM peak |

An earlier attempt on Ollama 0.40.18, which had auto-updated, crashed the GPU four
times within minutes, each time with `CUDA error: unknown error`. Rolling back to
0.40.16, the version used for calibration, removed the problem entirely. Report this
as a backend stability note.

## 1. Makespan

### The client inference limit is the dominant factor

| Topology | c = 1 (median) | c = 4 (median) | c = 1 / c = 4 | Significant |
| --- | --- | --- | --- | --- |
| T1 | 25.8–27.5 s | 13.7–16.8 s | **1.76×** (1.50–2.30) | 24 / 24 |
| T2 | 89.5–89.7 s | 43.5–45.9 s | **1.99×** (1.94–2.08) | 24 / 24 |

Speedup against the sequential baseline (T1 28.9 s, T2 89.8 s), as medians over the
four worker counts and both policies, with the range in brackets:

| Topology | Limit | masterWorker | forkJoin | mapReducer |
| --- | --- | --- | --- | --- |
| T1 | c = 1 | 1.06 (0.98–1.13) | 1.12 (0.98–1.14) | 1.12 (0.98–1.13) |
| T1 | c = 4 | **2.12** (1.76–2.26) | 1.72 (1.65–2.17) | 1.84 (1.73–2.17) |
| T2 | c = 1 | 1.00 (1.00–1.01) | 1.00 (1.00–1.00) | 1.00 (1.00–1.01) |
| T2 | c = 4 | **2.07** (2.05–2.08) | 2.00 (1.97–2.02) | 1.96 (1.95–1.98) |

At c = 4 every configuration is significantly faster than sequential (48 / 48). At
c = 1 there is no real speedup. T1's apparent 1.06–1.12× at c = 1 is a prompt-cache
artifact, not scheduling. Within the same cache stratum, T1 concurrent executors at
c = 1 are in fact 0.3–1.6% *slower* than sequential (section 3.1). With one request in
flight at a time, the workflow is inference-bound and runs at the speed of a single
model stream.

At c = 4 a configuration's speedup is labelled `configuration_speedup` in
`comparisons.csv`, because the concurrent run also has a higher client limit than the
sequential baseline.

### Executor: masterWorker is fastest at c = 4, and the T2 differences are significant

| Comparison at c = 4 | T2 median ratio | T2 significant | T1 median ratio | T1 significant |
| --- | --- | --- | --- | --- |
| masterWorker vs forkJoin | masterWorker **3.6% faster** | 7 / 8 | masterWorker about 17% faster | 1 / 8 |
| masterWorker vs mapReducer | masterWorker **5.4% faster** | 8 / 8 | masterWorker about 14% faster | 0 / 8 |
| forkJoin vs mapReducer | forkJoin 1.8% faster | 4 / 8 | mapReducer about 8% faster | 0 / 8 |

T1 shows the same direction as T2, but its prompt-cache variance (section 3) hides it
in the paired comparison. Comparing within cache strata removes that noise: masterWorker
is then **2.9% faster than forkJoin (4 / 8 significant) and 2.4% faster than
mapReducer (3 / 8)** on T1 at c = 4 (section 3.1). At c = 1 the executors are indistinguishable (ratios
0.99–1.01), since they all wait on one request at a time.

### Policy and worker count: no makespan effect

- **FIFO vs criticalPath:** the median ratio is 0.999–1.027 per topology and limit, and
  47 of 48 comparisons are not significant. The one significant case (T2, c = 1) is
  0.3% slower under criticalPath.
- **Workers (4 → 7, 8, 16):** T2 differences are within ±1–3%, and only 6 of 36
  comparisons are significant, in both directions. None are significant in T1.

Both follow from the workflow being inference-bound. At c = 4, 7–22 ready inference
tasks are typically waiting for a slot. The order of dispatch and the number of CPU
workers cannot shorten the GPU work, and CPU work is below 0.05% of makespan
(section 4).

### Ranking

The rule, declared before data collection: lowest median makespan among
configurations with 30 usable runs, no failures, and complete output. It is applied
per topology.

| Topology | Lowest observed median | Median (IQR) | Leader vs runner-up | Verdict |
| --- | --- | --- | --- | --- |
| T1 | masterWorker · FIFO · p = 16 · c = 4 | 12.78 s (4.61 s) | 1.003 [0.755, 1.299] vs masterWorker · criticalPath · p = 4 | **No established winner**: the CI includes 1 against the next 6 |
| T2 | masterWorker · criticalPath · p = 7 · c = 4 | 43.12 s (1.33 s) | 1.002 [0.989, 1.016] vs masterWorker · criticalPath · p = 8 | **No established winner**: the top 8 are all masterWorker, within 1.4% |

Supported conclusion: **masterWorker at c = 4**, with policy and worker count
interchangeable, is the best setup on this backend. The data does not single out one
exact configuration.

### Topology

The T2/T1 makespan ratio is 3.45× (3.03–3.53) at c = 1 and 2.95× (2.53–3.45) at c = 4.
T2 does different logical work: 3× the model requests and 3.6× the output tokens. So
this is not a scheduler speedup. T2 gains slightly more from c = 4 because it exposes
more parallel inference.

## 2. Backend throughput

| | c = 1 | c = 4 |
| --- | --- | --- |
| Generation per stream (tokens/s, median) | 170 (T1), 172 (T2) | 79 (T1), 90 (T2) |
| Aggregate generation | about 170 tok/s | about 320–360 tok/s |
| GPU utilization during runs | 87% (T1), 89% (T2) | 81% (T1), 82% (T2) |
| GPU power | 307–314 W | 297–304 W |

Four concurrent streams roughly double aggregate output, which matches the about 2×
makespan gain. Utilization and power stay high at both limits, and there was no
thermal or power throttling (max 65 °C).

## 3. T1 prompt-cache reuse is a coin flip

About half of all T1 runs miss Ollama's prompt cache: 364 / 750 at c = 1 and 373 / 720
at c = 4. Their cached share of prompt tokens falls from about 0.95 to about 0.1.

| T1 | Cache hit | Cache miss |
| --- | --- | --- |
| c = 1 median makespan | 25.2 s | 29.6 s |
| c = 4 median makespan | 12.6 s | 17.2 s (+35%) |

A miss is **independent of the configuration**. The miss share is 41–57% for every
executor, policy, and worker count, including sequential (16 / 30), with no
systematic pattern. It is also
independent of the previous run: the four transition counts are 360–373 each. It
depends on which of the 4 server slots a request lands in.

It explains:

- T1's wide spread (IQR about 4.5 s against about 1.2 s for T2)
- why T1 executor differences are not significant
- T1's apparent c = 1 "speedup": the sequential baseline's median fell in the miss
  group, while cache-hit runs are 25.2 s for sequential and concurrent alike

T2's prompts share less prefix, and T2 is not affected this way. Report cache reuse
(`ollama_cached_prompt_tokens_per_prompt_token`) next to T1 timings.

### 3.1 T1 comparisons within cache strata

Because a miss does not depend on the configuration, T1 can be compared fairly inside
each stratum. The split is clean: every T1 run has a cached share either at most 0.3
(737 misses) or above 0.8 (733 hits), so the threshold of 0.5 classifies nothing
ambiguously. For each comparison the script takes the median ratio inside the hit
stratum and inside the miss stratum, and combines them as their geometric mean, which
weights both strata equally. The 95% CI resamples runs inside every
(configuration, stratum) group, about 15 runs each. Within-round pairing is not used,
because a round's two runs rarely land in the same stratum; the randomized round order
still spreads drift evenly.

Median makespan per stratum, all worker counts and policies pooled:

| T1 | c = 1 hit | c = 1 miss | c = 4 hit | c = 4 miss |
| --- | --- | --- | --- | --- |
| sequential | 25.18 s | 29.16 s | | |
| masterWorker | 25.19 s | 29.64 s | **12.25 s** | **16.91 s** |
| forkJoin | 25.19 s | 29.64 s | 12.78 s | 17.29 s |
| mapReducer | 25.19 s | 29.73 s | 12.73 s | 17.17 s |

Significant comparisons, unstratified paired (section 1) against stratified:

| T1 comparison | Paired | Stratified | Stratified effect |
| --- | --- | --- | --- |
| Executor at c = 4: masterWorker vs forkJoin | 1 / 8 | **4 / 8** | masterWorker 2.9% faster (median; 0.3–6.5% per cell) |
| Executor at c = 4: masterWorker vs mapReducer | 0 / 8 | **3 / 8** | masterWorker 2.4% faster (0.7–4.3%) |
| Executor at c = 4: forkJoin vs mapReducer | 0 / 8 | 1 / 8 | none (forkJoin 1.9% faster to 5.0% slower) |
| Executor at c = 1 | 1 / 24 | 2 / 24 | none (±1%) |
| Policy (FIFO vs criticalPath) | 0 / 24 | 1 / 24 | none |
| Workers (vs p = 4) | 0 / 36 | 4 / 36 | none; within ±1% at c = 1 and ±5% at c = 4, in both directions |
| c = 4 vs c = 1 | 24 / 24 | 24 / 24 | c = 4 is 1.75–1.91× faster |
| Concurrent vs sequential at c = 1 | (apparent 1.06–1.12× speedup) | **18 / 24 slower** | concurrent 0.3–1.6% slower |
| Concurrent vs sequential at c = 4 | 24 / 24 | 24 / 24 | see below |

Stratified speedup against sequential at c = 4, as the median over worker counts and
policies, with the range in brackets:

| T1, c = 4 | masterWorker | forkJoin | mapReducer |
| --- | --- | --- | --- |
| Speedup | **1.88×** (1.85–1.89) | 1.83× (1.75–1.86) | 1.83× (1.80–1.86) |

What this changes:

1. **masterWorker's lead holds on T1 too.** Its makespan is lower in both strata, and
   the T1 effect (2.4–2.9%) is a little smaller than on T2 (3.6–5.4%). The paired T1
   ratios of about 14–17% in section 1 were inflated by cache noise; these are the
   numbers to quote.
2. **The real T1 speedup at c = 4 is about 1.83–1.88×**, with a narrow range. The
   wide 1.65–2.26 range in section 1 came from which stratum each median fell in.
3. **At c = 1 the concurrent executors carry a small, real overhead** of about 1%
   against sequential (median 0.8–1.0% per executor). It is the cost of running the
   scheduler, the worker pool, and the limiter when only one request can be in flight.
   This is the opposite of the apparent speedup, which was cache luck.
4. **Policy and worker count still make no difference.** The handful of significant
   cells is what chance produces among this many comparisons. Several of them involve
   one slow cell, forkJoin·FIFO·p8·c4.

Single cells have only about 15 runs per stratum, so per-cell results are noisier than
the direction they share. The conclusions above rest on that shared direction.

## 4. CPU/lexical view: large differences that do not reach makespan

Each run executes 50 CPU tasks (lexical preparation, corpus statistics, vectors, pair
comparisons, term aggregation), totalling **about 4–8 ms of CPU task time per run,
0.005–0.05% of makespan** (per-configuration medians; at most 0.11% in a single run). Measured on their own, these tasks show large,
significant differences between configurations.

**Clock resolution:** on this Windows host the per-task clock steps by about 0.5 ms, so
individual task timings are coarse. The metrics below are sums, unions, or offsets
over 50 or more tasks per run. They show 2,000+ distinct values across 2,940 runs, and
the effects reported are 1.2× to more than 1,000× one clock step. Per-task comparisons
below about 1 ms are not meaningful on this host.

### Workers: more parallel CPU work, each task slower

At c = 4, going from p = 4 to p = 16, with executor, policy, and topology held fixed
(6 comparisons per topology):

| Metric | Change | Significant (T1 / T2) |
| --- | --- | --- |
| Peak concurrent CPU tasks | rises 1.4–6× (about 3 → 5) | 5 / 6, 6 / 6 |
| CPU active wall time (time with any CPU task running) | **1.2–2.8× shorter** | 5 / 6, 5 / 6 |
| Summed CPU task time | **1.3–1.6× longer** | 4 / 6, 5 / 6 |

This is classic parallel scaling. More workers overlap more CPU tasks, so the CPU phase
is shorter. But each task runs slower, because 16 workers share 8 Go threads
(`GOMAXPROCS=8`) and there is more coordination.

### Executor: whether CPU work overlaps inference

When the initial-graph CPU analysis has completed (`source_lexical_ready`, offset from
workflow start), at c = 4:

| Executor | Policy | T1, p = 4 | T1, p ≥ 7 | T2, p = 4 | T2, p ≥ 7 |
| --- | --- | --- | --- | --- | --- |
| masterWorker | FIFO | 13.4 s | **2.1 ms** | 33.4 s | **5.0 ms** |
| masterWorker | criticalPath | 11.1 s | **7.3 ms** | 41.9 s | **19.4 ms** |
| forkJoin | either | 13.2–13.4 s | 12.8–13.6 s | 37.5–37.6 s | 36.8–37.1 s |
| mapReducer | either | 10.7–13.5 s | 12.9–13.0 s | 38.1–38.4 s | 38.2–38.3 s |
| sequential | – | 22.8 s | | 76.3 s | |

Paired comparisons between forkJoin and masterWorker with p ≥ 7 are all significant:
masterWorker finishes the CPU analysis **1,300–7,800× earlier**.

- **masterWorker with p > c** runs CPU tasks on the workers inference doesn't occupy,
  so CPU analysis finishes in milliseconds, overlapping the first model requests.
- **forkJoin** assigns tasks to fixed regions and lanes, so a CPU task waits for its
  lane's inference work. Its CPU tasks wait about 2.2 s (T1) and 2.7–5.1 s (T2) at the
  95th percentile between becoming ready and being dispatched.
- **mapReducer** dispatches CPU tasks promptly once they are ready (wait p95
  0.5–6.3 ms). But its keyed stages make them *become* ready only when their stage is
  reached, which is behind inference stages.
- **masterWorker with p = c = 4** lets inference requests occupy every worker. Under
  FIFO, CPU tasks then wait **7.0 s (T1) and 15.5 s (T2)** at the 95th percentile.

This confirms the design point in [strategy.md](strategy.md#worker-and-inference-configuration):
overlapping CPU with inference needs workers beyond the inference limit.

### Policy: critical path deprioritizes CPU tasks, except when workers are scarce

The 95th percentile of CPU ready-to-dispatch time at c = 4:

| Executor | Workers | FIFO (T1 / T2) | criticalPath (T1 / T2) |
| --- | --- | --- | --- |
| masterWorker | p ≥ 7 | 0.5 / 1.0 ms | 2.1 / 6.1 ms |
| masterWorker | p = 4 | **7.0 / 15.5 s** | **3.1 / 7.4 ms** |
| mapReducer | p ≥ 7 | 0.5 / 1.6 ms | 2.1 / 4.7 ms |
| forkJoin | any | 2.2 / 2.7–2.9 s | 2.2 / 2.7–5.1 s |

Paired comparisons with p ≥ 7 in masterWorker and mapReducer are significant: critical
path makes CPU tasks wait **2.4–6× longer**. CPU tasks cost microseconds in the
profile against 0.2–1.2 s for inference, so they rank low and dispatch after ready
inference tasks. Source CPU analysis consequently finishes 3.7–4.9× later on
masterWorker (7.3 ms against 2.1 ms on T1, and 19.4 ms against 5.0 ms on T2).

The exception is **p = c = 4 on masterWorker**. There, critical path cuts the CPU wait
by about 2,000×, from seconds to milliseconds. FIFO lets inference take every worker
and starve the CPU tasks. Critical path ranks the CPU preparation tasks that gate
classification ahead of the waiting inference tasks. forkJoin is unaffected: its fixed
partitions decide placement, whatever the policy.

### Topology

CPU work is the same graph in both topologies: 50 tasks and about 4–7 ms summed. T2
adds chunk planning inside preparation, about 0.5 ms (one clock step). Where CPU work
waits on inference, T2's CPU milestones are later in proportion to its about 3× longer
inference phase.

### Why none of this reaches makespan

CPU work is about 5 ms against 13–45 s of inference-bound makespan. So the scheduling
choices that reshape CPU execution change *when* CPU work happens and how parallel it
is, not when the workflow finishes:

- worker count (CPU parallelism)
- executor (overlap or serialization)
- policy (CPU priority)

With a CPU-heavy workload, these internal differences would become makespan
differences. That is the purpose of the strategy's synthetic CPU track, and it is the
natural follow-up question.

## 5. Capacity experiment: 8 server slots at c = 8

Phase 7 of the runbook asks whether more inference concurrency helps beyond the
campaign's 4 server slots at c = 4. It compares two **matched setups**, each running
as many client requests as the server has slots, on the same configuration:

| | Campaign setup | Capacity setup |
| --- | --- | --- |
| Server | `OLLAMA_NUM_PARALLEL=4`, 16-bit KV cache | `OLLAMA_NUM_PARALLEL=8`, 8-bit KV cache (`q8_0`, flash attention on) |
| Client limit | c = 4 | c = 8 |
| Data | `campaign-large-q4` | `capacity-t1-q8`, `capacity-t2-q8` (27 Nov 2026), 30 rounds each, 90 / 90 runs usable |

The configurations are each topology's campaign leader, with p = 16 where the leader
had fewer than 8 workers: T1 masterWorker·FIFO·p16 and T2 masterWorker·criticalPath·p16.
Neither leader is a clear winner in the campaign (section 1, Ranking). They are fast,
representative configurations, not proven best ones. On the 8-slot server the model
stayed fully on the GPU (37 / 37 layers, 8 sequences, 4.9 GB KV cache, 8.4 GB VRAM
peak, max 67 °C).

### Result: c = 8 helps T2 and hurts T1

| | 4 slots, c = 4 | 8 slots, c = 8 | Ratio, 95% CI | Effect |
| --- | --- | --- | --- | --- |
| T1 median makespan | 12.36 s (cache-hit runs) | 16.96 s | 0.73 [0.70, 0.77] | **c = 8 is 1.37× slower** |
| T2 median makespan | 43.72 s | 36.26 s | 1.21 [1.16, 1.22] | **c = 8 is 1.21× faster** |
| T1 output tokens / workflow s | 294 | 222 | | |
| T2 output tokens / workflow s | 310 | 376 | | |
| T1 HTTP p50 / p95 per request | 1.3 s / 2.2 s | 2.2 s / 6.5 s | | |
| T2 HTTP p50 / p95 per request | 1.3 s / 1.9 s | 2.1 s / 3.5 s | | |
| T1 / T2 GPU utilization | 76% / 82% | 64% / 72% | | |
| Speedup vs that setup's sequential baseline, T1 / T2 | 2.04× / 2.05× | 1.53× / 2.45× | | |

Ratios are median(4 slots, c = 4) / median(8 slots, c = 8); above 1 means c = 8 is
faster. The two setups come from different campaigns, so runs are not paired: the CI
resamples runs inside each setup. The T1 campaign side uses only its 17 cache-hit
runs, because every capacity T1 run was a cache hit (see below); against all 30 runs
the ratio is 0.75 [0.72, 1.01], with the CI widened by the cache coin flip.

**T2 gains** because its 135 model requests keep 8 streams busy for most of the run,
so total generation rises by about a fifth, at the cost of slower individual requests.
**T1 loses**: with only 45 requests, much of a run has fewer than 8 in flight. Each
request is slower than at 4 slots, and the GPU is less busy, so total output drops by
a quarter. More slots only pay off when the workload can fill them.

### What else differs between the setups

This is not a single controlled change. Besides the slot count and the limit:

- **KV cache precision:** 8 slots only fit in 10 GB with the 8-bit cache, which needs
  flash attention. It costs about 4% per stream: a single sequential stream runs at
  164–166 tok/s against 170–172 tok/s.
- **Prompt-cache reuse rises sharply with 8 slots.** T1's cached share of prompt tokens
  is about 0.96 in every run (no misses, against about 50% misses with 4 slots), and
  T2's rises from about 0.22 to about 0.82. Part of T2's gain may come from this.
- **Different day.** Drift is small: T2's sequential baseline is 88.8 s against
  89.8 s in the campaign. T1's sequential baseline differs more, 25.9 s against 28.9 s,
  but that is the cache effect, because the campaign's baseline missed the cache in 16 of its 30 runs.

### Why c = 4 on the 8-slot server is not used

The capacity campaigns also ran c = 4 on the 8-slot server, planned as a same-server
control. It fell into the same slow mode as c = 2 on 4 slots in the pilot
([pilot-findings.md](pilot-findings.md), finding 1). It was slower than sequential
(T1 35.4 s, T2 91.1 s) with a very wide spread (T1 19–44 s, T2 47–134 s). Each stream
generated at only 28–39 tok/s, and GPU utilization and power dropped while clocks
rose, so the GPU was idle, not throttled. On this backend, **filling only part of
the server's slots with more than one request is slower than either filling them all
or using one stream**. Comparing c = 8 with that degraded c = 4 (a paired 2.1× on T1
and 2.5× on T2) would measure the backend fault, not the limit.

## 6. Model comparison: does the c = 4 speedup depend on model size?

Phase 8 of the runbook asks whether concurrency pays off differently for a larger model.
The literature predicts that it does
([references.md](references.md#llm-inference-why-concurrency-helps-and-when-it-stops-helping)).
Decoding one stream is limited by memory bandwidth, because every token re-reads all the
weights. Concurrent streams share those reads, so a model with more weights should gain
more from c = 4.

### Design

| Item | Value |
| --- | --- |
| Models | `qwen3:4b-instruct` (the campaign's model, 2.5 GB) and `qwen3:8b` (5.2 GB), both Q4_K_M, same Qwen3 architecture and tokenizer |
| Configurations | T1 sequential baseline and the campaign's T1 leader, masterWorker·FIFO·p16·c4 (lowest observed median, not a proven winner) |
| Repetitions | 30 seeded, randomized rounds per model: 60 / 60 runs usable per model, one session each (2 Dec 2026) |
| Server | Ollama 0.40.16, 4 slots, context 8192, **8-bit KV cache** (`q8_0`, flash attention), max 1024 output tokens, temperature 0 |
| Reasoning | Disabled for both models (`think: false`) |
| Data | `models-qwen3-4b-instruct`, `models-qwen3-8b`, GPU log `model-comparisons.csv` |

The 8-bit cache is needed because at context 8192 × 4 slots the 8B needs about 10.3 GB
with the 16-bit cache, more than the card's 10 GB. With the 8-bit cache the model occupied 7.6 GB, and the card peaked at 8,075 MiB in use.
The context cannot be reduced: the engine budgets prompts conservatively in bytes, and
T1's longest prompt needs a context of about 7,700. Both models use the same server setup.

### The 1.7B model was dropped: it changes the task graph

The design originally included `qwen3:1.7b` as a third, smaller model. It failed in its
first warm-up run. A diagnostic run with a larger context showed why: it classified
**only 11 of 20 documents correctly and put 13 of them into one topic**, renewable energy,
the first topic in the list. T1's final step for each topic merges all of that topic's
summaries, so that one prompt grew to 12.3 KB, against the 6.7 KB the engine allows at
context 8192. The engine refused it rather than silently cutting the input. Reasoning was
not the cause: its answers were as short as the 4B's (about 17 tokens per
classification, 133 per summary).

A larger context would not give a fair comparison either. With 13 summaries in one topic
and almost none in others, the task graph has a different shape, so its speedup would
measure a different workload. **In an LLM workflow, the model's accuracy can change the
task graph itself, not just how fast each task runs.** A model must be accurate enough
before its speedup means anything. The 8B was checked the same way before its campaign:
20 / 20 correct, 4 documents per topic.

### Result: the 8B gains more from concurrency, but the 4B stays faster

| T1 | qwen3:4b-instruct | qwen3:8b |
| --- | --- | --- |
| Sequential makespan (median) | 25.54 s | 39.89 s |
| masterWorker·FIFO·p16·c4 (median) | 13.08 s | 18.83 s |
| **Speedup at c = 4** [95% CI, paired rounds] | **1.95×** [1.90, 1.98] | **2.12×** [2.05, 2.15] |
| Generation per stream, sequential → c = 4 | 164 → 86 tok/s | 109 → 64 tok/s |
| Combined generation of 4 streams vs one | 2.09× | 2.34× |
| Output tokens per workflow second, sequential → c = 4 | 148 → 288 | 102 → 223 |
| GPU utilization, sequential / c = 4 | 86% / 77% | 91% / 86% |
| HTTP p50 / p95 per request at c = 4 | 1.3 s / 2.3 s | 1.7 s / 3.5 s |
| Output tokens per run (median), sequential / c = 4 | 3,772 / 3,759 | 4,060 / 4,189 |
| Classification accuracy | 100% | 100% |

**The 8B's speedup is 1.08× the 4B's [1.04, 1.12].** Under concurrency each 4B stream
keeps 52% of its solo speed, and each 8B stream keeps 59%. Four 8B streams together
generate 2.34× as much as one, against 2.09× for the 4B. A larger model spends a larger
share of each token reading weights, and that is the part the four streams share.

The 8B is not purely bandwidth-bound either. Its weights are 2.1× larger, but its single
stream is only 1.5× slower, so fixed per-token costs also matter.

The absolute comparison runs the other way. The two models ran in separate campaigns, so
these ratios resample runs within each one:

| T1 makespan | 8B / 4B [95% CI] |
| --- | --- |
| Sequential | **1.56× slower** [1.56, 1.57] |
| c = 4 | **1.44× slower** [1.40, 1.50] |
| 8B at c = 4 against 4B sequential | **0.74** [0.73, 0.76], 26% faster |

Concurrency narrows the gap from 1.56× to 1.44× but does not close it. It does make the
8B at c = 4 faster than the 4B run sequentially: concurrency is what makes the larger
model affordable on a time budget.

**Quality.** The 8B is not shown to give better results here. Both models classified
every document correctly. The 8B writes about 8–11% more output tokens, but summary
quality is not evaluated, and longer is not evidence of better. The experiment
quantifies the time cost of the larger model, not a quality gain. Its slightly larger
output also means slightly more work per run, which each model's own sequential baseline
accounts for.

### Checks

- **Disabling reasoning changed nothing for the base model.** Its output tokens per run
  (3,772 sequential, 3,759 at c = 4) match the campaign's cache-hit runs (3,754 and
  3,772). Any reasoning would have added tokens.
- **Makespan matches the campaign up to the 8-bit cache's cost.** Against the
  campaign's cache-hit runs (25.18 s sequential, 12.36 s at c = 4), the base model is
  1.4% and 5.8% slower. Phase 7 measured about 4% per stream for the 8-bit cache.
- **Reproducible.** An earlier base-model attempt the same morning measured 25.53 s
  sequential and 12.71 s at c = 4.
- **No prompt-cache misses.** Every run of both models was a cache hit, against about
  50% misses in the campaign's 16-bit setup. That is why the spread is narrow here
  (IQR 0.2–1.3 s). With this server setup, T1's cache coin flip did not occur.
- **Fit and health.** Both models were fully on the GPU (8,075 MiB peak on the card), with a
  maximum of 64 °C, and no failures.

### Limits

Two model sizes show a direction, not a trend: the smaller model that would have made a
third point was too inaccurate to use. Only T1 and one configuration were measured. A
size ladder with more points would need models that pass the accuracy check, which may
mean a different architecture.

### Wording for the report

> All generation settings were held fixed across the campaign: context, maximum
> output tokens, temperature, the JSON schema and the system prompt. The model used
> (`qwen3:4b-instruct`, the instruct-only Qwen3 release) has no reasoning mode, so
> reasoning did not need to be controlled. The model comparison introduces models that
> reason by default. To keep the task identical (read the prompt, write the JSON
> answer), reasoning was explicitly disabled for every model in that experiment,
> including the base model.

> The model comparison runs both models on the same server setup: 4 slots, context
> 8192, and an 8-bit KV cache. The cache setting is needed for the 8B model to fit in
> 10 GB of VRAM. The base model is re-measured under this setup. Its output token
> counts match the campaign's, so disabling reasoning had no measurable effect, and the
> campaign results stand unchanged next to the model comparison.

> The larger model benefits more from inference concurrency (speedup 2.12× against
> 1.95×, a ratio of 1.08 [1.04, 1.12]), as expected when decoding is
> memory-bandwidth-bound and concurrent streams share each weight read. This narrows
> but does not close the absolute gap: the 8B model is 1.56× slower than the 4B model
> sequentially and 1.44× slower at c = 4. Concurrency does, however, make the 8B model
> at c = 4 about 26% faster than the 4B model run sequentially. Both models classified
> every document correctly; summary quality was not evaluated, so the experiment
> quantifies the time cost of the larger model, not a quality benefit.

## Summary for the report

1. On this backend (one RTX 3080, Ollama 0.40.16, 4 server slots), **client inference
   concurrency is what makes the workflow faster**: about 1.8× (T1) and 2.0× (T2) at
   c = 4, against no gain at c = 1.
2. **masterWorker is the best executor at c = 4**: 3.6–5.4% faster than forkJoin and
   mapReducer on T2 (significant), and 2.4–2.9% faster on T1 once runs are compared
   within the same prompt-cache stratum. No single exact configuration wins. At c = 1
   the concurrent executors are about 1% slower than sequential.
3. **Policy and worker count do not change makespan.** They do significantly change
   CPU-side behaviour:
   - more workers mean more parallel but slower CPU tasks
   - critical path delays CPU tasks, except that it rescues them when p = c
   - only masterWorker with spare workers overlaps CPU work with inference
4. **Backend effects need to be reported alongside the timings:**
   - T1 prompt-cache misses (about 50%, +35% makespan)
   - c = 2 bimodality (pilot)
   - the 0.40.18 instability
5. **More slots help only when the workload fills them.** Moving from 4 slots at
   c = 4 to 8 slots at c = 8 makes T2 1.21× faster and T1 1.37× slower. A server with
   more slots than requests in flight (c = 2 on 4 slots, c = 4 on 8 slots) falls into a
   slow mode, so the server's slot count should match the client limit.
6. **A larger model gains more from concurrency but stays slower.** At c = 4,
   `qwen3:8b` speeds up 2.12× against 1.95× for `qwen3:4b-instruct`, yet it is still
   1.44× slower in absolute terms. A smaller model, `qwen3:1.7b`, was too inaccurate
   to compare: its misclassifications changed the task graph itself.

## Reproducing

The campaign artifacts are local, because `output/` is not versioned. Archive them with
the report:

- `output/benchmarks/campaign-large-q4/`: `campaign.json`, `schedule.json`,
  `sessions.jsonl`, `runs.csv`, per-run `run.json` / `results.json`, and `analysis/`
  (`report.md`, `summary.csv`, `comparisons.csv`, `figures/`)
- `output/benchmarks/campaign-large-q4-gpu.csv`: GPU telemetry every 5 s

```powershell
.venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\campaign-large-q4\runs.csv
```

The makespan, executor, policy, worker, and limit comparisons are in
`analysis/comparisons.csv`. The CPU-view numbers come from these `runs.csv` columns,
compared with the same paired, round-resampling bootstrap
(`paired_ratio` in `scripts/analyze-benchmarks.py`):

- `cpu_peak_concurrent_tasks`
- `cpu_task_run_active_wall_ns`
- `cpu_task_run_wall_sum_ns`
- `cpu_source_lexical_ready_ns`
- `cpu_ready_to_dispatch_p95_ns`

The T1 cache-stratified comparisons (section 3.1) come from:

```powershell
.venv\Scripts\python scripts\analyze-t1-cache.py --csv output\benchmarks\campaign-large-q4\runs.csv
```

It writes `analysis/t1-cache-comparisons.csv` (per-stratum ratios, combined ratio, and
CI for every comparison) and `analysis/t1-cache-summary.csv` (run counts and medians per
configuration and stratum).

The capacity experiment (section 5) uses `output/benchmarks/capacity-t1-q8/` and
`capacity-t2-q8/` with their `-gpu.csv` logs. Their `analysis/` folders come from the
same two commands with those `runs.csv` paths. The cross-setup ratios compare the
campaign's `T1-masterWorker-fifo-p16-c4` (cache-hit runs) and
`T2-masterWorker-criticalPath-p16-c4` with the capacity `-c8` configurations, by
resampling runs inside each setup.

The model comparison (section 6) uses `output/benchmarks/models-qwen3-4b-instruct/` and
`models-qwen3-8b/`, with GPU log `model-comparisons.csv`. Their `analysis/` folders come
from the same commands. The 1.7B evidence is in `models-qwen3-1.7b/` (the failed
warm-up) and `models-qwen3-1.7b/diagnostic-context16384/` (the diagnostic run with its
classifications). The 8B's pre-check is in `models-qwen3-8b-diagnostic/`. The earlier
base-model attempt is kept as `models-qwen3-4b-instruct-first-attempt/`.

GPU figures join `campaign-large-q4-gpu.csv` to each run's `started_at`/`finished_at`
interval.
