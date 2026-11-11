# Workflow performance review

This review covers the live Ollama pilots run on 11 November 2026 and the
separate Go recorder benchmark. The current Mac was used for development and
had other activity. These results inform the final experiment design.

- **The largest observed gain came from inference concurrency.** On the same
  four-slot Ollama server, increasing the client limit from 1 to 4 with 10
  master-worker workers reduced T2 makespan from **180.596 s to 105.718 s**.
  That is **1.708× speedup** and **41.5% less elapsed time** in one round.
- **One server slot limited the benefit of client concurrency.** On the
  six-document workload, client limits 1, 2, and 4 all finished in about
  29.8 seconds, even though the client reached each configured limit.
- **Cache reuse affected the executor comparisons.** The first short pilot
  overstated executor speedup because sequential reused fewer prompt tokens.
  In the 21-document pilot, MapReduce's 7.536 s lead over sequential tracked
  a 7.327 s reduction in Ollama prompt evaluation.
- **Master-worker had the lowest median in the four-slot executor pilot.**
  Master-worker and MapReduce each won one round. Fork-join was slower
  than both in both rounds and kept the long document on one lane.
  No matched worker-count sweep has been run.
- **On the 20-document fixture, master-worker also led both topologies.**
  With four workers and four inference slots, its median was 31.240 s
  in T1 and 59.008 s in T2. For every executor, T2 did more inference
  work and took about 1.85–2.10× as long as T1.

The [run evidence](runs.md) records all **74 measured live workflows** and
**56 recorder benchmark samples**. It links to individual manifests where
the raw files are available.

## What was held fixed

The client and Ollama ran on the same Mac. Ollama logged an Apple M6 Metal
backend. The measured manifests report Go 1.27.2, `GOMAXPROCS=12`, and
Ollama 0.40.15. All live comparisons used the same `qwen3:4b-instruct`
Q4_K_M model digest, FIFO scheduling, an 8,192-token context, a 1,024-token
output cap, and temperature zero. Each campaign ran one CLI process at a
time. Four slots were enabled for the multi-slot inference sweep and
the subsequent executor and topology comparisons. The T1 follow-up
used eight slots.

| Fixture | Topology in pilot | Documents / topics | Source bytes | Tasks | Pairs | Requests |
|---|---|---:|---:|---:|---:|---:|
| [Original example](../../data/examples/document-analysis/) | T1 | 6 / 3 | 19,437 | 36 | 15 | 15 |
| [Larger example](../../data/examples/document-analysis-large/) | T1 | 20 / 5 | 86,520 | 98 | 190 | 45 |
| [Larger example](../../data/examples/document-analysis-large/) | T2 | 20 / 5 | 86,520 | 138 | 190 | 85 |
| [Stress fixture](../../data/examples/document-analysis-stress/) | T2 | 21 / 5 | 187,224 | 150 | 210 | 72 |

The stress fixture retains the 20 larger-example documents and adds one
100,704-byte report. T2 covers that report with 18 chunks at a 5,800-byte
cap and uses head, middle, and tail excerpts for classification. The
reduction fan-in is four. The full source still feeds lexical analysis.

All 74 measured workflows succeeded, saved their artifacts, and matched
their fixture's classification answer key. That check verifies topic labels.
The campaigns did not evaluate the factual quality of generated summaries.

## What the measurements mean

**Workflow makespan** is the primary end-to-end measure. It includes
workflow validation, graph construction, scheduling, task execution,
inference waits, and report construction. Sequential timing ends at
publication of the final report task. Concurrent timing runs through worker
shutdown. CLI setup and artifact saving have separate timers.

**Summed task time** adds wall durations across tasks. Concurrent task
durations can overlap. The CPU-task sum describes elapsed time in tasks
classified as CPU work. It does not measure process CPU time, scheduler
overhead, GPU utilization, or the fraction of CPU cores occupied.

**Client HTTP overlap** counts simultaneous requests, including any server
queueing. **Server slots** describe backend capacity. The initial one-slot
sweep reached four overlapping HTTP requests without a material throughput
gain. In the four-slot sweep, Ollama's log also confirmed work on all four
slots.

**Backend counters** capture prompt and output tokens, prompt cache reuse,
and reported evaluation durations. Compare reporting coverage as well as
totals. Every run here reported cache usage for every request. Full
coverage says every request reported a value. A high reuse rate depends on
the actual cached token counts.

Measured CLI runs use `-metrics` and suppress per-task console output until
finalization. Setup includes metadata and the initial manifest write.
Artifact-save timing covers writing the domain artifacts. The recorder
itself runs inside the workflow interval. See the [run-record
specification](../run-records.md#measurement-boundaries-and-units) and
[measurement strategy](../measurement-strategy.md).

## Six-document T1 pilots

### Initial executor comparison

The first three mixed-order rounds used one client inference slot, one
Ollama slot, and four workers for concurrent executors. Sequential used
one worker. The first sequential run took **37.993 s** and reported **609
cached prompt tokens**. Later runs reported **9,881**. Ollama's reported
prompt evaluation dropped from **7.030 s** to around **0.32 s**. The
initial summary matched total input and output tokens, requests, and
labels, so it still included the prompt-cache imbalance.

IQR is the interquartile range in seconds. The cache-matched figures use
the last two original rounds plus one additional warm round.

| Executor | Initial median s | Cache-matched median s | Cache-matched IQR s | Matched speedup |
|---|---:|---:|---:|---:|
| Sequential | 32.129 | 30.081 | 1.058 | 1.000× |
| Master-worker | 30.879 | 30.085 | 0.442 | 1.000× |
| Fork-join | 30.043 | 30.026 | 0.217 | 1.002× |
| MapReduce | 30.050 | 29.715 | 0.207 | 1.012× |

The apparent lead fell from roughly **7%** to **1.2%** after matching cache
reuse. The selected rounds correct the known imbalance. Their small
sample and later execution order limit the strength of the ranking.

### One-slot inference sweep

This sweep held master-worker and four workers fixed. Each limit ran three
times with one Ollama slot. All runs had 15 requests, 9,881 cached prompt
tokens, and 1,475 output tokens.

| Client inference limit | Peak client HTTP calls | Median s | IQR s | Speedup |
|---|---:|---:|---:|---:|
| 1 | 1 | 29.795 | 0.441 | 1.000× |
| 2 | 2 | 29.741 | 0.672 | 1.002× |
| 4 | 4 | 29.866 | 0.208 | 0.998× |

The median differences were smaller than the observed spread. Extra
in-flight requests gave the backend more queued work with essentially the
same completion time at one server slot.

### Full-workload warm-up demo

A fresh Ollama session ran the complete fixture before one measured
four-executor round. All measured runs then matched on per-task prompt
hashes, prompt tokens, cached tokens, and output tokens. The first measured
run was sequential and already reused **9,881 of 9,896** prompt tokens.
The complete warm-up resolved the imbalance seen after the shorter initial
warm-up.

| Sequential | Master-worker | Fork-join | MapReduce |
|---:|---:|---:|---:|
| 30.768 s | 30.366 s | 29.527 s | 29.977 s |

Fork-join led this round by **1.241 s** over sequential. One round
demonstrates the warm-up procedure and gives no estimate of timing spread.

## 20-document T1 pilot

This demo retained four workers for concurrent executors and one client
and server inference slot. The first sequential run after full-workload
warm-up took **75.810 s**. It reused **40,234** prompt tokens and generated
**3,623** output tokens. A topic-summary request reused 296 fewer tokens
than in the other runs.

The later sequential recheck matched the three concurrent runs on all
per-task prompt hashes and token counts. Each reported **40,530 of
40,575** prompt tokens cached and **3,647** output tokens, with 45/45
request coverage. The original sequential record remains in the appendix.

| Executor | Makespan | Difference vs. sequential recheck |
|---|---:|---:|
| Sequential recheck | 76.513 s | Baseline |
| Master-worker | 75.744 s | 0.769 s faster |
| Fork-join | 76.756 s | 0.243 s slower |
| MapReduce | 75.623 s | 0.890 s faster |

The larger files raised makespan by roughly 2.5× relative to the small
warm demo. The fastest observed lead shrank from **1.241 s** to
**0.890 s**. Even with 190 lexical comparisons, summed CPU-task wall time
was about **3 ms** per run. The workload mostly added model requests and
model processing at one inference slot. The late baseline recheck also
changes run order, so the sub-second differences should be treated as
descriptive.

## 21-document T2 stress pilot

The 100 KB addition required switching to T2. Concurrent executors used
10 workers. The application and Ollama still used one inference slot.
After a complete warm-up, all runs matched on 72 inference tasks, per-task
prompt hashes, and per-task output token counts. Each processed **60,894
prompt tokens** and generated **6,053 output tokens**.

| Executor | Makespan | Cached prompt tokens | Ollama prompt evaluation | Summed CPU-task wall time |
|---|---:|---:|---:|---:|
| Sequential | 168.690 s | 4,081 | 42.836 s | 4.183 ms |
| Master-worker | 170.345 s | 5,861 | 42.331 s | 4.722 ms |
| Fork-join | 171.347 s | 5,905 | 42.879 s | 4.828 ms |
| MapReduce | 161.154 s | 14,359 | 35.509 s | 5.401 ms |

Ollama's log showed that the prompt cache reached its **8 GiB** capacity
during warm-up. The model remained resident, but cache reuse ranged from
about **7%** of prompt tokens in sequential to **24%** in MapReduce. The
scheduler can affect which requests arrive close together and therefore
which cached prefixes are available. MapReduce finished **7.536 s**
ahead of sequential, and reported prompt evaluation was **7.327 s**
lower. This is consistent with better cache reuse explaining most of
the observed gap. The measurements do not isolate CPU scheduling speed
or the effect of changing from four to ten workers.

## Four-slot Ollama sweep on the stress fixture

Ollama initialized four slots with context 8,192 per slot and logged
activity on all four. After a full warm-up, master-worker ran with 10
workers and client limits 4, 1, then 2 on that same server. The baseline
for this sweep is the **180.596 s** run at client limit 1 on the four-slot
server. The earlier one-slot server was a different configuration.

| Client limit | Peak HTTP calls | Makespan | Speedup | Cached prompt tokens | Output tokens | Workflow output tokens/s |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 180.596 s | 1.000× | 5,783 | 6,170 | 34.16 |
| 2 | 2 | 131.948 s | 1.369× | 5,615 | 6,054 | 45.88 |
| 4 | 4 | 105.718 s | 1.708× | 5,401 | 6,125 | 57.94 |

The worker count stayed fixed. Limit 4 saved **74.878 s** despite
reusing fewer cached tokens than limit 1. The number of requests and
correct labels matched. Generated work varied slightly, including eight
different prompt hashes and 45 fewer output tokens at limit 4 relative
to limit 1. That is a **0.73%** difference in output token count,
alongside a **41.5%** reduction in makespan. End-to-end output tokens per
second also rose from **34.16 to 57.94**.

This is the strongest evidence so far that increasing actual inference
concurrency improves this workload. It is one round on this host, with
slightly different generated work and cache reuse. The exact speedup and
whether higher settings are worthwhile remain open.

## Executor comparison with four Ollama slots

The 21-document T2 fixture ran on the same four-slot server for every
case. Sequential kept one worker and one client inference slot. Each
concurrent executor used 10 workers and four client inference slots.
One full untimed warm-up preceded the two measured rounds. Round two
reversed the first round's order. Each run completed 150 tasks and
72 requests and matched all 21 expected topic assignments.

| Executor | Workers | Client limit | Round 1 s | Round 2 s | Median s | Speedup vs. sequential median |
|---|---:|---:|---:|---:|---:|---:|
| Sequential | 1 | 1 | 180.906 | 170.077 | 175.491 | 1.000× |
| Master-worker | 10 | 4 | 92.393 | 102.398 | 97.395 | 1.802× |
| MapReduce | 10 | 4 | 113.786 | 93.129 | 103.458 | 1.696× |
| Fork-join | 10 | 4 | 131.410 | 122.856 | 127.133 | 1.380× |

The sequential ratios compare complete configurations with different
inference limits. Comparing the three concurrent executors holds worker
count and inference limit fixed.

**Master-worker is the leading candidate by median.** Its median was
6.063 seconds lower than MapReduce's, but the ranking flipped between
rounds. Master-worker reused 15,316 cached tokens in round one versus
MapReduce's 5,297. In round two, MapReduce reused 15,970 versus
master-worker's 6,925. The higher-reuse run led in each pair, and per-task
prompt hashes and output token counts also differed slightly. Two
rounds with unequal cache reuse leave the final ranking open.

**Fork-join's fixed lanes limited overlap on this skewed workload.**
All three concurrent executors peaked at four in-flight HTTP requests
overall. For the 100 KB document specifically, master-worker and
MapReduce reached four, while fork-join stayed at one because all of
its chunks and reductions belonged to the same lane. Mean client HTTP
occupancy was 2.19–2.24 for fork-join and 3.50–3.64 for the other two.
That pattern is consistent with fork-join trailing both in both rounds.
HTTP overlap includes time waiting at Ollama. [Fixed lane ownership](../engine/fixed-fork-join.md#frozen-ownership)

The [per-run appendix](runs.md#four-slot-t2-executor-comparison) links to the
full report and request-level audit.

## T1 and T2 on the same 20-document fixture

Each topology ran three mixed-order rounds after a separate full-workload
warm-up on the same four-slot Ollama server. Both warm-ups used master-worker
with four workers and client limit four. Sequential stayed at one worker and
client limit one for both topologies. Every concurrent executor used four
workers and client limit four. FIFO, source corpus, binary, model, context,
generation settings, and lexical settings matched. T2 used 3,000-byte chunks,
a 2,400-byte classification cap, and reduction fan-in four.

| Executor | T1 median | T1 IQR | T1 speedup | T2 median | T2 IQR | T2 speedup | T2 / T1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Sequential | 78.318 s | 1.659 s | 1.000× | 164.340 s | 3.632 s | 1.000× | 2.098× |
| Master-worker | 31.240 s | 1.208 s | 2.507× | 59.008 s | 0.665 s | 2.785× | 1.889× |
| Fork-join | 32.486 s | 0.401 s | 2.411× | 60.208 s | 1.261 s | 2.730× | 1.853× |
| MapReduce | 32.311 s | 1.440 s | 2.424× | 61.152 s | 2.029 s | 2.687× | 1.893× |

Each speedup uses that topology's sequential median. The ratios include
the extra inference admission available to the concurrent executors.
Comparisons among the three concurrent executors hold admission and workers
fixed. Master-worker won all three T1 rounds and two of three T2 rounds.
MapReduce won the remaining T2 round by 0.128 s over master-worker.
The difference between the fastest and slowest concurrent medians was
1.246 s in T1 and 2.144 s in T2.

T1 completed 98 tasks and 45 model requests per run. In T2, every source
split into two chunks. The 40 additional chunk requests increased the total
to 138 tasks and 85 model requests. Both topologies compared the same
190 document pairs. T2 produced 7,687–7,747 output tokens per run, versus
3,635–3,722 for T1. The longer T2 makespan therefore reflects a different
inference workload. All 24 runs got 20 of 20 topic labels correct. Summary
quality was outside the comparison.

The concurrent runs all reached four in-flight client requests. Cache
reuse varied from 95.5% to 99.9% of prompt tokens in T1 and from 91.0% to
99.8% in T2. Per-task prompt hashes and output lengths also differed
between some runs. T1 ran before T2 in separate blocks, so the
cross-topology ratios can include time and cache-state drift. The
[per-run evidence](runs.md#large-fixture-t1-and-t2-comparison) links
to all 24 manifests and the workload audit.

## Eight-slot T1 master-worker follow-up

One full warm-up preceded a single measured run on the same 20-document
T1 fixture. The binary, model, context, corpus, and FIFO settings matched
the previous comparison. The follow-up used a separate Ollama session
and raised workers, client admission, and server slots together from
four to eight. Ollama logged work on all eight slots and the client
reached eight simultaneous requests.

The eight-slot run took **37.905 s**, compared with the prior four-slot
master-worker median of **31.240 s** across three rounds. That is
**6.665 s (21.3%) more elapsed time**. It completed the same 45 requests,
got all 20 topic assignments correct, and reported comparable cached and
generated token counts. Median client HTTP latency was 4.601 s versus
3.209–3.368 s in the earlier runs. The observed configuration was slower
in this sample. One run in a separate session leaves repeatability and
the cause of the slowdown open. [Run evidence](runs.md#eight-slot-t1-master-worker-follow-up)

## Recorder overhead

The [Go benchmark](../../engine/tests/internal/analysis/recorder_bench_test.go)
uses a fixed generator and a small T1 fixture. It times the same
`RunConfigured` boundary with progress disabled, seven samples per mode
and executor. Its timer includes result collection and excludes HTTP,
prompt hashing in the Ollama client, snapshots, and file writes.

| Executor | Recorder off median µs | Recorder on median µs | Absolute increase µs | Relative increase |
|---|---:|---:|---:|---:|
| Sequential | 37.38 | 44.00 | 6.63 | 17.7% |
| Master-worker | 63.13 | 78.32 | 15.19 | 24.1% |
| Fork-join | 92.89 | 109.30 | 16.41 | 17.7% |
| MapReduce | 152.00 | 165.52 | 13.52 | 8.9% |

The absolute increases are small, but they matter when the underlying
work takes tens of microseconds. These results quantify workflow recorder
cost on the fixture. Live request instrumentation overhead remains
unmeasured. Keep instrumentation consistent across compared runs and
measure its effect separately when testing CPU-heavy workloads.

## Final campaign design

1. **Repeat the four-slot sweep on the target host.** Fix model digest,
   context, workload, worker count, server slots, and host load. Run
   limits 1, 2, and 4 in mixed order across multiple rounds. Report
   median, IQR, failures, and end-to-end throughput. Include output quality
   checks alongside the assignment answer key.
2. **Record the cache policy and audit every round.** Warm the full workload
   before collecting warm samples. Check residency and per-request cache
   counters. If the workload exceeds the cache, document that regime and
   report cache-sensitive end-to-end results. Use a controlled cache
   protocol or a deterministic backend when the question is scheduler
   overhead. Preserve mismatched samples and the reason for excluding them
   from any matched summary.
3. **Measure executor and worker-count scaling separately.** Use a
   deterministic generator and a CPU workload large enough to register
   meaningful CPU time. Compare 1, 4, and 10 workers within each concurrent
   executor, with sequential as the baseline. Keep input, topology,
   inference admission, and instrumentation fixed. This answers a different
   question from increasing client and server inference concurrency.
