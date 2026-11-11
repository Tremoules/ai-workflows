# Measuring workflow performance

Use workflow makespan to compare executors within the same topology. Run with
`-metrics` to collect it. This enables the in-memory recorder and suppresses
live task output. The configuration and timing summaries print after artifact
finalization. Without the flag, the CLI shows live task progress and leaves
elapsed-time fields null.

## Run a matched comparison

Build one binary from the engine directory and use it for every repetition.
For example, compare sequential and the worker pool on T1 with FIFO and one
inference slot.

```sh
go build -o /tmp/ai-workflows-bench ./cmd/ai-workflows
/tmp/ai-workflows-bench -metrics -topology T1 -policy fifo -executor sequential -workers 1 -inference-limit 1
/tmp/ai-workflows-bench -metrics -topology T1 -policy fifo -executor masterWorker -workers 4 -inference-limit 1
```

1. **Fix the workload.** Use the same corpus, topics, topology, lexical settings,
   chunk and grouping settings, prompt version, model digest, and generation
   settings. Test T1 and T2 separately. When comparing critical-path policies,
   keep the cost profile fixed and record it.
2. **Fix the environment.** Keep the client and backend hosts, `GOMAXPROCS`,
   Ollama version and server settings, and competing load comparable. Record
   backend parallelism separately if you configure it. The workflow's admission
   limit is distinct from the server's capacity.
3. **Control model residency.** Choose and document a warm or cold protocol.
   For warm runs, perform the same untimed warm-up before each measured run.
   For cold runs, verify the model is unloaded before each repetition. Keep
   warm and cold results separate and check the pre-workflow residency
   observation and reported model load time. The CLI itself does not warm up or
   unload the model.
4. **Repeat in mixed order.** Run each configuration once per round and vary the
   order between rounds so drift in load or temperature is less likely to favor
   one executor. Keep the manifests and results. Record failed or canceled
   attempts separately and apply the same output quality checks to each
   configuration.
5. **Check that the work matches.** Compare task counts by family, assignments,
   inference attempts, and reported prompt and output tokens. Generated outputs
   can differ even with the same inputs and settings. Report workload differences
   when interpreting speedup. Check usage coverage before treating token sums as
   totals.

After the fixed-admission comparison, run a separate sweep of inference limits
with enough workers to reach each limit. This tests whether increasing the
number of in-flight requests improves throughput on the chosen backend.

## Read the measurements

| Field | Use |
| --- | --- |
| `workflow_makespan_ns` | Primary comparison. Starts at workflow entry and includes validation, graph construction, scheduling, task work, inference waits, and report construction. Ends at final report publication for sequential execution and at worker join for concurrent execution. |
| `setup_ns`, `artifact_save_ns` | Diagnose input preparation and output persistence separately from the primary comparison. |
| `time_to_failure_ns` | Analyze failures and cancellations separately from successful makespan. |
| Task and request timings | Explain scheduling delays and expensive work. Concurrent durations overlap. Their sums are wall-time totals across observations, not CPU time, GPU time, or utilization. |
| Backend usage | Explain model load, prompt processing, and generation when Ollama reports those fields. Check how many requests reported each field. |

Report the number of successful repetitions, median makespan, and interquartile
range for each configuration. Define speedup as the sequential median makespan
divided by the concurrent median makespan on the matched workload. When reporting
speedup per configured worker, label it as such. Workers may be blocked on
inference, so that ratio does not measure CPU utilization.

## Check instrumentation overhead

Full metrics include clock reads, mutex acquisition, event recording, and
per-request prompt hashing. Those costs are inside the measured workflow and
can matter when tasks are short. Keep instrumentation identical across the
executor runs you compare. Ordinary runs also print per-task progress, so
comparing them to `-metrics` runs changes two things at once.

If recorder overhead could change the comparison, measure it separately with a
quiet harness. Time the same `RunConfigured` call boundary with progress disabled
in both cases, alternating between a context with a recorder and a context without
one. Use identical inputs and a controlled generator if you need repeatable
inference behavior. Compare the harness timings against each other. Its outer
timer includes result collection, which the manifest's success makespan excludes.
If the overhead is material, use a quiet makespan-only mode for headline results
and full traces for diagnosis. That mode is a follow-up to add if needed.

See the [run-record guide](run-records.md) for the persisted fields and the
[code walkthrough](engine/code-walkthrough.md#7-shared-metrics-events-clocks-ownership-and-aggregates)
for the timing hooks.
