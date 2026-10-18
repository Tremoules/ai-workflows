# Workflow scope and concurrency model

Status: initial sequential engine implemented, 2026-10-18. This document records
the design direction. Parallel schedulers and experiments remain future work.

## Initial workload

Start with six text documents covering three predefined topics, with two documents
per topic in the example dataset:

1. Classify the documents into topics using Ollama.
2. Validate that every document is assigned exactly once to a valid topic.
3. Summarize each document independently using Ollama.
4. Combine the document summaries for each topic using Ollama.
5. Assemble the three topic summaries into a Markdown report in Go.

Keep expected topic assignments separately to check classification correctness.
Represent topic membership as slices of document IDs, without hard-coding two
documents per topic. Empty topic groups produce an explicit no-documents report
entry without a model call.

Classification determines the inputs and dependencies of the topic combination
tasks. After classification, construct and validate the remaining task dependency
graph before executing it. Once grouping completes, all document summaries are
independent; each topic combination depends only on its own document summaries.
Final report assembly depends on all topic summaries.

## Meaning of a worker

A workflow worker executes one task at a time. The worker count `p` limits how many
workflow tasks the Go engine can have in progress concurrently. A worker is not a
separate model instance, CPU core, or GPU core. For an inference task, it submits
an HTTP request to Ollama and waits for the result.

Keep these controls distinct:

| Control | Responsibility |
| --- | --- |
| Go workflow workers (`p`) | Number of workflow tasks allowed in progress |
| `GOMAXPROCS` | Limit on simultaneous execution of Go code on CPU threads |
| Ollama `OLLAMA_NUM_PARALLEL` (`q`) | Maximum concurrent requests processed per model |
| Ollama inference CPU threads | Backend CPU execution setting, separate from Go workers |

The Go scheduler decides which ready tasks to submit. Ollama manages inference on
the shared GPU. GPU core count is not a basis for choosing workflow worker count:
an individual inference already uses GPU resources internally, and concurrent
requests share GPU compute capacity and VRAM.

With `p = 4` and `q = 1`, up to four inference requests may be outstanding, while
only one is processed at a time by the model and the others wait. Raising `q`
also increases memory requirements. More Go workers do not guarantee faster
completion when the inference backend is the bottleneck.

## Sequential baseline

Implement one task in progress at a time, respecting explicit dependencies.
The current focus is functionality, comments, organization, and documentation.
No warm-up routine, timing instrumentation, or benchmark runner is required yet.

Keep the model client separate from dependency management and scheduling so that
future schedulers can reuse the same task definitions and inference client.

## Later experiments

- CPU-bound synthetic tasks: vary Go workers relative to CPU capacity to study
  scheduling under a controlled workload.
- GPU AI tasks: vary Go workers while fixing a tested Ollama parallelism setting,
  model, context limits, generation settings, and other backend controls.
- If Ollama parallelism is varied, treat it as a separate experimental factor and
  record both `p` and `q` for every run.
- Interpret speedup divided by `p` as application worker efficiency, not GPU
  hardware utilization. Waiting for Ollama is not evidence of GPU compute usage
  by a Go worker.
- Scale document count and task duration variation before drawing conclusions
  about master-worker, fork-join, MapReduce, FIFO, or critical-path scheduling.
- Before benchmarking, define model warm-up, model loading exclusion, and cache
  handling consistently across runs, as required by the project methodology.

## Verified initial inference setup

User-provided output confirmed Ollama 0.40.6, model `qwen3:4b-instruct` with ID
`0edcdef34593`, 100% GPU placement on an RTX 3080 with 10 GiB VRAM, a 4096-token
context, a 3.2 GB reported loaded size, and the `llamacpp` backend. These describe
the initial smoke test, not a frozen benchmark configuration.

## Reference

[Ollama concurrency documentation](https://docs.ollama.com/faq#how-does-ollama-handle-concurrent-requests)
describes per-model parallelism, request queueing, and memory implications.
Defaults can change; explicitly record the settings used for future experiments.
