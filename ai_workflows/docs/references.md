# References

Papers and sources relevant to this project: scheduling task graphs whose tasks call a
local LLM, on one GPU, with limited inference concurrency. Each entry says why it
matters here.

**Verification status.** Entries marked ✓ were found or confirmed in a web search on
27 Nov 2026. The others are well-known works cited from memory, so check the venue,
year, and identifier against the publisher before quoting them in the report.

## LLM inference: why concurrency helps, and when it stops helping

| Reference | Why it matters here |
| --- | --- |
| Williams, Waterman, Patterson. "Roofline: An Insightful Visual Performance Model for Multicore Architectures." *Communications of the ACM* 52(4), 2009. | The roofline model: a kernel is limited either by memory bandwidth or by compute. It is the frame for why decoding one stream leaves the GPU underused. |
| Pope et al. "Efficiently Scaling Transformer Inference." *MLSys* 2023. arXiv:2211.05102. | Applies roofline reasoning to transformer inference. Decoding at small batch sizes is memory-bandwidth-bound, because every token re-reads all the weights. |
| Yuan et al. "LLM Inference Unveiled: Survey and Roofline Model Insights." arXiv:2402.16363, 2024. | A survey that uses the roofline model to explain where prefill and decode time goes, and why batching raises throughput. |
| ✓ Recasens et al. "Mind the Memory Gap: Unveiling GPU Bottlenecks in Large-Batch LLM Inference." arXiv:2503.08311, 2025. | Large-batch inference for *small* models stays memory-bound, because attention saturates DRAM bandwidth. Predicts that small models gain less from batching, which the planned model comparison tests. |
| ✓ "PAPI: Exploiting Dynamic Parallelism in Large Language Model Decoding with a Processing-In-Memory-Enabled Computing System." arXiv:2502.15470, 2025. | Roofline analysis: decode is memory-bound at batch 4–16. Fully connected layers become compute-bound above about batch 32, while attention stays memory-bound. Supports the 4-slot result. |
| ✓ Cai et al. "Medusa: Simple LLM Inference Acceleration Framework with Multiple Decoding Heads." arXiv:2401.10774, 2024. | Its appendix shows that decode linear layers are bandwidth-bound and that larger batches raise achieved FLOP/s. |
| Yu et al. "Orca: A Distributed Serving System for Transformer-Based Generative Models." *OSDI* 2022. | Introduces iteration-level ("continuous") batching, the mechanism behind Ollama/llama.cpp parallel slots serving several requests at once. |
| Kwon et al. "Efficient Memory Management for Large Language Model Serving with PagedAttention." *SOSP* 2023. arXiv:2309.06180. | vLLM. KV-cache memory is what limits the number of concurrent sequences. Here it is why 8 slots needed the 8-bit KV cache. |
| Agrawal et al. "Taming Throughput-Latency Tradeoff in LLM Inference with Sarathi-Serve." *OSDI* 2024. arXiv:2403.02310. | The throughput/latency trade-off of batching, seen here as c = 8 raising T2 throughput while each request gets slower. |
| Liu et al. "KIVI: A Tuning-Free Asymmetric 2bit Quantization for KV Cache." *ICML* 2024. arXiv:2402.02750. | KV-cache quantization as a way to fit more concurrent sequences, the idea behind phase 7's `q8_0` cache. |

## Prefix (prompt) caching

| Reference | Why it matters here |
| --- | --- |
| Zheng et al. "SGLang: Efficient Execution of Structured Language Model Programs." *NeurIPS* 2024. arXiv:2312.07104. | RadixAttention reuses KV cache across requests that share a prefix, and the paper co-designs it with constrained (JSON) decoding. It explains the T1 cache coin flip: reuse depends on which slot holds the prefix. |
| Gim et al. "Prompt Cache: Modular Attention Reuse for Low-Latency Inference." *MLSys* 2024. arXiv:2311.04934. | Reusing attention states for shared prompt segments. Background for why T1 runs with cache hits are about 35% faster. |

## LLM applications as task graphs

| Reference | Why it matters here |
| --- | --- |
| ✓ Lin et al. "Parrot: Efficient Serving of LLM-based Applications with Semantic Variable." *OSDI* 2024. arXiv:2405.19888. | Exposes the dependencies between an application's LLM requests to the serving system, so it can schedule the whole graph. Reports up to 11.7× speedup. Closest in spirit to this project's DAG executors. |
| ✓ Luo et al. "Autellix: An Efficient Serving Engine for LLM Agents as General Programs." arXiv:2502.13965, 2025. | Models agent programs as DAGs of LLM calls and prioritizes calls by how much of their program has run. A program-level policy comparable to `criticalPath`. |
| ✓ Tan et al. "Teola: Towards End-to-End Optimization of LLM-based Applications" (also published as Ayo). arXiv:2407.00326. | Represents a query's workflow as a fine-grained dataflow graph to parallelize and pipeline it. Needs a static graph, like T1/T2. |
| Kim et al. "An LLM Compiler for Parallel Function Calling." *ICML* 2024. arXiv:2312.04511. | Plans a DAG of function calls and runs independent ones in parallel. The same fork-join idea at the application level. |
| Ning et al. "Skeleton-of-Thought: Large Language Models Can Do Parallel Decoding." *ICLR* 2024. arXiv:2307.15337. | Splits one answer into parallel requests to exploit batching. Another way to turn a sequential LLM task into concurrent work. |
| ✓ "Nalar: Workflow-Aware Management of Agentic Applications." arXiv:2601.05109, 2026. | Recent work on workflow-aware scheduling for applications whose graph emerges at runtime, unlike the static graphs here. Preprint. |

## Structured (JSON) output

| Reference | Why it matters here |
| --- | --- |
| Willard, Louf. "Efficient Guided Generation for Large Language Models." arXiv:2307.09702, 2023. | Grammar-constrained decoding, the technique behind Ollama's `format` JSON schema used by every model request in the engine. |
| ✓ "When Correct Isn't Usable: Improving Structured Output Reliability in Small Language Models." arXiv:2605.02363, 2026. | Small models often fail the output *format* even when the answer is right. Relevant to choosing models for the model comparison. Preprint. |

## Task-graph scheduling and parallel patterns

| Reference | Why it matters here |
| --- | --- |
| Graham. "Bounds on Multiprocessing Timing Anomalies." *SIAM Journal on Applied Mathematics* 17(2), 1969. | List scheduling and its bound, the basis of the FIFO executors. Also its anomalies: more workers can make a schedule slower. |
| Kwok, Ahmad. "Static Scheduling Algorithms for Allocating Directed Task Graphs to Multiprocessors." *ACM Computing Surveys* 31(4), 1999. | A survey of DAG list scheduling, including critical-path priorities like the `criticalPath` policy. |
| Topcuoglu, Hariri, Wu. "Performance-Effective and Low-Complexity Task Scheduling for Heterogeneous Computing." *IEEE TPDS* 13(3), 2002. | HEFT: upward-rank (critical-path) priorities with measured task costs, the same idea as the frozen cost profile. |
| Blumofe, Leiserson. "Scheduling Multithreaded Computations by Work Stealing." *Journal of the ACM* 46(5), 1999. | The theory behind fork-join runtimes and Go's scheduler, for the forkJoin executor and the `GOMAXPROCS` setting. |
| Lea. "A Java Fork/Join Framework." *ACM Java Grande* 2000. | The fork-join pattern as implemented in practice. |
| Dean, Ghemawat. "MapReduce: Simplified Data Processing on Large Clusters." *OSDI* 2004. | The map-reduce pattern behind the mapReducer executor. |
| McCool, Robison, Reinders. *Structured Parallel Programming: Patterns for Efficient Computation.* Morgan Kaufmann, 2012. | Textbook treatment of the farm (master-worker), map, reduce, and fork-join patterns compared here. |
| Amdahl. "Validity of the Single Processor Approach to Achieving Large Scale Computing Capabilities." *AFIPS* 1967. | The serial fraction limits speedup. Here the backend's single-stream rate plays that role at c = 1. |

## Benchmarking methodology

| Reference | Why it matters here |
| --- | --- |
| Hoefler, Belli. "Scientific Benchmarking of Parallel Computing Systems: Twelve Ways to Tell the Masses When Reporting Performance Results." *SC* 2015. | Rules for reporting parallel performance: medians and CIs, documenting the setup, and not hiding variability. The campaign protocol follows them. |
| Georges, Buytaert, Eeckhout. "Statistically Rigorous Java Performance Evaluation." *OOPSLA* 2007. | Repetitions, warm-up, and confidence intervals for runtime measurements. |
| Kalibera, Jones. "Rigorous Benchmarking in Reasonable Time." *ISMM* 2013. | How many repetitions are needed, and how to account for variation across levels such as rounds and sessions. |
| Mytkowicz, Diwan, Hauswirth, Sweeney. "Producing Wrong Data Without Doing Anything Obviously Wrong!" *ASPLOS* 2009. | Hidden setup effects bias measurements. This motivates the randomized round order and the controlled host. |
| Efron, Tibshirani. *An Introduction to the Bootstrap.* Chapman & Hall, 1993. | The percentile bootstrap used for every CI in the analysis. |

## Models

| Reference | Why it matters here |
| --- | --- |
| Yang et al. (Qwen Team). "Qwen3 Technical Report." arXiv:2505.09388, 2025. | The model family used throughout (`qwen3:4b-instruct`) and the candidates for the model comparison. |
| Grattafiori et al. (Llama Team). "The Llama 3 Herd of Models." arXiv:2407.21783, 2024. | Background for `llama3.2`, an alternative non-thinking model family. |
| Gemma Team. "Gemma 3 Technical Report." arXiv:2503.19786, 2025. | Background for the Gemma architecture, with sliding-window attention and a small KV cache. `gemma4:e4b` is installed locally. |

## Model sources checked (27 Nov 2026)

Official Ollama library pages, read for tags, sizes, and capabilities:

- ✓ [qwen3 tags](https://ollama.com/library/qwen3/tags): Q4_K_M 1.7b 1.4 GB, 4b 2.6 GB, 8b 5.2 GB, 14b 9.3 GB. Thinking capability; text only.
- ✓ [qwen3.5](https://ollama.com/library/qwen3.5) and [tags](https://ollama.com/library/qwen3.5/tags): Q4_K_M 2b 1.9 GB, 4b 3.3 GB, 9b 6.6 GB. Vision and thinking; a different, hybrid-attention architecture.
- ✓ [gemma4 tags](https://ollama.com/library/gemma4/tags): Q4_K_M e2b 4.6 GB, e4b 6.6 GB, 12b 8.0 GB. Vision, audio, and thinking (default on, per `ollama show`).
- ✓ [llama3.2](https://ollama.com/library/llama3.2) and [tags](https://ollama.com/library/llama3.2/tags): Q4_K_M 1b 0.8 GB, 3b 2.0 GB. No thinking; text only.
- ✓ [granite4](https://ollama.com/library/granite4) and [tags](https://ollama.com/library/granite4/tags): 3b 2.1 GB, q8_0 and bf16 only (no Q4_K_M tag). No thinking.
- ✓ Community guides on small-model structured output ([insiderllm](https://insiderllm.com/guides/structured-output-local-llms/), [morphllm](https://www.morphllm.com/best-ollama-models)). Not authoritative; cited only as pointers.
