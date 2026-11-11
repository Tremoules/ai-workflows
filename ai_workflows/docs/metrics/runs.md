# Pilot run evidence

This appendix records all 74 measured live workflows available on 11 November 2026,
including the original cache-imbalanced runs. Warm-ups are excluded. The tables
are ordered by execution within each campaign and use values from each manifest.
The raw links resolve in the workspace where the pilots ran. The repository ignores
`output/`, so a fresh checkout has the tables and review without the raw artifacts.

A cache cell shows cached prompt tokens and reporting coverage. CPU is summed CPU-task
wall time. Peak HTTP counts overlapping client requests and includes any wait at Ollama.
Classification checks use the fixture answer key. They do not assess summary quality.

## Initial six-document executor comparison

Ollama slots available: 1. [Campaign summary](../../output/pilots/local-Cny51sDu/t1-executors/pilot-summary.json) · [Original report](../../output/pilots/local-Cny51sDu/results.md)

| Round | Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | sequential | 1 | 1 | 37.993 | 0.748 | 36 | 15 / 1 | 9,896 | 609 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-001/sequential/run-462107363/run.json) |
| 1 | mapReducer | 4 | 1 | 30.854 | 0.802 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-001/mapReducer/run-2049955972/run.json) |
| 1 | masterWorker | 4 | 1 | 31.123 | 0.764 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-001/masterWorker/run-2128321846/run.json) |
| 1 | forkJoin | 4 | 1 | 31.194 | 0.898 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-001/forkJoin/run-872334687/run.json) |
| 2 | masterWorker | 4 | 1 | 30.879 | 0.788 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-002/masterWorker/run-2890900098/run.json) |
| 2 | sequential | 1 | 1 | 32.129 | 0.810 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-002/sequential/run-3553736059/run.json) |
| 2 | forkJoin | 4 | 1 | 30.043 | 0.812 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-002/forkJoin/run-2346251323/run.json) |
| 2 | mapReducer | 4 | 1 | 30.050 | 0.798 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-002/mapReducer/run-2986764172/run.json) |
| 3 | mapReducer | 4 | 1 | 29.636 | 0.807 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-003/mapReducer/run-2430726102/run.json) |
| 3 | sequential | 1 | 1 | 30.013 | 0.701 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-003/sequential/run-2626918048/run.json) |
| 3 | forkJoin | 4 | 1 | 29.608 | 0.815 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-003/forkJoin/run-2214844194/run.json) |
| 3 | masterWorker | 4 | 1 | 29.996 | 0.798 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors/round-003/masterWorker/run-2221006347/run.json) |

## Initial six-document inference sweep

Ollama slots available: 1. [Campaign summary](../../output/pilots/local-Cny51sDu/t1-pool-sweep/pilot-summary.json) · [Original report](../../output/pilots/local-Cny51sDu/results.md)

| Round | Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | masterWorker | 4 | 4 | 29.694 | 0.822 | 36 | 15 / 4 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-pool-sweep/round-001/masterWorker-limit-4/run-671189407/run.json) |
| 1 | masterWorker | 4 | 1 | 30.625 | 0.802 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-pool-sweep/round-001/masterWorker-limit-1/run-3503942485/run.json) |
| 1 | masterWorker | 4 | 2 | 31.004 | 0.716 | 36 | 15 / 2 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-pool-sweep/round-001/masterWorker-limit-2/run-1641923714/run.json) |
| 2 | masterWorker | 4 | 4 | 30.109 | 0.785 | 36 | 15 / 4 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-pool-sweep/round-002/masterWorker-limit-4/run-3154425895/run.json) |
| 2 | masterWorker | 4 | 2 | 29.660 | 0.700 | 36 | 15 / 2 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-pool-sweep/round-002/masterWorker-limit-2/run-3372642189/run.json) |
| 2 | masterWorker | 4 | 1 | 29.795 | 0.798 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-pool-sweep/round-002/masterWorker-limit-1/run-2249547489/run.json) |
| 3 | masterWorker | 4 | 1 | 29.744 | 0.795 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-pool-sweep/round-003/masterWorker-limit-1/run-2895398168/run.json) |
| 3 | masterWorker | 4 | 4 | 29.866 | 0.758 | 36 | 15 / 4 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-pool-sweep/round-003/masterWorker-limit-4/run-4154000398/run.json) |
| 3 | masterWorker | 4 | 2 | 29.741 | 0.756 | 36 | 15 / 2 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-pool-sweep/round-003/masterWorker-limit-2/run-2084692905/run.json) |

## Additional cache-matched executor round

Ollama slots available: 1. [Campaign summary](../../output/pilots/local-Cny51sDu/t1-executors-warm/pilot-summary.json) · [Original report](../../output/pilots/local-Cny51sDu/results.md)

| Round | Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | sequential | 1 | 1 | 30.081 | 0.695 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors-warm/round-001/sequential/run-2830540697/run.json) |
| 1 | masterWorker | 4 | 1 | 30.085 | 0.830 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors-warm/round-001/masterWorker/run-936590289/run.json) |
| 1 | mapReducer | 4 | 1 | 29.715 | 0.819 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors-warm/round-001/mapReducer/run-1732213659/run.json) |
| 1 | forkJoin | 4 | 1 | 30.026 | 0.760 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/local-Cny51sDu/t1-executors-warm/round-001/forkJoin/run-213569544/run.json) |

## Six-document full-workload warm-up demo

Ollama slots available: 1. [Campaign summary](../../output/pilots/warm-demo-KY8ZPIaS/measured/pilot-summary.json) · [Original report](../../output/pilots/warm-demo-KY8ZPIaS/results.md)

| Round | Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | sequential | 1 | 1 | 30.768 | 0.718 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/warm-demo-KY8ZPIaS/measured/round-001/sequential/run-22099375/run.json) |
| 1 | mapReducer | 4 | 1 | 29.977 | 0.848 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/warm-demo-KY8ZPIaS/measured/round-001/mapReducer/run-3799670524/run.json) |
| 1 | masterWorker | 4 | 1 | 30.366 | 0.731 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/warm-demo-KY8ZPIaS/measured/round-001/masterWorker/run-3051737993/run.json) |
| 1 | forkJoin | 4 | 1 | 29.527 | 0.874 | 36 | 15 / 1 | 9,896 | 9,881 (15/15) | 1,475 | 6/6 | [run.json](../../output/pilots/warm-demo-KY8ZPIaS/measured/round-001/forkJoin/run-1736870658/run.json) |

## 20-document T1 demo

Ollama slots available: 1. [Campaign summary](../../output/pilots/large-warm-demo-sgAjqU3G/measured/pilot-summary.json) · [Original report](../../output/pilots/large-warm-demo-sgAjqU3G/results.md)

| Round | Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | sequential | 1 | 1 | 75.810 | 2.930 | 98 | 45 / 1 | 40,575 | 40,234 (45/45) | 3,623 | 20/20 | [run.json](../../output/pilots/large-warm-demo-sgAjqU3G/measured/round-001/sequential/run-1666397969/run.json) |
| 1 | mapReducer | 4 | 1 | 75.623 | 2.947 | 98 | 45 / 1 | 40,575 | 40,530 (45/45) | 3,647 | 20/20 | [run.json](../../output/pilots/large-warm-demo-sgAjqU3G/measured/round-001/mapReducer/run-4180756506/run.json) |
| 1 | masterWorker | 4 | 1 | 75.744 | 2.994 | 98 | 45 / 1 | 40,575 | 40,530 (45/45) | 3,647 | 20/20 | [run.json](../../output/pilots/large-warm-demo-sgAjqU3G/measured/round-001/masterWorker/run-3766865055/run.json) |
| 1 | forkJoin | 4 | 1 | 76.756 | 3.043 | 98 | 45 / 1 | 40,575 | 40,530 (45/45) | 3,647 | 20/20 | [run.json](../../output/pilots/large-warm-demo-sgAjqU3G/measured/round-001/forkJoin/run-855559282/run.json) |
| Recheck | sequential | 1 | 1 | 76.513 | 2.975 | 98 | 45 / 1 | 40,575 | 40,530 (45/45) | 3,647 | 20/20 | [run.json](../../output/pilots/large-warm-demo-sgAjqU3G/sequential-cache-recheck/run-86722205/run.json) |

## 21-document T2 stress comparison

Ollama slots available: 1. [Campaign summary](../../output/pilots/stress-warm-demo-ZWUwIwUm/measured/pilot-summary.json) · [Original report](../../output/pilots/stress-warm-demo-ZWUwIwUm/results.md)

| Round | Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | sequential | 1 | 1 | 168.690 | 4.183 | 150 | 72 / 1 | 60,894 | 4,081 (72/72) | 6,053 | 21/21 | [run.json](../../output/pilots/stress-warm-demo-ZWUwIwUm/measured/round-001/sequential/run-2583014630/run.json) |
| 1 | mapReducer | 10 | 1 | 161.154 | 5.401 | 150 | 72 / 1 | 60,894 | 14,359 (72/72) | 6,053 | 21/21 | [run.json](../../output/pilots/stress-warm-demo-ZWUwIwUm/measured/round-001/mapReducer/run-1013549134/run.json) |
| 1 | masterWorker | 10 | 1 | 170.345 | 4.716 | 150 | 72 / 1 | 60,894 | 5,861 (72/72) | 6,053 | 21/21 | [run.json](../../output/pilots/stress-warm-demo-ZWUwIwUm/measured/round-001/masterWorker/run-952822286/run.json) |
| 1 | forkJoin | 10 | 1 | 171.347 | 4.825 | 150 | 72 / 1 | 60,894 | 5,905 (72/72) | 6,053 | 21/21 | [run.json](../../output/pilots/stress-warm-demo-ZWUwIwUm/measured/round-001/forkJoin/run-1916388052/run.json) |

## Four-slot T2 inference sweep

Ollama slots available: 4. [Campaign summary](../../output/pilots/stress-parallel-3YG3cbaS/measured/pilot-summary.json) · [Original report](../../output/pilots/stress-parallel-3YG3cbaS/results.md)

| Round | Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | masterWorker | 10 | 4 | 105.718 | 6.149 | 150 | 72 / 4 | 60,942 | 5,401 (72/72) | 6,125 | 21/21 | [run.json](../../output/pilots/stress-parallel-3YG3cbaS/measured/round-001/masterWorker-limit-4/run-3127923560/run.json) |
| 1 | masterWorker | 10 | 1 | 180.596 | 4.712 | 150 | 72 / 1 | 60,935 | 5,783 (72/72) | 6,170 | 21/21 | [run.json](../../output/pilots/stress-parallel-3YG3cbaS/measured/round-001/masterWorker-limit-1/run-2014858613/run.json) |
| 1 | masterWorker | 10 | 2 | 131.948 | 5.304 | 150 | 72 / 2 | 60,894 | 5,615 (72/72) | 6,054 | 21/21 | [run.json](../../output/pilots/stress-parallel-3YG3cbaS/measured/round-001/masterWorker-limit-2/run-1641783965/run.json) |

## Four-slot T2 executor comparison

Ollama slots available: 4. Sequential stayed at client limit 1 and the other executors used limit 4.
[Campaign summary](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/measured/pilot-summary.json) · [Original report](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/results.md) · [Request audit](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/audit.json)

| Round | Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | forkJoin | 10 | 4 | 131.410 | 71.040 | 150 | 72 / 4 | 60,932 | 6,947 (72/72) | 6,129 | 21/21 | [run.json](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/measured/round-001/forkJoin/run-2533547924/run.json) |
| 1 | mapReducer | 10 | 4 | 113.786 | 5.509 | 150 | 72 / 4 | 60,921 | 5,297 (72/72) | 6,110 | 21/21 | [run.json](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/measured/round-001/mapReducer/run-1091857355/run.json) |
| 1 | sequential | 1 | 1 | 180.906 | 13.036 | 150 | 72 / 1 | 60,941 | 15,223 (72/72) | 6,155 | 21/21 | [run.json](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/measured/round-001/sequential/run-634331937/run.json) |
| 1 | masterWorker | 10 | 4 | 92.393 | 4.993 | 150 | 72 / 4 | 60,883 | 15,316 (72/72) | 6,064 | 21/21 | [run.json](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/measured/round-001/masterWorker/run-4227173981/run.json) |
| 2 | masterWorker | 10 | 4 | 102.398 | 4.520 | 150 | 72 / 4 | 60,910 | 6,925 (72/72) | 6,090 | 21/21 | [run.json](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/measured/round-002/masterWorker/run-1869997090/run.json) |
| 2 | sequential | 1 | 1 | 170.077 | 5.241 | 150 | 72 / 1 | 60,935 | 15,211 (72/72) | 6,170 | 21/21 | [run.json](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/measured/round-002/sequential/run-3120445366/run.json) |
| 2 | mapReducer | 10 | 4 | 93.129 | 5.472 | 150 | 72 / 4 | 60,915 | 15,970 (72/72) | 6,115 | 21/21 | [run.json](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/measured/round-002/mapReducer/run-3963381038/run.json) |
| 2 | forkJoin | 10 | 4 | 122.856 | 6.876 | 150 | 72 / 4 | 60,932 | 8,551 (72/72) | 6,111 | 21/21 | [run.json](../../output/pilots/stress-executors-parallel-Q9VnNJ2Z/measured/round-002/forkJoin/run-2134093933/run.json) |

## Large fixture T1 and T2 comparison

Ollama slots available: 4. Sequential used one worker and client limit one.
The three concurrent executors used four workers and client limit four.
[Full report](../../output/pilots/large-topologies-yts5n82B/results.md) · [Per-task audit](../../output/pilots/large-topologies-yts5n82B/audit.json)

| Topology | Round | Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| T1 | 1 | sequential | 1 | 1 | 79.563 | 2.937 | 98 | 45 / 1 | 40,579 | 38,796 (45/45) | 3,635 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-001/sequential/run-2215673691/run.json) |
| T1 | 1 | masterWorker | 4 | 4 | 31.623 | 3.149 | 98 | 45 / 4 | 40,604 | 39,048 (45/45) | 3,702 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-001/masterWorker/run-2456605665/run.json) |
| T1 | 1 | forkJoin | 4 | 4 | 32.799 | 3.085 | 98 | 45 / 4 | 40,602 | 39,735 (45/45) | 3,685 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-001/forkJoin/run-4039794935/run.json) |
| T1 | 1 | mapReducer | 4 | 4 | 32.311 | 3.111 | 98 | 45 / 4 | 40,611 | 40,216 (45/45) | 3,699 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-001/mapReducer/run-3498662533/run.json) |
| T1 | 2 | masterWorker | 4 | 4 | 31.240 | 3.017 | 98 | 45 / 4 | 40,612 | 40,155 (45/45) | 3,695 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-002/masterWorker/run-1457904672/run.json) |
| T1 | 2 | sequential | 1 | 1 | 78.318 | 2.876 | 98 | 45 / 1 | 40,579 | 39,208 (45/45) | 3,635 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-002/sequential/run-3104482227/run.json) |
| T1 | 2 | mapReducer | 4 | 4 | 33.617 | 2.931 | 98 | 45 / 4 | 40,623 | 38,796 (45/45) | 3,722 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-002/mapReducer/run-925409451/run.json) |
| T1 | 2 | forkJoin | 4 | 4 | 31.998 | 3.090 | 98 | 45 / 4 | 40,609 | 40,549 (45/45) | 3,697 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-002/forkJoin/run-2391753236/run.json) |
| T1 | 3 | forkJoin | 4 | 4 | 32.486 | 2.935 | 98 | 45 / 4 | 40,609 | 40,564 (45/45) | 3,709 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-003/forkJoin/run-409293246/run.json) |
| T1 | 3 | mapReducer | 4 | 4 | 30.737 | 2.919 | 98 | 45 / 4 | 40,609 | 40,564 (45/45) | 3,696 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-003/mapReducer/run-166766772/run.json) |
| T1 | 3 | masterWorker | 4 | 4 | 29.207 | 2.695 | 98 | 45 / 4 | 40,605 | 39,805 (45/45) | 3,687 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-003/masterWorker/run-4109672317/run.json) |
| T1 | 3 | sequential | 1 | 1 | 76.246 | 2.844 | 98 | 45 / 1 | 40,579 | 39,208 (45/45) | 3,635 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T1-measured/round-003/sequential/run-3289173838/run.json) |
| T2 | 1 | sequential | 1 | 1 | 159.976 | 3.099 | 138 | 85 / 1 | 45,009 | 40,938 (85/85) | 7,713 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-001/sequential/run-658049399/run.json) |
| T2 | 1 | masterWorker | 4 | 4 | 60.186 | 3.434 | 138 | 85 / 4 | 44,991 | 42,881 (85/85) | 7,706 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-001/masterWorker/run-2846971281/run.json) |
| T2 | 1 | forkJoin | 4 | 4 | 61.692 | 3.538 | 138 | 85 / 4 | 44,977 | 44,189 (85/85) | 7,687 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-001/forkJoin/run-2320399396/run.json) |
| T2 | 1 | mapReducer | 4 | 4 | 62.938 | 3.982 | 138 | 85 / 4 | 44,999 | 44,288 (85/85) | 7,689 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-001/mapReducer/run-3651710217/run.json) |
| T2 | 2 | masterWorker | 4 | 4 | 58.856 | 3.500 | 138 | 85 / 4 | 44,999 | 44,914 (85/85) | 7,688 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-002/masterWorker/run-1115673969/run.json) |
| T2 | 2 | sequential | 1 | 1 | 164.340 | 3.199 | 138 | 85 / 1 | 45,009 | 43,209 (85/85) | 7,713 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-002/sequential/run-2251233759/run.json) |
| T2 | 2 | mapReducer | 4 | 4 | 61.152 | 4.109 | 138 | 85 / 4 | 44,976 | 43,044 (85/85) | 7,701 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-002/mapReducer/run-2735429389/run.json) |
| T2 | 2 | forkJoin | 4 | 4 | 60.208 | 3.149 | 138 | 85 / 4 | 45,030 | 43,436 (85/85) | 7,743 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-002/forkJoin/run-2422008280/run.json) |
| T2 | 3 | forkJoin | 4 | 4 | 59.169 | 3.169 | 138 | 85 / 4 | 45,036 | 44,808 (85/85) | 7,747 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-003/forkJoin/run-291430277/run.json) |
| T2 | 3 | mapReducer | 4 | 4 | 58.880 | 4.129 | 138 | 85 / 4 | 44,994 | 44,035 (85/85) | 7,690 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-003/mapReducer/run-2697125041/run.json) |
| T2 | 3 | masterWorker | 4 | 4 | 59.008 | 3.038 | 138 | 85 / 4 | 45,022 | 43,895 (85/85) | 7,728 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-003/masterWorker/run-1226311291/run.json) |
| T2 | 3 | sequential | 1 | 1 | 167.240 | 4.370 | 138 | 85 / 1 | 45,009 | 43,218 (85/85) | 7,713 | 20/20 | [run.json](../../output/pilots/large-topologies-yts5n82B/T2-measured/round-003/sequential/run-1002423494/run.json) |

## Eight-slot T1 master-worker follow-up

Ollama slots available: 8. [Full comparison](../../output/pilots/large-t1-eight-UQOxBCSD/results.md)

| Executor | Workers | Client limit | Makespan s | CPU ms | Tasks | Requests / peak HTTP | Prompt tokens | Cache tokens (coverage) | Output tokens | Labels | Manifest |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| masterWorker | 8 | 8 | 37.905 | 3.828 | 98 | 45 / 8 | 40,610 | 39,959 (45/45) | 3,713 | 20/20 | [run.json](../../output/pilots/large-t1-eight-UQOxBCSD/measured/run-3999723230/run.json) |

## Recorder overhead samples

Seven Go benchmark repetitions per executor and recorder mode. Values are nanoseconds per
workflow, in observation order. [Raw benchmark output](../../output/pilots/local-Cny51sDu/recorder-overhead.txt)

| Executor | Recorder off (ns/op) | Recorder on (ns/op) |
|---|---|---|
| sequential | 43,985, 37,384, 37,375, 37,670, 36,659, 35,998, 36,039 | 43,901, 44,344, 44,953, 45,196, 44,004, 43,842, 43,721 |
| masterWorker | 63,129, 62,378, 62,699, 62,358, 63,562, 64,807, 64,573 | 79,885, 79,471, 79,282, 78,319, 77,551, 77,598, 77,341 |
| forkJoin | 92,949, 92,774, 92,663, 92,952, 92,893, 93,424, 92,756 | 109,298, 109,378, 109,653, 109,131, 109,086, 107,894, 111,471 |
| mapReducer | 152,567, 152,137, 151,425, 151,998, 153,631, 150,089, 148,924 | 165,788, 165,679, 165,280, 165,522, 165,012, 165,380, 165,647 |
