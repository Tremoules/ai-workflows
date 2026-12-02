# Benchmark runbook

This is the full, ordered procedure for the benchmark campaign on the Windows
RTX 3080 host: preparing the machine, the pilots, calibrating the cost profile,
and the final campaign. Run every command in PowerShell from the `ai_workflows`
folder, the one that contains `engine/` and `scripts/`.

For how each tool works, see:

- [measurement-strategy.md](measurement-strategy.md#benchmark-campaigns) for the
  runner, the analyzer, and what makes a run usable
- [data/costs/README.md](../data/costs/README.md#measured-profiles) for how the cost
  profile is estimated

| Phase | What | Typical length |
| --- | --- | --- |
| 0 | One-time setup | 10 min |
| 1 | Prepare the machine (every session) | 10 min |
| 2 | 1-rep pilot: does everything fit? | about 1 h |
| 3 | 10-rep pilot: calibration data | one night |
| 4 | Restore, calibrate and freeze the cost profile, review the pilot | 30 min |
| 5 | Final campaign: 30 reps, both policies, limits 1 and 4 | about 43 h over several nights, resumable |
| 6 | Analyze and report | 15 min |
| 7 | Capacity experiment: c = 4 vs c = 8 on each topology's best setup | about 2.5 h |
| 8 | Model comparison: does the c = 4 speedup depend on model size? | about 1 h, plus downloads |

Fixed choices for this campaign:

- Dataset `data/examples/document-analysis-large`, so T1 and T2 share one corpus.
- Model `qwen3:4b-instruct` with the default generation settings: context 8192,
  1024 output tokens, 5 min request timeout.
- Default T2 chunking: 1800 bytes per chunk, group size 2.
- Ollama server parallelism `4`.
- Client inference limits: the pilots measured `1 2 4`, and the final campaign uses
  `1 4`. c = 2 was dropped because the backend's speed at c = 2 is bimodal and gives
  no reliable benefit; see [pilot-findings.md](pilot-findings.md).
- `GOMAXPROCS=8`.

Keep all of these identical across the pilots and the campaign. If you change one,
recalibrate.

---

## 0. One-time setup

1. Check that Go and Python 3.8+ are on PATH (`go version`, `python --version`), and
   that Ollama is installed with the model pulled:

   ```powershell
   ollama pull qwen3:4b-instruct
   ```

2. Create the analysis environment. Only the analyzer needs it; the runner uses
   the standard library.

   ```powershell
   python -m venv .venv
   .venv\Scripts\python -m pip install -r scripts\requirements-analysis.txt
   ```

3. Confirm the scripts work without a GPU or Ollama:

   ```powershell
   .venv\Scripts\python -m unittest discover -s scripts\tests
   ```

4. Optional but recommended: in Task Manager → Startup apps, turn off launchers you
   don't need at every login (Steam, Epic, GOG, Riot, Overwolf, Discord, and so on).
   Every reboot then starts cleaner.

## 1. Prepare the machine (before every run session)

Do this before phase 2, phase 3, and every night of phase 5. The machine must be
in the same state each time, otherwise timings from different sessions aren't
comparable.

1. Pause Windows Update for a week: Settings → Windows Update → Pause updates.
   Otherwise it can install updates and reboot mid-run.
2. Move Windows Automatic Maintenance out of the run window. Defender's scheduled scan
   runs inside it, along with disk optimization and cleanup; Windows Security has no
   setting for the scan time. Go to Control Panel → System and Security → Security and
   Maintenance → expand **Maintenance** → **Change maintenance settings**:
   - Set "Run maintenance tasks daily at" to a time you won't be benchmarking, such as
     12:00. The default is 2:00 AM.
   - Untick "Allow scheduled maintenance to wake up my computer at the scheduled time".

   Windows also starts maintenance when it considers the PC idle, which can happen
   mid-run because runs mostly use the GPU. If you are at the PC and see it running,
   click **Stop maintenance** in the same panel. Don't disable maintenance itself,
   and leave Defender's real-time protection on.
3. Reboot, log in, and wait about 5 minutes for startup tasks to settle.
4. Save any open work, then open PowerShell as administrator in the `ai_workflows`
   folder.
5. Preview what will be stopped (this changes nothing):

   ```powershell
   .\scripts\bench-env.ps1
   ```

6. Apply it. This closes non-essential apps, stops third-party services, sets
   `OLLAMA_NUM_PARALLEL=4` and `OLLAMA_MAX_LOADED_MODELS=1`, and restarts Ollama.
   Ollama comes back as a hidden server only: there is no app window or tray icon,
   and no hourly update check that could change the version mid-run. Its log is
   `output\bench-env\ollama-serve.log`. Restore brings the normal app back.

   ```powershell
   .\scripts\bench-env.ps1 -Apply -OllamaParallel 4
   ```

7. Read the warnings at the end. Aim for "Environment looks ready" before starting.
   You can re-check at any time with:

   ```powershell
   .\scripts\bench-env.ps1 -Mode Check
   ```

8. Start the run from this same window and leave the machine alone. Don't play,
   browse, stream, or remote-desktop into it. Checking `runs.csv` over Tailscale/SSH
   is fine.

If PowerShell refuses to run the script because of the execution policy, run it
for this window only:
`powershell -ExecutionPolicy Bypass -File .\scripts\bench-env.ps1 -Apply -OllamaParallel 4`.

## 2. One-rep pilot: does everything fit?

This runs every FIFO configuration once on the real model, 74 runs in about an
hour. It checks:

- that c=4 fits in VRAM
- that warm-up keeps the model resident
- that nothing times out

It also measures real run times for the ETA.

```powershell
python scripts\run-benchmarks.py --purpose pilot --repetitions 1 --policies fifo --inference-limits 1 2 4 --dataset data\examples\document-analysis-large --declared-server-parallelism 4 --campaign-id pilot-large-r1 --server-observation "bench-env applied, OLLAMA_NUM_PARALLEL=4, MAX_LOADED_MODELS=1, AC power"
```

When it finishes, check that:

- The last line says `Finished · 0 incomplete configuration(s)`, and no lines
  printed `unusable:`.
- The model stayed loaded. In `output\benchmarks\pilot-large-r1\sessions.jsonl`, the
  `residency_after_warmup` event should show `"resident": true`.
- The run took the time you expect. This prints the ETA for the 10-rep pilot without
  running anything:

  ```powershell
  python scripts\run-benchmarks.py --dry-run --repetitions 10 --policies fifo --inference-limits 1 2 4 --dataset data\examples\document-analysis-large --eta-from output\benchmarks\pilot-large-r1\runs.csv
  ```

If runs failed or timed out, stop here and look at the `issues` column of
`output\benchmarks\pilot-large-r1\runs.csv` before going on. If a configuration
does not fit at c=4, the fix is a lower server parallelism. That changes the
fixed choices above.

## 3. Ten-rep pilot: calibration data

This is the same matrix with 10 repetitions, 740 runs, about one night. It is
**calibration only** and never counts toward the final results.

Repeat phase 1 first, then:

```powershell
python scripts\run-benchmarks.py --purpose pilot --repetitions 10 --policies fifo --inference-limits 1 2 4 --dataset data\examples\document-analysis-large --declared-server-parallelism 4 --campaign-id pilot-large-r10 --server-observation "bench-env applied, OLLAMA_NUM_PARALLEL=4, MAX_LOADED_MODELS=1, AC power"
```

If it stops (Ctrl-C, crash, reboot, power cut), redo phase 1 and continue. Finished
runs are never repeated:

```powershell
python scripts\run-benchmarks.py --resume output\benchmarks\pilot-large-r10
```

## 4. Restore, calibrate, review

1. Bring the machine back to normal (or just reboot):

   ```powershell
   .\scripts\bench-env.ps1 -Mode Restore -Apply
   ```

2. Derive the cost profile from the pilot's sequential runs. Check the table it
   prints first:

   ```powershell
   python scripts\calibrate-cost-profile.py --campaign output\benchmarks\pilot-large-r10 --dry-run
   ```

   Inference families (`classify`, `summarize`, `chunk`, `document-group`,
   `topic-group`, `combine`) should be in the hundreds of ms to seconds. CPU families
   should be in µs to ms. A few CPU families may say "floored at 1 ns", which is fine
   and is caused by the coarse Windows clock.

3. Write it:

   ```powershell
   python scripts\calibrate-cost-profile.py --campaign output\benchmarks\pilot-large-r10
   ```

   This creates:

   - `data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.json`
   - its `.calibration.json` sidecar

4. Look at the `sensitivity` section of the sidecar. It shows concurrent inference
   time divided by sequential time, per family and configuration. Values that grow
   a lot with the client limit mean contention reshapes the cost ratios. Note that
   in the report.
5. Analyze the pilot. This is useful for the ETA, variability, and failure rates,
   not as results:

   ```powershell
   .venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\pilot-large-r10\runs.csv
   ```

   Open `output\benchmarks\pilot-large-r10\analysis\report.md`. Check:

   - the failure table
   - the assignment accuracy, which should be high on this dataset
   - how wide the speedup CIs are at n=10, since they shrink at n=30

6. Freeze the profile by committing it. From then on, the file must stay
   byte-identical for the whole campaign; the runner checks its hash.

   ```powershell
   git add data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.json data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.calibration.json
   git commit -m "Add measured cost profile for qwen3:4b-instruct on document-analysis-large"
   ```

## 5. Final campaign

The full matrix covers:

- topologies T1 and T2
- three executors
- FIFO and criticalPath
- workers 4 7 8 16
- client limits **1 and 4**
- the sequential baselines

That's 98 configurations × 30 repetitions = 2,940 runs. The pilot timings estimate
about 43 h, plus up to 7 h of supplemental rounds, over several nights. c = 2 is left
out on purpose; [pilot-findings.md](pilot-findings.md) records why, for the report.

1. Get the ETA first:

   ```powershell
   python scripts\run-benchmarks.py --dry-run --inference-limits 1 4 --dataset data\examples\document-analysis-large --cost-profile data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.json --eta-from output\benchmarks\pilot-large-r10\runs.csv
   ```

2. Do phase 1. Optionally, start the GPU log in a second window; it reads the GPU
   every 5 s, which costs essentially nothing, and it explains backend behaviour
   afterwards:

   ```powershell
   nvidia-smi --query-gpu=timestamp,pstate,clocks.sm,clocks.mem,power.draw,temperature.gpu,utilization.gpu,memory.used --format=csv -l 5 -f output\benchmarks\campaign-large-q4-gpu.csv
   ```

   On later nights, use a new file name each time, such as `campaign-large-q4-gpu-2.csv`,
   because `-f` overwrites.

3. Start the campaign:

   ```powershell
   python scripts\run-benchmarks.py --inference-limits 1 4 --dataset data\examples\document-analysis-large --cost-profile data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.json --declared-server-parallelism 4 --campaign-id campaign-large-q4 --server-observation "bench-env applied, OLLAMA_NUM_PARALLEL=4, MAX_LOADED_MODELS=1, AC power; c=2 excluded per docs/pilot-findings.md"
   ```

4. Each morning, if it's still running and you need the machine, press Ctrl-C in the
   runner window, and in the GPU-log window if you use one. The current run is kept as
   `interrupted` and retried later. Restore
   (`.\scripts\bench-env.ps1 -Mode Restore -Apply`) and use the PC normally.
5. Each evening, do phase 1 again, start the GPU log under a new file name, and resume:

   ```powershell
   python scripts\run-benchmarks.py --resume output\benchmarks\campaign-large-q4
   ```

   Each resume is a new session with a fresh warm-up, and the analyzer's timeline
   figure marks it. Keep the evening preparation identical.

6. To check progress at any time, without stopping the campaign:

   ```powershell
   .venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\campaign-large-q4\runs.csv --no-figures
   ```

   The report is labelled PROVISIONAL until every configuration has 30 usable runs.

The campaign is done when the runner prints
`Finished · 0 incomplete configuration(s)`. If configurations stay incomplete after
the supplemental rounds, they are reported as incomplete; nothing is hidden.

Never change these mid-campaign:

- the dataset or the cost profile file
- the model or Ollama version
- Ollama's settings
- the code: the binary is built once per campaign
- how you prepare the machine

The resume refuses to continue if the dataset, profile, binary, or model changed.

## 6. Analyze and report

The interpreted results of the completed campaign are in
[campaign-results.md](campaign-results.md).

```powershell
.venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\campaign-large-q4\runs.csv
```

Outputs in `output\benchmarks\campaign-large-q4\analysis\`:

- `report.md`: completeness, failures, ranking per topology (with whether the data
  separates the leaders), workload and quality, the three metric views, and figures.
- `summary.csv`: one row per configuration.
- `comparisons.csv`: paired speedups and executor/policy/worker/limit/topology
  comparisons, with 95% CIs.
- `figures/`: makespan box plots, speedup vs workers, throughput and HTTP p95 vs
  client limit, CPU/lexical timings, and a timeline by execution order.

When writing it up:

- Speedups with a client limit above 1 are labelled `configuration_speedup`.
- T2/T1 compares different work.
- Per-task CPU timings on this host are quantized to about 0.5 ms.
- Summary quality is unevaluated unless you apply a rubric.

## 7. Capacity experiment: does c = 8 help?

Run this after the final campaign. It asks one question: on each topology's best
configuration, does raising the client inference limit from 4 to 8 reduce makespan?
Everything except c stays fixed.

### Why it needs a different server setup

With `OLLAMA_NUM_PARALLEL=4`, a client limit of 8 only queues requests at the server.
A real test needs 8 server slots. On the RTX 3080, 8 slots at 8192 tokens with the
default 16-bit KV cache need about 11.8 GB of VRAM, more than the card's 10 GB:

- model weights: 2.4 GB
- KV cache: 9.2 GB
- compute buffers: about 0.3 GB

This experiment therefore uses an **8-bit KV cache** (`q8_0`, which requires flash
attention). That brings 8 slots to about 7.3 GB.

Because the server setup differs from the campaign's, both limits are re-measured on
this server, in the same randomized rounds, as a same-server control.

> **Outcome (27 Nov 2026):** the same-server control did not work. On 8 slots, c = 4
> fell into the backend slow mode that c = 2 showed on 4 slots, and ran slower than
> sequential. The write-up therefore compares the **matched setups**, 4 slots at
> c = 4 (the campaign) against 8 slots at c = 8 (this experiment), and lists the
> other differences between them. See
> [campaign-results.md, section 5](campaign-results.md#5-capacity-experiment-8-server-slots-at-c--8).

### 1. Pick each topology's best setup

Open `output\benchmarks\campaign-large-q4\analysis\report.md`, section "Ranking". For
each topology, note the leader's executor, policy, and worker count p.

- **If p is below 8** (4 or 7): c = 8 cannot use more than p workers, so use **p = 16**
  for both limits in that topology.
- **If the report says the data does not establish a winner:** use the configuration
  with the lowest observed median, as the report names it. Mention in the write-up that
  it is not a clear winner.

**Chosen for `campaign-large-q4`:**

| Topology | Campaign leader (lowest observed median) | Phase 7 setup | Why |
| --- | --- | --- | --- |
| T1 | `T1-masterWorker-fifo-p16-c4`, 12.78 s | `masterWorker`, `fifo`, p = 16 | leader's own p |
| T2 | `T2-masterWorker-criticalPath-p7-c4`, 43.12 s | `masterWorker`, `criticalPath`, p = 16 | leader's p = 7 is below 8 |

Neither leader is a clear winner. On T1 the paired CI against #2 is 0.755–1.299, and
five other configurations are within the CI. On T2 it is 0.989–1.016 against
`T2-masterWorker-criticalPath-p8-c4`. Say so in the write-up: phase 7 tests c = 8 on
a representative fast configuration, not on a proven best one. Both choices use
masterWorker, the executor the campaign does show to be fastest at c = 4.

### 2. Prepare the machine with 8 slots and the 8-bit cache

Do phase 1, but apply with these options:

```powershell
.\scripts\bench-env.ps1 -Apply -OllamaParallel 8 -OllamaKvCacheType q8_0
```

It should end with `OLLAMA_NUM_PARALLEL=8, ..., OLLAMA_KV_CACHE_TYPE=q8_0, OLLAMA_FLASH_ATTENTION=1`.

### 3. Run one small campaign per topology

Each campaign has a sequential baseline, the best setup at c = 4, and the same setup at
c = 8. That's 3 configurations × 30 repetitions. The values below are the ones chosen in
step 1. `--cost-profile` is only needed when the policy is `criticalPath`, but it is
harmless otherwise. Run T1 first: it is short, and it doubles as the VRAM fit check.
The warm-up runs at c = 8, so all 8 slots are allocated before the first measured run.

```powershell
python scripts\run-benchmarks.py --topologies T1 --executors masterWorker --policies fifo --workers 16 --inference-limits 4 8 --dataset data\examples\document-analysis-large --cost-profile data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.json --declared-server-parallelism 8 --campaign-id capacity-t1-q8 --server-observation "bench-env applied, OLLAMA_NUM_PARALLEL=8, OLLAMA_KV_CACHE_TYPE=q8_0, OLLAMA_FLASH_ATTENTION=1, AC power; capacity experiment c=4 vs c=8"
```

```powershell
python scripts\run-benchmarks.py --topologies T2 --executors masterWorker --policies criticalPath --workers 16 --inference-limits 4 8 --dataset data\examples\document-analysis-large --cost-profile data\costs\qwen3-4b-instruct-document-analysis-large-sequential-v1.json --declared-server-parallelism 8 --campaign-id capacity-t2-q8 --server-observation "bench-env applied, OLLAMA_NUM_PARALLEL=8, OLLAMA_KV_CACHE_TYPE=q8_0, OLLAMA_FLASH_ATTENTION=1, AC power; capacity experiment c=4 vs c=8"
```

Use the GPU log here too, with files `capacity-t1-q8-gpu.csv` and
`capacity-t2-q8-gpu.csv`. With `--eta-from output\benchmarks\campaign-large-q4\runs.csv`,
the dry run estimates about 34 min for T1 and about 1 h 53 min for T2, plus up to
6 and 18 min of supplemental rounds. Those figures are pessimistic, because the c = 8
runs have no timing yet and are estimated at the topology median. Add `--dry-run` to
either command to see the estimate first.

**Check that the model fits on the GPU.** This matters: if Ollama moved part of the
model to the CPU, every number is invalid. Once the first campaign has finished its
warm-up, run these in another window:

```powershell
ollama ps
```

```powershell
Select-String -Path output\bench-env\ollama-serve.log -Pattern "offloaded .* layers to GPU","n_seq_max","llama_kv_cache: size" | Select-Object -Last 3
```

`ollama ps` must show `100% GPU`. The log must show `offloaded 37/37 layers to GPU`,
`n_seq_max = 8`, and a KV cache with `K (q8_0)`. If it does not fit, stop and note it.
"8 slots do not fit in 10 GB even with an 8-bit cache" is itself a result.

### 4. Analyze and compare

```powershell
.venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\capacity-t1-q8\runs.csv
```

```powershell
.venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\capacity-t2-q8\runs.csv
```

In each `analysis\comparisons.csv`, the row with `comparison = inference_limit`,
labelled `c4 vs c8`, compares the two limits on this server. Its ratio is
median(c = 4) / median(c = 8), so a value above 1 means c = 8 is faster, with a 95% CI
over paired rounds. First check that c = 4 behaved normally here: it should be faster
than sequential, with a spread like the campaign's. If it is not (as happened on
27 Nov 2026), use the matched-setup comparison against the campaign instead, as
described in the outcome note above. Report the result next to:

- the speedup against sequential at both limits (`comparison = speedup`)
- HTTP p95 and output tokens per workflow second from `summary.csv`, which show
  whether c = 8 raises throughput or only latency
- the GPU log, to compare utilization and power at c = 4 and c = 8

**T1 also needs the cache-stratified comparison.** The campaign's T1 runs were cache
hits or misses about half the time each, which hides small differences in paired
ratios. With 8 slots, the share of misses may change, and that change is part of
what c = 8 does. Report the miss share at each limit
(`ollama_cached_prompt_tokens_per_prompt_token`, a miss is below 0.5), then run:

```powershell
.venv\Scripts\python scripts\analyze-t1-cache.py --csv output\benchmarks\capacity-t1-q8\runs.csv
```

In `analysis\t1-cache-comparisons.csv`, the `inference_limit` row compares c = 8
(`a`) with c = 4 (`b`). Its ratio is median(c = 8) / median(c = 4), the inverse of
the paired one, so below 1 means c = 8 is faster. The script prints how many runs fall
between the two modes. If that count is not near zero, the clean hit/miss split no
longer holds with 8 slots, and the stratified result should not be used.

### 5. Return to the normal setup

Re-apply without the cache option, or reboot and run the next phase 1 as usual. Any
`bench-env -Apply` without `-OllamaKvCacheType` clears the 8-bit cache settings, and
`-OllamaParallel 4` restores 4 slots:

```powershell
.\scripts\bench-env.ps1 -Apply -OllamaParallel 4
```

Then `.\scripts\bench-env.ps1 -Mode Restore -Apply`, or reboot, to get your apps back.

## 8. Model comparison: does the c = 4 speedup depend on model size?

Run this after phase 7. It asks whether concurrency pays off differently for smaller and
larger models. The expectation from the literature
([references.md](references.md#llm-inference-why-concurrency-helps-and-when-it-stops-helping)):
decoding one stream is memory-bandwidth-bound, because every token re-reads all the
weights. Running 4 streams shares those reads, so a larger model should gain more from
c = 4 than a small one.

> **Outcome (2 Dec 2026):** `qwen3:1.7b` was dropped. It classified only 11 of 20
> documents correctly, which overflowed T1's combine prompt and would change the task
> graph. The comparison was run with the 4B and the 8B only. Results are in
> [campaign-results.md, section 6](campaign-results.md#6-model-comparison-does-the-c--4-speedup-depend-on-model-size).
> Before adding any model, run the accuracy pre-check in step 3.

### The design

The planned design used three models from one architecture, so model size is the only
thing that changes. The same architecture and tokenizer give identical prompts and
token counts:

| Model | Ollama tag | Weights (Q4_K_M) | Role |
| --- | --- | --- | --- |
| Qwen3 1.7B | `qwen3:1.7b` | 1.4 GB | smaller; dropped, see the outcome note |
| Qwen3 4B Instruct | `qwen3:4b-instruct` | 2.5 GB | the campaign's model, re-measured here |
| Qwen3 8B | `qwen3:8b` | 5.2 GB | larger |

For each model, one small campaign on T1 runs two configurations × 30 repetitions:

- the sequential baseline
- the campaign's T1 leader, masterWorker·FIFO·p16·c4 (lowest observed median, not a clear
  winner; see phase 7, step 1)

FIFO needs no cost profile, so nothing has to be calibrated per model. The result is
each model's speedup at c = 4 against its own sequential baseline, plus its
single-stream generation rate.

Settings shared by all models:

- **`--think false`.** `qwen3:1.7b` and `qwen3:8b` reason before answering by default.
  This would spend the 1024-token budget and generation time on text the engine
  discards, and the amount would vary by request. The base model has no reasoning mode
  (its template never opens a `<think>` block), so for it the setting changes nothing.
  The base-model check in step 4 confirms this.
- **Context 8192, 4 server slots, and the 8-bit KV cache (`q8_0`, with flash
  attention).** The context cannot be reduced, because the engine budgets prompts
  conservatively in bytes and T1's longest prompt (6,132 bytes) needs a context of at
  least about 7,700. At 8192 × 4 slots, `qwen3:8b` needs about 10.3 GB with the 16-bit
  cache, more than the card's 10 GB, and about 8 GB with the 8-bit cache. Every model,
  including the base model, uses the 8-bit cache so they share one server setup.
  Phase 7 measured its cost at about 4% per stream.

### 1. Download the models

The 8B is about 5.2 GB:

```powershell
ollama pull qwen3:8b
```

### 2. Prepare the machine with 4 slots and the 8-bit cache

```powershell
.\scripts\bench-env.ps1 -Apply -OllamaParallel 4 -OllamaKvCacheType q8_0
```

It should end with `OLLAMA_NUM_PARALLEL=4, ..., OLLAMA_KV_CACHE_TYPE=q8_0, OLLAMA_FLASH_ATTENTION=1`.

### 3. Run one campaign per model

**Accuracy pre-check for any model other than the base.** Run one unmeasured
sequential run with a large context, so it completes even if prompts grow, and score
its classifications. Any campaign binary works, for example the base campaign's:

```powershell
output\benchmarks\models-qwen3-4b-instruct\bin\ai-workflows.exe -executor sequential -topology T1 -dataset data\examples\document-analysis-large -model qwen3:8b -think false -context 16384 -ollama-url http://127.0.0.1:11434 -output output\benchmarks\models-qwen3-8b-diagnostic
```

Compare `classification.assignments` in its `results.json` with
`data\examples\document-analysis-large\expected_assignments.json`. Only run the
campaign if every document is correct, with 4 per topic. Misclassified documents change
which summaries each combine task merges, so the task graph would differ from the
other models'.

Run the base model first, then the 8B. The command is the same except for `--model`,
`--campaign-id`, and the GPU log file name if you use one. The runner records each
model's digest and refuses runs whose digest changes, so a campaign can never mix
models.

```powershell
python scripts\run-benchmarks.py --model qwen3:4b-instruct --campaign-id models-qwen3-4b-instruct --think false --topologies T1 --executors masterWorker --policies fifo --workers 16 --inference-limits 4 --dataset data\examples\document-analysis-large --declared-server-parallelism 4 --server-observation "bench-env applied, OLLAMA_NUM_PARALLEL=4, OLLAMA_KV_CACHE_TYPE=q8_0, OLLAMA_FLASH_ATTENTION=1, AC power; model comparison"
```

```powershell
python scripts\run-benchmarks.py --model qwen3:8b --campaign-id models-qwen3-8b --think false --topologies T1 --executors masterWorker --policies fifo --workers 16 --inference-limits 4 --dataset data\examples\document-analysis-large --declared-server-parallelism 4 --server-observation "bench-env applied, OLLAMA_NUM_PARALLEL=4, OLLAMA_KV_CACHE_TYPE=q8_0, OLLAMA_FLASH_ATTENTION=1, AC power; model comparison"
```

Measured durations on 2 Dec 2026: about 20 min for the base model and 30 min for the 8B.
`--dry-run --eta-from output\benchmarks\campaign-large-q4\runs.csv` gives about 21 min
for every model, because it reuses the base model's timings; only the base estimate is
reliable.

**Check each new model right after its warm-up**, in another window:

```powershell
ollama ps
```

```powershell
Select-String -Path output\bench-env\ollama-serve.log -Pattern "offloaded .* layers to GPU","n_seq_max","llama_kv_cache: size" | Select-Object -Last 3
```

`ollama ps` must show `100% GPU`. The log must show all layers offloaded,
`n_seq_max = 4`, and `K (q8_0)`. If the model is partly on the CPU, stop: its numbers
are invalid.

Also look at the first completed run of the 8B. Its
`ollama_backend_output_tokens` in `runs.csv` should be about 3,800, like the base
model's. A much larger count means the model is still reasoning. Stop and report it.

### 4. Analyze and compare

For each campaign:

```powershell
.venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\models-qwen3-4b-instruct\runs.csv
```

```powershell
.venv\Scripts\python scripts\analyze-benchmarks.py --csv output\benchmarks\models-qwen3-8b\runs.csv
```

The answer is each model's `speedup` row in `analysis\comparisons.csv`, the c = 4
leader against that model's sequential baseline. Report it next to:

- the single-stream generation rate (`ollama_backend_output_tokens /
  ollama_backend_output_duration_ns` of the sequential runs), which should scale
  roughly inversely with weight size
- output tokens per workflow second at c = 4, and the GPU log
- classification accuracy and output tokens per run. A smaller model may misclassify
  or write different summaries, which changes its work. Its speedup is still valid,
  because each model is compared only with its own baseline.
- the T1 cache-hit share per model (`scripts\analyze-t1-cache.py`), because cache
  reuse changes T1's timing

**Base-model check.** Compare `models-qwen3-4b-instruct` with the campaign's
`T1-sequential-fifo-p1-c1` and `T1-masterWorker-fifo-p16-c4`:

- **Output tokens per run must match (about 3,780).** This is the direct test that
  `--think false` changed nothing for the base model: any reasoning would add tokens.
- **Makespan should match up to the 8-bit cache's cost**, about 4% per stream (phase 7),
  once T1 runs are compared within the same cache stratum. A larger gap needs
  explaining before the model comparison is reported.

### Wording for the report

Use this paragraph, or one close to it, where the report describes the model comparison:

> All generation settings were held fixed across the campaign: context, maximum
> output tokens, temperature, the JSON schema and the system prompt. The model used
> (`qwen3:4b-instruct`, the instruct-only Qwen3 release) has no reasoning mode, so
> reasoning did not need to be controlled. The model comparison introduces models that
> reason by default. To keep the task identical (read the prompt, write the JSON
> answer), reasoning was explicitly disabled for every model in that experiment,
> including the base model.

Add the server setting and the base-model check alongside it:

> The model comparison runs both models on the same server setup: 4 slots, context
> 8192, and an 8-bit KV cache. The cache setting is needed for the 8B model to fit in
> 10 GB of VRAM. The base model is re-measured under this setup. Its output token
> counts match the campaign's, so disabling reasoning had no measurable effect, and the
> campaign results stand unchanged next to the model comparison.

Only use the second paragraph's last sentence if the base-model check passes.

### 5. Return to the normal setup

As in phase 7, step 5. Any `bench-env -Apply` without `-OllamaKvCacheType` clears the
8-bit cache settings:

```powershell
.\scripts\bench-env.ps1 -Apply -OllamaParallel 4
```

## Troubleshooting

| Symptom | What to do |
| --- | --- |
| `Ollama is not reachable` | Start Ollama (or rerun `bench-env.ps1 -Apply`), then start or resume again. |
| `model is not resident after warm-up` | VRAM is taken by something else: check `nvidia-smi` and `bench-env.ps1 -Mode Check`. |
| Many `runner status timeout` | The run exceeded `--run-timeout` (default 30 min). Look at that run's `console.log`. |
| `Ollama version changed` on resume | Ollama auto-updated. Results across versions aren't comparable; resume with `--allow-backend-change` only if you accept that, and it is recorded. |
| `model digest changed` | The model was re-pulled. Start a new campaign. |
| `dataset fingerprint changed` / `cost profile changed` | Something edited the inputs. Restore them from git and resume. |
| `runs.csv` looks wrong or was deleted | Rebuild it from the per-run folders: `python scripts\run-benchmarks.py --export-only output\benchmarks\<id>` |
| Something you need was closed by `bench-env` | `.\scripts\bench-env.ps1 -Mode Restore -Apply`, or reboot. |
