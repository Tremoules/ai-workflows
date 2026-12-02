# Report data

Copies of the derived benchmark files that the report's figures and tables use. The
full run output (traces, per-run results, 6.9 GB) stays in `ai_workflows/output/benchmarks/`
and is not versioned. Paths below are relative to `ai_workflows/`.

Regenerate every figure and table from these files alone:

```
python scripts/make_report_assets.py    # from reports/final_report, with pandas, numpy, matplotlib
latexmk -pdf main.tex
```

| File here | Source | What it is |
| --- | --- | --- |
| `campaign/runs.csv` | `output/benchmarks/campaign-large-q4/runs.csv` | Main campaign, 25–27 Nov 2026: 98 configurations × 30 rounds, 2,940 runs, one row per run |
| `campaign/campaign.json` | `output/benchmarks/campaign-large-q4/campaign.json` | Campaign settings (matrix, seeds, backend, generation settings) |
| `campaign/summary.csv` | `output/benchmarks/campaign-large-q4/analysis/summary.csv` | Per-configuration medians and IQRs (`scripts/analyze-benchmarks.py`) |
| `campaign/comparisons.csv` | `output/benchmarks/campaign-large-q4/analysis/comparisons.csv` | Paired-round bootstrap comparisons (`scripts/analyze-benchmarks.py`) |
| `campaign/t1-cache-comparisons.csv`, `t1-cache-summary.csv` | `output/benchmarks/campaign-large-q4/analysis/` | T1 comparisons within prompt-cache strata (`scripts/analyze-t1-cache.py`) |
| `campaign/gpu.csv` | `output/benchmarks/campaign-large-q4-gpu.csv` | GPU telemetry during the campaign |
| `pilot/runs.csv`, `pilot/gpu.csv` | `output/benchmarks/pilot-large-r10/runs.csv`, `pilot-large-r10-gpu.csv` | RTX 3080 pilot with c = 1, 2, 4 (evidence for dropping c = 2) |
| `capacity/capacity-t{1,2}-q8-runs.csv` | `output/benchmarks/capacity-t{1,2}-q8/runs.csv` | Capacity experiment, 27 Nov 2026: 8 slots, 8-bit KV cache, c = 4 and c = 8 |
| `capacity/capacity-t{1,2}-q8-gpu.csv` | `output/benchmarks/capacity-t{1,2}-q8-gpu.csv` | GPU telemetry for the capacity runs |
| `models/qwen3-4b-instruct-runs.csv`, `qwen3-8b-runs.csv` | `output/benchmarks/models-qwen3-4b-instruct/runs.csv`, `models-qwen3-8b/runs.csv` | Model comparison, 2 Dec 2026: T1 sequential and pool·FIFO·p16·c4, 30 rounds per model |
| `models/gpu.csv` | `output/benchmarks/model-comparisons.csv` | GPU telemetry for the model comparison |
| `models/qwen3-1.7b-diagnostic-results.json` | `output/benchmarks/models-qwen3-1.7b/diagnostic-context16384/run-2300208531/results.json` | Diagnostic run showing the 1.7B model's misclassification |
| `models/expected_assignments.json` | `data/examples/document-analysis-large/expected_assignments.json` | Correct topic for each document |

Ratios in `comparisons.csv` are median(reference) / median(candidate); above 1 means the
candidate is faster. See `ai_workflows/docs/campaign-results.md` for the interpretation.
