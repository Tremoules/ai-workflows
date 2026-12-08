#!/usr/bin/env python3
"""Build the final report's figures and tables from the data in ../data only.

Run from the final_report folder (or anywhere) with a Python that has pandas, numpy and
matplotlib, for example the project's venv:

    ..\\..\\ai_workflows\\.venv\\Scripts\\python scripts\\make_report_assets.py

Outputs: figures/combined/side_by_side/ and figures/combined/stacked/ (each report figure in
both layouts, as PDF and 300 dpi PNG; main.tex picks one per figure), tables/*.tex (table
bodies plus macros in tables/numbers.tex) and tables/statistical-tests.csv (every rank test
with raw and Holm-adjusted p-values). make_slide_figures.py reuses the draw_* panel functions
here to write one panel per file, slide-sized, to figures/separate/.
Every number quoted in main.tex that is not hand-written comes from tables/numbers.tex.

Ratios follow the campaign analyzer (ai_workflows/scripts/analyze-benchmarks.py):
median(reference) / median(candidate) over paired rounds, with a percentile bootstrap
that resamples whole rounds. Comparisons across separate campaigns cannot be paired and
resample runs within each campaign instead.
"""
from __future__ import annotations

import math
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DATA, FIGURES, TABLES = ROOT / "data", ROOT / "figures", ROOT / "tables"
BOOT, SEED = 10000, 42
MAKESPAN = "global_workflow_makespan_ns"
CACHE = "ollama_cached_prompt_tokens_per_prompt_token"
EXECUTORS = ["masterWorker", "forkJoin", "mapReducer"]
NAMES = {"masterWorker": "Persistent pool", "forkJoin": "Fixed fork--join", "mapReducer": "MapReduce",
         "sequential": "Sequential"}
SHORT = {"masterWorker": "Pool", "forkJoin": "Fork--join", "mapReducer": "MapReduce"}
COLORS = {"masterWorker": "#2a6fdb", "forkJoin": "#e0622a", "mapReducer": "#1a9e6e"}
WORKERS = [4, 7, 8, 16]
macros: dict[str, str] = {}


# ------------------------------------------------------------------ statistics

def paired_ratio(reference: pd.Series, candidate: pd.Series, seed: int = SEED) -> dict:
    """median(reference)/median(candidate) over rounds present in both; whole-round bootstrap.

    Same procedure as paired_ratio in ai_workflows/scripts/analyze-benchmarks.py.
    """
    joined = pd.concat({"a": reference, "b": candidate}, axis=1).dropna()
    a, b = joined["a"].to_numpy(float), joined["b"].to_numpy(float)
    rng = np.random.default_rng(seed)
    index = rng.integers(0, len(a), size=(BOOT, len(a)))
    samples = np.median(a[index], axis=1) / np.median(b[index], axis=1)
    low, high = np.percentile(samples, [2.5, 97.5])
    return {"ratio": float(np.median(a) / np.median(b)), "low": float(low), "high": float(high), "n": len(a)}


def unpaired_ratio(a: np.ndarray, b: np.ndarray, seed: int = SEED) -> dict:
    """median(a)/median(b) for separate campaigns; resamples runs within each."""
    rng = np.random.default_rng(seed)
    sa = np.median(a[rng.integers(0, len(a), (BOOT, len(a)))], axis=1)
    sb = np.median(b[rng.integers(0, len(b), (BOOT, len(b)))], axis=1)
    low, high = np.percentile(sa / sb, [2.5, 97.5])
    return {"ratio": float(np.median(a) / np.median(b)), "low": float(low), "high": float(high)}


def seconds(df: pd.DataFrame, config_id: str) -> pd.Series:
    rows = df[(df.config_id == config_id) & df.usable.astype(bool)]
    return rows.drop_duplicates("round").set_index("round")[MAKESPAN] / 1e9


def cid(topology, executor, policy, workers, limit):
    return f"{topology}-{executor}-{policy}-p{workers}-c{limit}"


def seq_id(topology):
    return f"{topology}-sequential-fifo-p1-c1"


def macro(name: str, value: str) -> str:
    name = name.replace("T1", "TOne").replace("T2", "TTwo")  # LaTeX macro names cannot hold digits
    assert name.isalpha(), name
    macros[name] = value
    return value


def f2(x):
    return f"{x:.2f}"


def ci(r):
    return f"[{r['low']:.2f}, {r['high']:.2f}]"


# ------------------------------------------------------------------ loading

def load_runs(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    df["s"] = df[MAKESPAN] / 1e9
    df["hit"] = df[CACHE] >= 0.5
    return df


def setup_style():
    plt.rcParams.update({
        "font.size": 7, "axes.titlesize": 7, "axes.labelsize": 7, "xtick.labelsize": 6.5,
        "ytick.labelsize": 6.5, "legend.fontsize": 6, "axes.spines.top": False,
        "axes.spines.right": False, "axes.grid": True, "grid.color": "#e5e5e5", "grid.linewidth": 0.5,
        "pdf.fonttype": 42, "font.family": "DejaVu Sans", "lines.linewidth": 1.0,
    })


# ------------------------------------------------------------------ campaign: limits and speedup

def speedups(camp: pd.DataFrame, t1cache: pd.DataFrame) -> pd.DataFrame:
    """Speedup vs sequential per concurrent config.

    T1 uses the cache-stratified estimate (geometric mean of hit and miss ratios) because
    T1's prompt-cache coin flip dominates paired ratios; T2 uses paired rounds.
    """
    rows = []
    vs = t1cache[t1cache.comparison == "vs_sequential"].set_index("a")
    for topology in ("T1", "T2"):
        seq = seconds(camp, seq_id(topology))
        for executor in EXECUTORS:
            for policy in ("fifo", "criticalPath"):
                for workers in WORKERS:
                    for limit in (1, 4):
                        c = cid(topology, executor, policy, workers, limit)
                        if topology == "T1":
                            r = vs.loc[c]
                            point, low, high = 1 / r.ratio, 1 / r.ci_high, 1 / r.ci_low
                        else:
                            p = paired_ratio(seq, seconds(camp, c))
                            point, low, high = p["ratio"], p["low"], p["high"]
                        rows.append(dict(topology=topology, executor=executor, policy=policy, workers=workers,
                                         limit=limit, speedup=point, low=low, high=high,
                                         median=seconds(camp, c).median()))
    return pd.DataFrame(rows)




def table_speedup(sp: pd.DataFrame, camp: pd.DataFrame):
    lines = []
    for topology in ("T1", "T2"):
        seq_med = seconds(camp, seq_id(topology)).median()
        for limit in (1, 4):
            cells = []
            for executor in EXECUTORS:
                v = sp[(sp.topology == topology) & (sp.limit == limit) & (sp.executor == executor)]
                cells.append(f"{v.speedup.median():.2f} ({v.speedup.min():.2f}--{v.speedup.max():.2f})")
            med = sp[(sp.topology == topology) & (sp.limit == limit)]["median"]
            lines.append(f"{topology} & {limit} & {med.min():.1f}--{med.max():.1f} & " + " & ".join(cells) + r" \\")
        macro(f"seq{topology}", f"{seq_med:.1f}")
    (TABLES / "speedup.tex").write_text("\n".join(lines) + "\n", encoding="utf-8")
    # c4 vs c1 per topology, from the analyzer's paired comparisons
    return lines


def limit_macros(comp: pd.DataFrame, t1cache: pd.DataFrame):
    for topology in ("T1", "T2"):
        rows = comp[(comp.comparison == "inference_limit") & (comp.topology == topology)]
        macro(f"limitMed{topology}", f2(rows.ratio.median()))
        macro(f"limitSig{topology}", f"{int(rows.ci_excludes_1.sum())}/{len(rows)}")
    rows = t1cache[t1cache.comparison == "inference_limit"]
    macro("limitStratTOne", f"{(1 / rows.ratio).min():.2f}--{(1 / rows.ratio).max():.2f}")


# ------------------------------------------------------------------ executors

def executor_table(comp: pd.DataFrame, t1cache: pd.DataFrame):
    """Percent makespan reduction of the first executor vs the second, at c=4."""
    pairs = [("masterWorker", "forkJoin"), ("masterWorker", "mapReducer"), ("forkJoin", "mapReducer")]
    lines = []
    for a, b in pairs:
        # T2: analyzer comparisons, label "a vs b", ratio = median(a)/median(b)
        t2 = comp[(comp.comparison == "executor") & (comp.topology == "T2") & (comp.inference_limit == "4")
                  & (comp.label == f"{a} vs {b}")]
        t2_pct = (1 - t2.ratio) * 100
        t2_sig = int(t2.ci_excludes_1.sum())
        # T1 paired (same source) and stratified (t1cache: ratio = median(x)/median(y) with x,y sorted names)
        t1 = comp[(comp.comparison == "executor") & (comp.topology == "T1") & (comp.inference_limit == "4")
                  & (comp.label == f"{a} vs {b}")]
        t1_sig = int(t1.ci_excludes_1.sum())
        strat = t1cache[(t1cache.comparison == "executor") & (t1cache.inference_limit == 4)].copy()
        strat["x"] = strat.a.str.split("-").str[1]
        strat["y"] = strat.b.str.split("-").str[1]
        s = strat[((strat.x == a) & (strat.y == b)) | ((strat.x == b) & (strat.y == a))].copy()
        # express as median(a)/median(b)
        s["r"] = np.where(s.x == a, s.ratio, 1 / s.ratio)
        s_pct = (1 - s.r) * 100
        s_sig = int(s.significant.sum())
        lines.append(f"{SHORT[a]} vs {SHORT[b]} & {t2_pct.median():+.1f}\\% & {t2_sig}/8 & "
                     f"{t1_sig}/8 & {s_pct.median():+.1f}\\% & {s_sig}/8 \\\\")
        key = {"masterWorker": "Pool", "forkJoin": "Fj", "mapReducer": "Mr"}
        macro(f"exeTTwo{key[a]}{key[b]}", f"{t2_pct.median():.1f}")
        macro(f"exeTOne{key[a]}{key[b]}", f"{s_pct.median():.1f}")
    c1 = comp[(comp.comparison == "executor") & (comp.inference_limit == "1") & (comp.topology == "T2")]
    macro("exeCOneRange", f"{c1.ratio.min():.2f}--{c1.ratio.max():.2f}")


def policy_worker_macros(comp: pd.DataFrame):
    pol = comp[comp.comparison == "policy"]
    macro("polSig", f"{int(pol.ci_excludes_1.sum())}/{len(pol)}")
    macro("polRange", f"{pol.ratio.min():.3f}--{pol.ratio.max():.3f}")
    for topology in ("T1", "T2"):
        w = comp[(comp.comparison == "workers") & (comp.topology == topology)]
        macro(f"wrkSig{topology}", f"{int(w.ci_excludes_1.sum())}/{len(w)}")
    topo = comp[comp.comparison == "topology"]
    for limit in (1, 4):
        r = topo[topo.inference_limit == str(limit)].ratio
        macro(f"topoC{'One' if limit == 1 else 'Four'}", f"{r.median():.2f}")


# ------------------------------------------------------------------ CPU view



def cpu_macros(camp: pd.DataFrame):
    """Workers effect on CPU tasks: p16 vs p4, ranges across executor/policy/topology/limit."""
    peak, active, wsum = [], [], []
    for topology in ("T1", "T2"):
        for executor in EXECUTORS:
            for policy in ("fifo", "criticalPath"):
                for limit in (4,):
                    a = camp[camp.config_id == cid(topology, executor, policy, 4, limit)]
                    b = camp[camp.config_id == cid(topology, executor, policy, 16, limit)]
                    peak.append(b.cpu_peak_concurrent_tasks.median() / a.cpu_peak_concurrent_tasks.median())
                    active.append(a.cpu_task_run_active_wall_ns.median() / b.cpu_task_run_active_wall_ns.median())
                    wsum.append(b.cpu_task_run_wall_sum_ns.median() / a.cpu_task_run_wall_sum_ns.median())
    macro("cpuPeak", f"{min(peak):.1f}--{max(peak):.0f}")
    macro("cpuActive", f"{min(active):.1f}--{max(active):.1f}")
    macro("cpuSum", f"{min(wsum):.1f}--{max(wsum):.1f}")
    cpu_sum = camp[camp.executor != "sequential"].cpu_task_run_wall_sum_ns / 1e6
    macro("cpuTotalMs", f"{cpu_sum.quantile(0.05):.0f}--{cpu_sum.quantile(0.95):.0f}")
    # per-configuration medians of summed CPU task time and its share of makespan
    per = camp.assign(ms=camp.cpu_task_run_wall_sum_ns / 1e6,
                      share=camp.cpu_task_run_wall_sum_ns / camp[MAKESPAN] * 100).groupby("config_id")
    ms, share = per.ms.median(), per.share.median()
    macro("cpuMs", f"{np.floor(ms.min()):.0f}--{np.ceil(ms.max()):.0f}")
    macro("cpuShare", f"{share.min():.3f}--{share.max():.2f}")


# ------------------------------------------------------------------ T1 cache



def cache_macros(camp: pd.DataFrame):
    t1 = camp[camp.topology == "T1"]
    macro("cacheMissShare", f"{(~t1.hit).mean() * 100:.0f}")
    for limit, name in ((1, "One"), (4, "Four")):
        sub = t1[t1.inference_limit == limit]
        hit, miss = sub[sub.hit].s.median(), sub[~sub.hit].s.median()
        macro(f"cacheHitC{name}", f"{hit:.1f}")
        macro(f"cacheMissC{name}", f"{miss:.1f}")
        macro(f"cachePenC{name}", f"{(miss / hit - 1) * 100:.0f}")
    t2 = camp[camp.topology == "T2"][CACHE]
    macro("cacheTTwo", f"{t2.min():.2f}--{t2.max():.2f}")


# ------------------------------------------------------------------ capacity

def capacity_table(camp: pd.DataFrame):
    lines = []
    for topology, config in (("T1", "masterWorker-fifo-p16"), ("T2", "masterWorker-criticalPath-p16")):
        cap = load_runs(DATA / "capacity" / f"capacity-{topology.lower()}-q8-runs.csv")
        a = camp[camp.config_id == f"{topology}-{config}-c4"]
        if topology == "T1":
            a = a[a.hit]  # every capacity T1 run was a cache hit
        b = cap[cap.config_id == f"{topology}-{config}-c8"]
        r = unpaired_ratio(a.s.to_numpy(), b.s.to_numpy())
        thr_a = (a.ollama_backend_output_tokens / a.s).median()
        thr_b = (b.ollama_backend_output_tokens / b.s).median()
        p95a = a.ollama_http_elapsed_p95_ns.median() / 1e9
        p95b = b.ollama_http_elapsed_p95_ns.median() / 1e9
        effect = f"{r['ratio']:.2f}$\\times$ faster" if r["ratio"] > 1 else f"{1 / r['ratio']:.2f}$\\times$ slower"
        lines.append(f"{topology} & {a.s.median():.1f} & {b.s.median():.1f} & {r['ratio']:.2f} {ci(r)} & "
                     f"{thr_a:.0f} / {thr_b:.0f} & {p95a:.1f} / {p95b:.1f} \\\\")
        macro(f"cap{topology}", effect)
        bad = cap[cap.config_id == f"{topology}-{config}-c4"]
        macro(f"capSlow{topology}", f"{bad.s.median():.1f}")
        macro(f"capSlowRange{topology}", f"{bad.s.min():.0f}--{bad.s.max():.0f}")
        macro(f"capCache{topology}", f"{b[CACHE].median():.2f}")
        stream = bad.ollama_backend_output_tokens / (bad.ollama_backend_output_duration_ns / 1e9)
        macro(f"capStream{topology}", f"{stream.median():.0f}")
        seq = cap[cap.config_id == seq_id(topology)].s.median()
        macro(f"capSeq{topology}", f"{seq:.1f}")
    (TABLES / "capacity.tex").write_text("\n".join(lines) + "\n", encoding="utf-8")


# ------------------------------------------------------------------ models

def model_table():
    runs = {m: load_runs(DATA / "models" / f"{m}-runs.csv") for m in ("qwen3-4b-instruct", "qwen3-8b")}
    seq, conc = seq_id("T1"), cid("T1", "masterWorker", "fifo", 16, 4)
    rows = {}
    for m, df in runs.items():
        sp = paired_ratio(seconds(df, seq), seconds(df, conc))
        stream = df.ollama_backend_output_tokens / (df.ollama_backend_output_duration_ns / 1e9)
        thr = df.ollama_backend_output_tokens / df.s
        rows[m] = dict(seq=df[df.config_id == seq].s.median(), conc=df[df.config_id == conc].s.median(), sp=sp,
                       s1=stream[df.config_id == seq].median(), s4=stream[df.config_id == conc].median(),
                       t1=thr[df.config_id == seq].median(), t4=thr[df.config_id == conc].median(),
                       out=df.ollama_backend_output_tokens.median(), acc=df.assignment_accuracy.mean())
    # speedup ratio 8B/4B: bootstrap rounds within each campaign independently
    boots = {}
    for i, (m, df) in enumerate(runs.items()):
        a, b = seconds(df, seq), seconds(df, conc)
        j = pd.concat({"a": a, "b": b}, axis=1).dropna()
        rng = np.random.default_rng(SEED + i)
        idx = rng.integers(0, len(j), (BOOT, len(j)))
        boots[m] = np.median(j.a.to_numpy()[idx], 1) / np.median(j.b.to_numpy()[idx], 1)
    rr = boots["qwen3-8b"] / boots["qwen3-4b-instruct"]
    ratio = rows["qwen3-8b"]["sp"]["ratio"] / rows["qwen3-4b-instruct"]["sp"]["ratio"]
    macro("modSpRatio", f"{ratio:.2f} [{np.percentile(rr, 2.5):.2f}, {np.percentile(rr, 97.5):.2f}]")
    x8, x4 = runs["qwen3-8b"], runs["qwen3-4b-instruct"]
    for name, c8, c4 in (("Seq", seq, seq), ("Conc", conc, conc), ("Cross", conc, seq)):
        r = unpaired_ratio(x8[x8.config_id == c8].s.to_numpy(), x4[x4.config_id == c4].s.to_numpy())
        macro(f"mod{name}", f"{r['ratio']:.2f} {ci(r)}")
    a, b = rows["qwen3-4b-instruct"], rows["qwen3-8b"]
    body = [
        f"Sequential makespan (s) & {a['seq']:.1f} & {b['seq']:.1f} \\\\",
        f"Pool, $p{{=}}16$, $c{{=}}4$ (s) & {a['conc']:.1f} & {b['conc']:.1f} \\\\",
        f"\\textbf{{Speedup}} [95\\% CI] & \\textbf{{{a['sp']['ratio']:.2f}}} {ci(a['sp'])} & "
        f"\\textbf{{{b['sp']['ratio']:.2f}}} {ci(b['sp'])} \\\\",
        f"Tokens/s per stream, $c{{=}}1{{\\to}}4$ & {a['s1']:.0f} $\\to$ {a['s4']:.0f} & {b['s1']:.0f} $\\to$ {b['s4']:.0f} \\\\",
        f"Workflow tokens/s, $c{{=}}1{{\\to}}4$ & {a['t1']:.0f} $\\to$ {a['t4']:.0f} & {b['t1']:.0f} $\\to$ {b['t4']:.0f} \\\\",
        f"Output tokens per run & {a['out']:,.0f} & {b['out']:,.0f} \\\\",
        f"Classification accuracy & {a['acc'] * 100:.0f}\\% & {b['acc'] * 100:.0f}\\% \\\\",
    ]
    (TABLES / "models.tex").write_text("\n".join(body) + "\n", encoding="utf-8")
    macro("modStreamKeepFour", f"{a['s4'] / a['s1'] * 100:.0f}")
    macro("modStreamKeepEight", f"{b['s4'] / b['s1'] * 100:.0f}")
    # extra seconds per run for choosing the 8B, sequentially and at c=4
    extra_seq, extra_conc = b["seq"] - a["seq"], b["conc"] - a["conc"]
    macro("modExtraSeq", f"{extra_seq:.1f}")
    macro("modExtraConc", f"{extra_conc:.1f}")
    macro("modExtraCut", f"{(1 - extra_conc / extra_seq) * 100:.0f}")
    # 1.7B diagnostic classification
    import json
    key = {x["document_id"]: x["topic_id"] for x in
           json.loads((DATA / "models" / "expected_assignments.json").read_text())["assignments"]}
    got = {x["document_id"]: x["topic_id"] for x in
           json.loads((DATA / "models" / "qwen3-1.7b-diagnostic-results.json").read_text())["classification"]["assignments"]}
    correct = sum(got[d] == key[d] for d in key)
    top = pd.Series(list(got.values())).value_counts()
    macro("smallCorrect", f"{correct}")
    macro("smallTop", f"{top.iloc[0]}")


# ------------------------------------------------------------------ pilot c=2

def pilot_macros():
    p = load_runs(DATA / "pilot" / "runs.csv")
    conc = p[p.executor != "sequential"]
    for topology in ("T1", "T2"):
        for limit in (1, 2, 4):
            s = conc[(conc.topology == topology) & (conc.inference_limit == limit)].s
            name = {1: "One", 2: "Two", 4: "Four"}[limit]
            macro(f"pil{topology}C{name}", f"{s.median():.1f}")
            macro(f"pil{topology}C{name}Spread", f"{s.quantile(0.05):.1f}--{s.quantile(0.95):.1f}")


# ------------------------------------------------------------------ non-parametric tests
# Implemented here (no scipy) so the report builds from pandas/numpy/matplotlib alone.
# Normal approximation for Mann-Whitney U and chi-square for Kruskal-Wallis, both with tie
# correction; adequate at 15-30 runs per group.

def _ranks(values: np.ndarray) -> np.ndarray:
    return pd.Series(values).rank(method="average").to_numpy()


def _tie_term(values: np.ndarray) -> float:
    _, counts = np.unique(values, return_counts=True)
    return float(np.sum(counts ** 3 - counts))


def mann_whitney_test(x: np.ndarray, y: np.ndarray) -> tuple[float, float]:
    """(U of x, two-sided p) of the Mann-Whitney U test: normal approximation with tie and
    continuity correction, as scipy.stats.mannwhitneyu(method="asymptotic")."""
    n1, n2 = len(x), len(y)
    both = np.concatenate([x, y])
    u = _ranks(both)[:n1].sum() - n1 * (n1 + 1) / 2
    n = n1 + n2
    sigma = np.sqrt(n1 * n2 / 12 * ((n + 1) - _tie_term(both) / (n * (n - 1))))
    z = (abs(u - n1 * n2 / 2) - 0.5) / sigma
    return float(u), float(math.erfc(max(z, 0) / math.sqrt(2)))


def mann_whitney(x: np.ndarray, y: np.ndarray) -> float:
    """Two-sided p-value of the Mann-Whitney U test (normal approximation)."""
    return mann_whitney_test(x, y)[1]


def cliffs_delta(x: np.ndarray, y: np.ndarray) -> float:
    """P(y > x) - P(y < x): positive when x tends to be smaller (faster) than y."""
    diff = np.sign(y[None, :] - x[:, None])
    return float(diff.mean())


def chi2_sf(x: float, df: int) -> float:
    """Survival function of the chi-square distribution for small integer df."""
    if df == 1:
        return math.erfc(math.sqrt(x / 2))
    if df == 2:
        return math.exp(-x / 2)
    if df == 3:
        return math.erfc(math.sqrt(x / 2)) + math.sqrt(2 * x / math.pi) * math.exp(-x / 2)
    raise ValueError(df)


def kruskal_wallis_test(groups: list[np.ndarray]) -> tuple[float, float]:
    """(H, p) of the Kruskal-Wallis test with tie correction (chi-square approximation)."""
    both = np.concatenate(groups)
    n = len(both)
    ranks = _ranks(both)
    h, start = 0.0, 0
    for g in groups:
        r = ranks[start:start + len(g)]
        h += r.sum() ** 2 / len(g)
        start += len(g)
    h = 12 / (n * (n + 1)) * h - 3 * (n + 1)
    h /= 1 - _tie_term(both) / (n ** 3 - n)
    return float(h), chi2_sf(h, len(groups) - 1)


def kruskal_wallis(groups: list[np.ndarray]) -> float:
    return kruskal_wallis_test(groups)[1]


def holm(pvalues) -> np.ndarray:
    """Holm-Bonferroni adjusted p-values."""
    p = np.asarray(pvalues, float)
    order = np.argsort(p)
    adjusted = np.empty_like(p)
    running = 0.0
    for i, idx in enumerate(order):
        running = max(running, (len(p) - i) * p[idx])
        adjusted[idx] = min(running, 1.0)
    return adjusted


def runs_of(camp, config, hits_only=False) -> np.ndarray:
    rows = camp[camp.config_id == config]
    if hits_only:
        rows = rows[rows.hit]
    return rows.s.to_numpy()


def fmt_p(p: float) -> str:
    """p-value for the text: two significant digits, powers of ten below 0.001."""
    if p >= 0.001:
        return f"{p:#.2g}"
    mantissa, exponent = f"{p:.1e}".split("e")
    return f"{mantissa}{{\\times}}10^{{{int(exponent)}}}"


def mwu_record(family, comparison, topology, x, y, a, b, hits, **where) -> dict:
    u, p = mann_whitney_test(x, y)
    return dict(family=family, test="Mann-Whitney U (two-sided, normal approximation)",
                comparison=comparison, topology=topology, **where, a=a, b=b,
                runs="T1 cache hits" if hits else "all", n=f"{len(x)}/{len(y)}",
                statistic_name="U", statistic=u, p_raw=p, cliffs_delta=cliffs_delta(x, y))


def finish_family(rows: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    df["family_size"] = len(df)
    df["p_holm"] = holm(df.p_raw)
    df["significant_holm"] = df.p_holm < 0.05
    return df


def statistical_tests(camp: pd.DataFrame, comp: pd.DataFrame, t1cache: pd.DataFrame):
    """Rank tests behind the report: executor table, macros for limit, executors, policy and
    workers, and every test with raw and Holm-adjusted p in tables/statistical-tests.csv.

    Holm families: c=4 vs c=1 (48 cells); executors at c=4 (24 cells per topology);
    FIFO vs critical path (48 cells); Kruskal-Wallis over p in {4,7,8,16} (24 groups), with
    six pairwise follow-ups Holm-corrected within each group the omnibus test flags.
    T1 tests between executors, policies and worker counts use cache-hit runs only (about 15
    per configuration), because a cache miss is independent of the configuration and would
    otherwise dominate the rank test.
    """
    pairs = [("masterWorker", "forkJoin"), ("masterWorker", "mapReducer"), ("forkJoin", "mapReducer")]
    cells = [(pol, w) for pol in ("fifo", "criticalPath") for w in WORKERS]
    families = []

    # client limit: c=4 vs c=1 per cell, all runs
    rows = []
    for topology in ("T1", "T2"):
        for executor in EXECUTORS:
            for policy in ("fifo", "criticalPath"):
                for w in WORKERS:
                    a, b = cid(topology, executor, policy, w, 4), cid(topology, executor, policy, w, 1)
                    rows.append(mwu_record("limit", "c=4 vs c=1", topology, runs_of(camp, a), runs_of(camp, b),
                                           a, b, False, executor=executor, policy=policy, workers=w,
                                           inference_limit="4 vs 1"))
    lim = finish_family(rows)
    families.append(lim)
    macro("limMwuSig", f"{int(lim.significant_holm.sum())}/{len(lim)}")
    macro("limDeltaMin", f"{lim.cliffs_delta.min():.2f}")
    macro("limPRaw", fmt_p(lim.p_raw.max()))
    macro("limPHolm", fmt_p(lim.p_holm.max()))

    # executors at c=4: one family of 24 tests per topology
    results = {}
    for topology in ("T1", "T2"):
        hits = topology == "T1"
        rows = []
        for ea, eb in pairs:
            for pol, w in cells:
                a, b = cid(topology, ea, pol, w, 4), cid(topology, eb, pol, w, 4)
                rows.append(mwu_record(f"executors {topology}", f"{ea} vs {eb}", topology,
                                       runs_of(camp, a, hits), runs_of(camp, b, hits), a, b, hits,
                                       executor=f"{ea} vs {eb}", policy=pol, workers=w, inference_limit="4"))
        df = finish_family(rows)
        df["pair"] = [(ea, eb) for ea, eb in pairs for _ in cells]
        results[topology] = df
        families.append(df.drop(columns="pair"))
    lines = []
    old = executor_effects(comp, t1cache)
    for a, b in pairs:
        t2 = results["T2"][results["T2"].pair == (a, b)]
        t1 = results["T1"][results["T1"].pair == (a, b)]
        e = old[(a, b)]
        lines.append(f"{SHORT[a]} vs {SHORT[b]} & {e['t2']:+.1f}\\% & {t2.cliffs_delta.median():+.2f} & "
                     f"{e['t2sig']}/8 & {int(t2.significant_holm.sum())}/8 & "
                     f"{e['t1']:+.1f}\\% & {t1.cliffs_delta.median():+.2f} & {e['t1sig']}/8 & "
                     f"{int(t1.significant_holm.sum())}/8 \\\\")
    (TABLES / "executors.tex").write_text("\n".join(lines) + "\n", encoding="utf-8")
    pool = pd.concat([results[t][results[t].pair != ("forkJoin", "mapReducer")] for t in ("T1", "T2")])
    macro("deltaPoolRange", f"{pool.cliffs_delta.median():.2f}")
    key = {"masterWorker": "Pool", "forkJoin": "Fj", "mapReducer": "Mr"}
    for topology in ("T1", "T2"):
        for a, b in pairs[:2]:
            g = results[topology][results[topology].pair == (a, b)]
            sig, rest = g[g.significant_holm], g[~g.significant_holm]
            name = f"exeP{topology}{key[a]}{key[b]}"
            macro(name + "Max", fmt_p(sig.p_holm.max()) if len(sig) else "--")
            macro(name + "Min", fmt_p(sig.p_holm.min()) if len(sig) else "--")
            macro(name + "Rest", fmt_p(rest.p_holm.min()) if len(rest) else "--")
    t1_rest = results["T1"][(results["T1"].pair != ("forkJoin", "mapReducer")) & ~results["T1"].significant_holm]
    macro("exePTOneRestMin", fmt_p(t1_rest.p_holm.min()))

    # policy: FIFO vs critical path, 48 cells, one family
    rows = []
    for topology in ("T1", "T2"):
        hits = topology == "T1"
        for executor in EXECUTORS:
            for w in WORKERS:
                for limit in (1, 4):
                    a, b = cid(topology, executor, "fifo", w, limit), cid(topology, executor, "criticalPath", w, limit)
                    rows.append(mwu_record("policy", "fifo vs criticalPath", topology, runs_of(camp, a, hits),
                                           runs_of(camp, b, hits), a, b, hits, executor=executor,
                                           policy="fifo vs criticalPath", workers=w, inference_limit=str(limit)))
    pol = finish_family(rows)
    families.append(pol)
    macro("polMwuSig", f"{int(pol.significant_holm.sum())}/{len(pol)}")
    macro("polDelta", f"{pol.cliffs_delta.abs().median():.2f}")
    macro("polPHolmMin", fmt_p(pol.p_holm.min()))
    macro("polRawSig", f"{int((pol.p_raw < 0.05).sum())}")
    macro("polPRawMin", fmt_p(pol.p_raw.min()))

    # workers: Kruskal-Wallis across p in {4,7,8,16} per (topology, executor, policy, limit), then
    # Holm-corrected pairwise follow-ups only inside groups the omnibus test flags
    rows, data = [], []
    for topology in ("T1", "T2"):
        hits = topology == "T1"
        for executor in EXECUTORS:
            for policy in ("fifo", "criticalPath"):
                for limit in (1, 4):
                    groups = [runs_of(camp, cid(topology, executor, policy, w, limit), hits) for w in WORKERS]
                    h, p = kruskal_wallis_test(groups)
                    data.append(groups)
                    rows.append(dict(family="workers (Kruskal-Wallis)", test="Kruskal-Wallis (chi-square approximation)",
                                     comparison="p in {4,7,8,16}", topology=topology, executor=executor,
                                     policy=policy, workers="4/7/8/16", inference_limit=str(limit),
                                     a=f"{topology}-{executor}-{policy}-p*-c{limit}", b="",
                                     runs="T1 cache hits" if hits else "all",
                                     n="/".join(str(len(g)) for g in groups), statistic_name="H", statistic=h,
                                     p_raw=p, cliffs_delta=np.nan))
    kw = finish_family(rows)
    families.append(kw)
    pairwise = []
    for i in np.flatnonzero(kw.significant_holm):
        g = kw.iloc[i]
        follow = []
        for j in range(4):
            for k in range(j + 1, 4):
                follow.append(mwu_record(f"workers pairwise: {g.a}", f"p={WORKERS[j]} vs p={WORKERS[k]}",
                                         g.topology, data[i][j], data[i][k],
                                         cid(g.topology, g.executor, g.policy, WORKERS[j], g.inference_limit),
                                         cid(g.topology, g.executor, g.policy, WORKERS[k], g.inference_limit),
                                         g.topology == "T1", executor=g.executor, policy=g.policy,
                                         workers=f"{WORKERS[j]} vs {WORKERS[k]}", inference_limit=g.inference_limit))
        follow = finish_family(follow)
        families.append(follow)
        pairwise.append(follow)
    for topology in ("T1", "T2"):
        sub = kw[kw.topology == topology]
        macro(f"kwSig{topology}", f"{int(sub.significant_holm.sum())}/{len(sub)}")
    macro("kwPRest", fmt_p(kw[~kw.significant_holm].p_holm.min()))
    flagged = kw[kw.significant_holm]
    pairwise = pd.concat(pairwise) if pairwise else pd.DataFrame(columns=["significant_holm"])
    macro("kwPairSig", f"{int(pairwise.significant_holm.sum())}/{len(pairwise)}")
    if len(flagged) == 1:
        g = flagged.iloc[0]
        macro("kwFlagH", f"{g.statistic:.1f}")
        macro("kwFlagP", fmt_p(g.p_holm))
        sig = pairwise[pairwise.significant_holm].sort_values("p_holm")
        macro("kwPairP", ", ".join(fmt_p(p) for p in sig.p_holm))

    out = pd.concat(families, ignore_index=True)
    columns = ["family", "test", "comparison", "topology", "executor", "policy", "workers", "inference_limit",
               "a", "b", "runs", "n", "statistic_name", "statistic", "p_raw", "family_size", "p_holm",
               "significant_holm", "cliffs_delta"]
    out[columns].to_csv(TABLES / "statistical-tests.csv", index=False, float_format="%.6g")


def repetition_macros(camp: pd.DataFrame):
    """Post-hoc check of the 30 rounds: T2 pool-vs-other executor intervals at c=4 (16 cells)
    recomputed from only the first or only the last ten rounds, against all thirty."""
    rounds = sorted(camp["round"].unique())
    stats = {}
    for label, subset in (("first", rounds[:10]), ("last", rounds[-10:]), ("all", rounds)):
        half, excl = [], 0
        for other in ("forkJoin", "mapReducer"):
            for policy in ("fifo", "criticalPath"):
                for w in WORKERS:
                    ref = seconds(camp, cid("T2", "masterWorker", policy, w, 4))
                    cand = seconds(camp, cid("T2", other, policy, w, 4))
                    res = paired_ratio(ref[ref.index.isin(subset)], cand[cand.index.isin(subset)])
                    half.append((res["high"] - res["low"]) / 2 / res["ratio"] * 100)
                    excl += res["low"] > 1 or res["high"] < 1
        stats[label] = (float(np.median(half)), excl, len(half))
    macro("repHalfAll", f"{stats['all'][0]:.1f}")
    ten = sorted([stats["first"][0], stats["last"][0]])
    macro("repHalfTen", f"{ten[0]:.1f}--{ten[1]:.1f}")
    excl_ten = sorted([stats["first"][1], stats["last"][1]])
    macro("repExclTen", f"{excl_ten[0]}--{excl_ten[1]}")
    macro("repExclAll", f"{stats['all'][1]}/{stats['all'][2]}")


def executor_effects(comp: pd.DataFrame, t1cache: pd.DataFrame) -> dict:
    """Median % reduction and bootstrap-significant counts (T2 paired, T1 within cache strata)."""
    out = {}
    for a, b in [("masterWorker", "forkJoin"), ("masterWorker", "mapReducer"), ("forkJoin", "mapReducer")]:
        t2 = comp[(comp.comparison == "executor") & (comp.topology == "T2") & (comp.inference_limit == "4")
                  & (comp.label == f"{a} vs {b}")]
        strat = t1cache[(t1cache.comparison == "executor") & (t1cache.inference_limit == 4)].copy()
        strat["x"] = strat.a.str.split("-").str[1]
        strat["y"] = strat.b.str.split("-").str[1]
        s = strat[((strat.x == a) & (strat.y == b)) | ((strat.x == b) & (strat.y == a))].copy()
        s["r"] = np.where(s.x == a, s.ratio, 1 / s.ratio)
        out[(a, b)] = dict(t2=((1 - t2.ratio) * 100).median(), t2sig=int(t2.ci_excludes_1.sum()),
                           t1=((1 - s.r) * 100).median(), t1sig=int(s.significant.sum()))
    return out


# ------------------------------------------------------------------ figures
# Every graph is drawn one panel at a time by a draw_* function, so the report's figures
# (figures/combined/, built here) and the slide panels (figures/separate/, built by
# make_slide_figures.py) share one drawing code path. k scales marker sizes, line widths
# and annotation fonts: 1 for the report, larger for slides.

LIGHT = {"masterWorker": "#9dbdf0", "forkJoin": "#f2b394", "mapReducer": "#8fd1b8"}
COMBINED = FIGURES / "combined"
TOPOLOGY_TITLES = {"T1": "T1 (within cache strata)", "T2": "T2 (paired rounds)"}


def draw_scalability(ax, sp: pd.DataFrame, topology: str, k: float = 1.0,
                     left_label: bool = True, right_label: bool = True):
    """Speedup vs workers with 95% CIs, per executor, policy and limit; ideal and efficiency axes."""
    offsets = {"masterWorker": -0.35, "forkJoin": 0.0, "mapReducer": 0.35}
    ax.axhline(4, color="#999999", lw=0.7 * k, ls=":")
    ax.text(16.6, 4.02, "ideal at $c$=4", ha="right", va="bottom", fontsize=5.3 * k, color="#777")
    ax.axhline(1, color="#999999", lw=0.6 * k)
    for executor in EXECUTORS:
        for limit, marker in ((4, "o"), (1, "s")):
            for policy, ls in (("fifo", "-"), ("criticalPath", "--")):
                v = sp[(sp.topology == topology) & (sp.executor == executor) & (sp.limit == limit)
                       & (sp.policy == policy)].sort_values("workers")
                x = v.workers + offsets[executor] + (0.12 if policy == "criticalPath" else -0.12)
                ax.errorbar(x, v.speedup, yerr=[v.speedup - v.low, v.high - v.speedup], fmt=marker + ls,
                            ms=2.4 * k, lw=0.7 * k, elinewidth=0.5 * k, capsize=0, color=COLORS[executor],
                            alpha=1 if limit == 4 else 0.6,
                            label=f"{SHORT[executor].replace('--', chr(8211))} {'FIFO' if policy == 'fifo' else 'CP'}"
                            if limit == 4 else None)
    ax.set_xticks(WORKERS)
    ax.set_xlim(2.8, 17)
    ax.set_ylim(0, 4.4)
    ax.set_title(TOPOLOGY_TITLES[topology])
    ax.set_xlabel("workers $p$")
    if left_label:
        ax.set_ylabel("speedup vs sequential")
    right = ax.twinx()
    right.set_ylim(0, 4.4 / 4)
    if right_label:
        right.set_ylabel("efficiency $S/c$ at $c$=4")
    right.grid(False)
    right.spines["right"].set_visible(True)
    ax.text(9.5, 2.35, "$c$ = 4", fontsize=6 * k, ha="center")
    ax.text(9.5, 1.12, "$c$ = 1", fontsize=6 * k, ha="center")


def draw_violins(ax, camp: pd.DataFrame, topology: str, k: float = 1.0, xlabels: bool = True):
    """Makespan distributions: sequential and each executor at c=1 and c=4 (all p, both policies)."""
    t = camp[camp.topology == topology]
    groups = [("Seq.", t[t.executor == "sequential"].s, "#888888")]
    for limit in (1, 4):
        for executor in EXECUTORS:
            groups.append(({"masterWorker": "Pool", "forkJoin": "Fork-\njoin",
                            "mapReducer": "Map-\nReduce"}[executor],
                           t[(t.executor == executor) & (t.inference_limit == limit)].s,
                           LIGHT[executor] if limit == 1 else COLORS[executor]))
    parts = ax.violinplot([g[1] for g in groups], showextrema=False, widths=0.8, points=200)
    for body, (_, _, color) in zip(parts["bodies"], groups):
        body.set_facecolor(color)
        body.set_edgecolor("none")
        body.set_alpha(0.9)
    for i, (_, values, _) in enumerate(groups, start=1):
        q1, med, q3 = np.percentile(values, [25, 50, 75])
        ax.vlines(i, q1, q3, color="black", lw=1.6 * k)
        ax.scatter(i, med, color="white", s=4 * k * k, zorder=3, lw=0)
    ax.set_xticks(range(1, len(groups) + 1), [g[0] for g in groups] if xlabels else [""] * len(groups))
    ax.set_ylabel(f"{topology} makespan (s)")
    top = max(g[1].max() for g in groups) * 1.18
    ax.set_ylim(0, top)
    for x in (1.5, 4.5):
        ax.axvline(x, color="#bbbbbb", lw=0.5 * k)
    ax.text(3, top * 0.97, "$c$ = 1", ha="center", va="top", fontsize=6 * k)
    ax.text(6, top * 0.97, "$c$ = 4", ha="center", va="top", fontsize=6 * k)


def throughput_series(camp: pd.DataFrame) -> list:
    """(label, colour, marker, {streams: (workflow tokens/s, tokens/s per stream)}) per series."""
    series = []
    for topology, config, marker in (("T1", "masterWorker-fifo-p16", "o"), ("T2", "masterWorker-criticalPath-p16", "s")):
        cap = load_runs(DATA / "capacity" / f"capacity-{topology.lower()}-q8-runs.csv")
        pts = {}
        for streams, df, c in ((1, camp, seq_id(topology)), (4, camp, f"{topology}-{config}-c4"),
                               (8, cap, f"{topology}-{config}-c8")):
            rows = df[df.config_id == c]
            if topology == "T1" and df is camp:
                rows = rows[rows.hit]
            pts[streams] = ((rows.ollama_backend_output_tokens / rows.s).median(),
                            (rows.ollama_backend_output_tokens / (rows.ollama_backend_output_duration_ns / 1e9)).median())
        series.append((f"{topology}, 4B", COLORS["masterWorker"] if topology == "T1" else COLORS["mapReducer"],
                       marker, pts))
    m8 = load_runs(DATA / "models" / "qwen3-8b-runs.csv")
    m4 = load_runs(DATA / "models" / "qwen3-4b-instruct-runs.csv")
    for label, df, color in (("T1, 4B (8-bit KV)", m4, "#9dbdf0"), ("T1, 8B (8-bit KV)", m8, COLORS["forkJoin"])):
        pts = {}
        for streams, c in ((1, seq_id("T1")), (4, cid("T1", "masterWorker", "fifo", 16, 4))):
            rows = df[df.config_id == c]
            pts[streams] = ((rows.ollama_backend_output_tokens / rows.s).median(),
                            (rows.ollama_backend_output_tokens / (rows.ollama_backend_output_duration_ns / 1e9)).median())
        series.append((label, color, "^" if "8B" in label else "v", pts))
    return series


def draw_throughput(ax, series: list, kind: str, k: float = 1.0):
    """kind 'relative': workflow output tokens/s relative to one stream, with the ideal line;
    kind 'per_stream': generation rate of each stream."""
    if kind == "relative":
        ax.plot([1, 8], [1, 8], ls=":", color="#999999", lw=0.7 * k)
        ax.text(6.2, 6.8, "ideal", fontsize=6 * k, color="#777", rotation=20)
    for label, color, marker, pts in series:
        xs = sorted(pts)
        ys = [pts[x][0] / pts[1][0] for x in xs] if kind == "relative" else [pts[x][1] for x in xs]
        ax.plot(xs, ys, marker=marker, ms=2.6 * k, lw=1.0 * k, color=color, label=label)
    ax.set_ylabel("workflow output tokens/s\n(relative to 1 stream)" if kind == "relative" else "tokens/s per stream")
    ax.set_xticks([1, 4, 8])
    ax.set_xlabel("concurrent streams")
    ax.set_ylim(0, 8.4 if kind == "relative" else 190)


def draw_cpu_box(ax, camp: pd.DataFrame, topology: str, k: float = 1.0, left_label: bool = True):
    """When the initial lexical analysis completes, at c=4: boxes per executor, worker band, policy."""
    t = camp[(camp.topology == topology) & (camp.inference_limit == 4)]
    data, colors, labels = [], [], []
    for executor in EXECUTORS:
        for band, sel in (("4", t.workers == 4), ("≥7", t.workers >= 7)):
            for policy in ("fifo", "criticalPath"):
                v = t[(t.executor == executor) & sel & (t.policy == policy)].cpu_source_lexical_ready_ns / 1e9
                data.append(v.to_numpy())
                colors.append(COLORS[executor] if policy == "fifo" else LIGHT[executor])
            labels.append(band)
    positions = []
    for i in range(len(data) // 2):
        positions += [i * 2.4 + 0.7, i * 2.4 + 1.7]
    box = ax.boxplot(data, positions=positions, widths=0.8, patch_artist=True, showfliers=False,
                     medianprops=dict(color="black", lw=0.8 * k), whiskerprops=dict(lw=0.5 * k),
                     capprops=dict(lw=0.5 * k), boxprops=dict(lw=0.3 * k))
    for patch, color in zip(box["boxes"], colors):
        patch.set_facecolor(color)
    ax.set_yscale("log")
    ax.set_xticks([i * 2.4 + 1.2 for i in range(6)], labels)
    for i, executor in enumerate(EXECUTORS):
        ax.text(i * 4.8 + 2.4, 2e-4, SHORT[executor].replace("--", "–"), ha="center", fontsize=6.5 * k)
    for x in (4.8, 9.6):
        ax.axvline(x, color="#bbbbbb", lw=0.5 * k)
    ax.set_ylim(8e-5, 300)
    ax.set_title(topology)
    ax.set_xlabel("workers $p$ (dark: FIFO, light: critical path)")
    if left_label:
        ax.set_ylabel("lexical analysis done\nafter (s, log)")


LAYOUTS = ("side_by_side", "stacked")


def save_combined(fig, layout: str, name: str):
    """Vector PDF for the report, plus a 300 dpi PNG for slides and documents."""
    fig.savefig(COMBINED / layout / f"{name}.pdf")
    fig.savefig(COMBINED / layout / f"{name}.png", dpi=300)
    plt.close(fig)


def figure_scalability(sp: pd.DataFrame):
    """side_by_side: T1 left, T2 right (full width). stacked: T1 above T2 (one column)."""
    for layout in LAYOUTS:
        wide = layout == "side_by_side"
        fig, axes = plt.subplots(*((1, 2) if wide else (2, 1)), figsize=(7.0, 2.5) if wide else (3.35, 3.4),
                                 sharex=not wide)
        for ax, topology in zip(axes, ("T1", "T2")):
            draw_scalability(ax, sp, topology, left_label=not wide or topology == "T1",
                             right_label=not wide or topology == "T2")
        if not wide:
            axes[0].set_xlabel("")
        handles, labels = axes[0].get_legend_handles_labels()
        fig.legend(handles, labels, ncol=6 if wide else 3, frameon=False, loc="lower center", fontsize=6.5,
                   handlelength=2.2)
        fig.tight_layout(pad=0.3, w_pad=1.2, h_pad=0.6, rect=(0, 0.08, 1, 1))
        save_combined(fig, layout, "scalability")


def figure_violins(camp: pd.DataFrame):
    """side_by_side: T1 left, T2 right (full width). stacked: T1 above T2 (one column)."""
    for layout in LAYOUTS:
        wide = layout == "side_by_side"
        fig, axes = plt.subplots(*((1, 2) if wide else (2, 1)), figsize=(7.0, 2.2) if wide else (3.35, 2.9))
        for ax, topology in zip(axes, ("T1", "T2")):
            draw_violins(ax, camp, topology, xlabels=wide or topology == "T2")
        fig.tight_layout(pad=0.3, w_pad=1.5, h_pad=0.3)
        save_combined(fig, layout, "violins")


def figure_throughput(camp: pd.DataFrame):
    """side_by_side: relative gain left, per-stream rate right (full width). stacked: relative gain
    above per-stream rate (one column). Shared legend below."""
    series = throughput_series(camp)
    for layout in LAYOUTS:
        wide = layout == "side_by_side"
        fig, axes = plt.subplots(*((1, 2) if wide else (2, 1)), figsize=(7.0, 2.3) if wide else (3.35, 3.5),
                                 sharex=not wide)
        draw_throughput(axes[0], series, "relative")
        draw_throughput(axes[1], series, "per_stream")
        if not wide:
            axes[0].set_xlabel("")
        handles, labels = axes[0].get_legend_handles_labels()
        fig.legend(handles, labels, ncol=4 if wide else 2, frameon=False, loc="lower center",
                   fontsize=6.5 if wide else 6, handlelength=1.8)
        fig.tight_layout(pad=0.3, w_pad=1.5, h_pad=0.6, rect=(0, 0.08, 1, 1))
        save_combined(fig, layout, "throughput")


def figure_cpu_box(camp: pd.DataFrame):
    """side_by_side: T1 left, T2 right (full width). stacked: T1 above T2 (one column)."""
    for layout in LAYOUTS:
        wide = layout == "side_by_side"
        fig, axes = plt.subplots(*((1, 2) if wide else (2, 1)), figsize=(7.0, 2.3) if wide else (3.35, 3.5),
                                 sharey=wide, sharex=not wide)
        for ax, topology in zip(axes, ("T1", "T2")):
            draw_cpu_box(ax, camp, topology, left_label=not wide or topology == "T1")
        if not wide:
            axes[0].set_xlabel("")
        fig.tight_layout(pad=0.3, w_pad=1.2, h_pad=0.6)
        save_combined(fig, layout, "cpu_box")


def main():
    for folder in (FIGURES, TABLES, *(COMBINED / layout for layout in LAYOUTS)):
        folder.mkdir(parents=True, exist_ok=True)
    setup_style()
    camp = load_runs(DATA / "campaign" / "runs.csv")
    comp = pd.read_csv(DATA / "campaign" / "comparisons.csv")
    t1cache = pd.read_csv(DATA / "campaign" / "t1-cache-comparisons.csv")
    macro("runsTotal", f"{len(camp):,}")
    macro("runsUsable", f"{int(camp.usable.sum()):,}")
    sp = speedups(camp, t1cache)
    figure_scalability(sp)
    figure_violins(camp)
    figure_throughput(camp)
    figure_cpu_box(camp)
    table_speedup(sp, camp)
    limit_macros(comp, t1cache)
    executor_table(comp, t1cache)
    statistical_tests(camp, comp, t1cache)
    repetition_macros(camp)
    policy_worker_macros(comp)
    cpu_macros(camp)
    cache_macros(camp)
    capacity_table(camp)
    model_table()
    pilot_macros()
    lines = [f"\\newcommand{{\\{k}}}{{{v}}}" for k, v in sorted(macros.items())]
    (TABLES / "numbers.tex").write_text("% Generated by scripts/make_report_assets.py\n" + "\n".join(lines) + "\n",
                                        encoding="utf-8")
    for k, v in sorted(macros.items()):
        print(f"{k:24s} {v}")


if __name__ == "__main__":
    main()
