#!/usr/bin/env python3
"""Build the final report's figures and tables from the data in ../data only.

Run from the final_report folder (or anywhere) with a Python that has pandas, numpy and
matplotlib, for example the project's venv:

    ..\\..\\ai_workflows\\.venv\\Scripts\\python scripts\\make_report_assets.py

Outputs: figures/*.pdf and tables/*.tex (table bodies plus macros in tables/numbers.tex).
Every number quoted in main.tex that is not hand-written comes from tables/numbers.tex.

Ratios follow the campaign analyzer (ai_workflows/scripts/analyze-benchmarks.py):
median(reference) / median(candidate) over paired rounds, with a percentile bootstrap
that resamples whole rounds. Comparisons across separate campaigns cannot be paired and
resample runs within each campaign instead.
"""
from __future__ import annotations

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


def figure_speedup(sp: pd.DataFrame):
    fig, axes = plt.subplots(1, 2, figsize=(3.35, 1.75), sharey=True)
    for ax, topology in zip(axes, ("T1", "T2")):
        sub = sp[sp.topology == topology]
        for i, executor in enumerate(EXECUTORS):
            for j, limit in enumerate((1, 4)):
                x = i + (j - 0.5) * 0.36
                vals = sub[(sub.executor == executor) & (sub.limit == limit)]
                jitter = np.linspace(-0.11, 0.11, len(vals))
                ax.scatter(x + jitter, vals.speedup, s=5, color=COLORS[executor],
                           marker="o" if limit == 4 else "s", alpha=0.85 if limit == 4 else 0.45, lw=0)
                ax.hlines(vals.speedup.median(), x - 0.15, x + 0.15, color="black", lw=0.9)
        ax.axhline(1, color="#666666", lw=0.6)
        ax.set_xticks(range(3), ["Pool", "Fork-\njoin", "Map-\nReduce"])
        ax.set_title(f"{topology}" + (" (within cache strata)" if topology == "T1" else " (paired rounds)"))
        ax.text(0.02, 0.97, "left: c=1   right: c=4", transform=ax.transAxes, va="top", fontsize=5.5, color="#555")
    axes[0].set_ylabel("speedup vs sequential")
    axes[0].set_ylim(0.9, 2.2)
    fig.tight_layout(pad=0.5, w_pad=0.6)
    fig.savefig(FIGURES / "speedup.pdf")
    plt.close(fig)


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
    (TABLES / "executors.tex").write_text("\n".join(lines) + "\n", encoding="utf-8")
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

def figure_cpu(camp: pd.DataFrame):
    fig, axes = plt.subplots(1, 2, figsize=(3.35, 2.0), sharey=True)
    for ax, topology in zip(axes, ("T1", "T2")):
        for executor in EXECUTORS:
            for policy, style in (("fifo", "-"), ("criticalPath", "--")):
                med = [camp[camp.config_id == cid(topology, executor, policy, w, 4)]
                       ["cpu_source_lexical_ready_ns"].median() / 1e9 for w in WORKERS]
                ax.plot(WORKERS, med, style, marker="o", ms=2.2, color=COLORS[executor],
                        label=f"{SHORT[executor].replace('--', '–')} {'FIFO' if policy == 'fifo' else 'CP'}")
        ax.set_yscale("log")
        ax.set_xticks(WORKERS)
        ax.set_xlabel("workers $p$ (c = 4)")
        ax.set_title(topology)
    axes[0].set_ylabel("source lexical analysis\nready after (s, log)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, ncol=3, frameon=False, loc="lower center", fontsize=5.5, handlelength=2.2)
    fig.tight_layout(pad=0.3, w_pad=0.5, rect=(0, 0.16, 1, 1))
    fig.savefig(FIGURES / "cpu_view.pdf")
    plt.close(fig)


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


# ------------------------------------------------------------------ T1 cache

def figure_cache(camp: pd.DataFrame):
    t1 = camp[camp.topology == "T1"]
    fig, ax = plt.subplots(figsize=(3.35, 1.35))
    bins = np.arange(10, 33, 0.5)
    for limit, label in ((4, "c = 4"), (1, "c = 1")):
        sub = t1[t1.inference_limit == limit]
        for hit, color in ((True, "#2a6fdb"), (False, "#e0622a")):
            ax.hist(sub[sub.hit == hit].s, bins=bins, color=color, alpha=0.75 if limit == 4 else 0.4,
                    label=f"{label}, cache {'hit' if hit else 'miss'}", histtype="stepfilled", lw=0)
    ax.set_xlabel("T1 makespan (s), all configurations")
    ax.set_ylabel("runs")
    ax.legend(frameon=False, ncol=2, fontsize=5.5, loc="upper center")
    ax.set_ylim(0, ax.get_ylim()[1] * 1.35)
    fig.tight_layout(pad=0.3)
    fig.savefig(FIGURES / "t1_cache.pdf")
    plt.close(fig)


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
        f"Tokens/s per stream, $c{{=}}1 \\to 4$ & {a['s1']:.0f} $\\to$ {a['s4']:.0f} & {b['s1']:.0f} $\\to$ {b['s4']:.0f} \\\\",
        f"Workflow output tokens/s, $c{{=}}1 \\to 4$ & {a['t1']:.0f} $\\to$ {a['t4']:.0f} & {b['t1']:.0f} $\\to$ {b['t4']:.0f} \\\\",
        f"Output tokens per run & {a['out']:,.0f} & {b['out']:,.0f} \\\\",
        f"Classification accuracy & {a['acc'] * 100:.0f}\\% & {b['acc'] * 100:.0f}\\% \\\\",
    ]
    (TABLES / "models.tex").write_text("\n".join(body) + "\n", encoding="utf-8")
    macro("modStreamKeepFour", f"{a['s4'] / a['s1'] * 100:.0f}")
    macro("modStreamKeepEight", f"{b['s4'] / b['s1'] * 100:.0f}")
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


def main():
    for folder in (FIGURES, TABLES):
        folder.mkdir(exist_ok=True)
    setup_style()
    camp = load_runs(DATA / "campaign" / "runs.csv")
    comp = pd.read_csv(DATA / "campaign" / "comparisons.csv")
    t1cache = pd.read_csv(DATA / "campaign" / "t1-cache-comparisons.csv")
    macro("runsTotal", f"{len(camp):,}")
    macro("runsUsable", f"{int(camp.usable.sum()):,}")
    sp = speedups(camp, t1cache)
    figure_speedup(sp)
    table_speedup(sp, camp)
    limit_macros(comp, t1cache)
    executor_table(comp, t1cache)
    policy_worker_macros(comp)
    figure_cpu(camp)
    cpu_macros(camp)
    figure_cache(camp)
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
