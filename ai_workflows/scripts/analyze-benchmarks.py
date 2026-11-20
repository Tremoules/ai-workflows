#!/usr/bin/env python3
"""Turn a campaign's runs.csv into statistics, comparisons, figures, and a report.

Usage: .venv/Scripts/python scripts/analyze-benchmarks.py --csv output/benchmarks/<id>/runs.csv
Reads campaign.json and schedule.json beside the CSV and writes analysis/ in the
same campaign directory. Requires pandas, numpy, and matplotlib
(scripts/requirements-analysis.txt).
"""

import argparse
import importlib.util
import json
from pathlib import Path

import numpy as np
import pandas as pd

_spec = importlib.util.spec_from_file_location("pilot_benchmark", Path(__file__).with_name("pilot-benchmark.py"))
pilot = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pilot)

MAKESPAN = "global_workflow_makespan_ns"
CONFIG_KEYS = ["topology", "executor", "policy", "workers", "inference_limit"]
MATCH_CONTROLS = ["model_digest", "backend_version", "corpus_sha256", "binary_sha256"]
EXECUTOR_ORDER = ["sequential", "masterWorker", "forkJoin", "mapReducer"]
# Reference categorical palette (fixed order, never cycled); policy is the secondary encoding.
EXECUTOR_COLOR = {"masterWorker": "#2a78d6", "forkJoin": "#eb6834", "mapReducer": "#1baf7a", "sequential": "#8a8a85"}
POLICY_STYLE = {"fifo": ("-", "o"), "criticalPath": ("--", "s")}
INK, MUTED, GRID = "#1f1f1e", "#6b6b66", "#e4e3de"

VIEW_METRICS = {
    "global": [MAKESPAN, "global_time_to_failure_ns", "global_setup_ns", "global_artifact_save_ns",
               "global_topic_summaries_ready_ns", "global_cpu_task_active_wall_ns", "global_http_active_wall_ns",
               "global_registered_tasks", "global_completed_tasks"],
    "cpu_lexical": ["cpu_task_run_wall_sum_ns", "cpu_task_run_active_wall_ns", "cpu_source_lexical_ready_ns",
                    "cpu_lexical_report_ready_ns", "cpu_ready_to_dispatch_p95_ns", "cpu_dispatch_to_start_p95_ns",
                    "cpu_lexical_prepare_sum_ns", "cpu_t2_document_plan_sum_ns", "cpu_peak_concurrent_tasks"],
    "ollama": ["ollama_inference_capacity_wait_sum_ns", "ollama_http_elapsed_p50_ns", "ollama_http_elapsed_p95_ns",
               "ollama_http_peak_in_flight", "ollama_backend_load_duration_ns", "ollama_backend_prompt_duration_ns",
               "ollama_backend_output_duration_ns", "ollama_backend_prompt_tokens", "ollama_backend_output_tokens",
               "ollama_backend_cached_prompt_tokens", "ollama_cached_prompt_tokens_per_prompt_token",
               "output_tokens_per_workflow_s", "ollama_client_calls", "ollama_http_attempts"],
}


# ---------------------------------------------------------------- loading

def load(csv_path):
    csv_path = Path(csv_path).resolve()
    campaign_dir = csv_path.parent
    campaign = json.loads((campaign_dir / "campaign.json").read_text(encoding="utf-8"))
    schedule_path = campaign_dir / "schedule.json"
    schedule = json.loads(schedule_path.read_text(encoding="utf-8")) if schedule_path.exists() else []
    df = pd.read_csv(csv_path, dtype={"issues": str, "warnings": str, "session_id": str})
    for column in ("usable", "supplemental", "output_complete", "resident_before_workflow"):
        if column in df:
            df[column] = df[column].map({True: True, False: False, "true": True, "false": False})
    if MAKESPAN in df and "ollama_backend_output_tokens" in df:
        seconds = df[MAKESPAN] / 1e9
        df["output_tokens_per_workflow_s"] = df["ollama_backend_output_tokens"].where(seconds > 0) / seconds
    return campaign_dir, campaign, schedule, df


def config_table(campaign):
    configs = pd.DataFrame(campaign["matrix"]["configs"])
    configs["executor_rank"] = configs["executor"].map(EXECUTOR_ORDER.index)
    return configs.sort_values(["topology", "executor_rank", "policy", "workers", "inference_limit"]) \
                  .drop(columns="executor_rank").reset_index(drop=True)


# ---------------------------------------------------------------- statistics

def quantiles(values):
    values = pd.Series(values, dtype="float64").dropna()
    if values.empty:
        return {"n": 0, "median": np.nan, "iqr": np.nan, "p95": np.nan, "min": np.nan, "max": np.nan}
    return {"n": int(values.size), "median": float(values.median()),
            "iqr": float(values.quantile(0.75) - values.quantile(0.25)) if values.size >= 2 else np.nan,
            "p95": float(values.quantile(0.95)), "min": float(values.min()), "max": float(values.max())}


def paired_ratio(reference, candidate, bootstrap=10000, seed=0):
    """median(reference)/median(candidate) over paired rounds, with a whole-round bootstrap CI.

    reference and candidate are Series indexed by round; only rounds present in both count.
    """
    joined = pd.concat({"a": reference, "b": candidate}, axis=1).dropna()
    n = len(joined)
    if n == 0:
        return {"n_pairs": 0, "ratio": np.nan, "ci_low": np.nan, "ci_high": np.nan}
    a, b = joined["a"].to_numpy(float), joined["b"].to_numpy(float)
    ratio = float(np.median(a) / np.median(b))
    if n < 2 or bootstrap <= 0:
        return {"n_pairs": n, "ratio": ratio, "ci_low": np.nan, "ci_high": np.nan}
    rng = np.random.default_rng(seed)
    index = rng.integers(0, n, size=(bootstrap, n))
    samples = np.median(a[index], axis=1) / np.median(b[index], axis=1)
    low, high = np.percentile(samples, [2.5, 97.5])
    return {"n_pairs": n, "ratio": ratio, "ci_low": float(low), "ci_high": float(high)}


def usable_by_round(df, config_id):
    rows = df[(df["config_id"] == config_id) & (df["usable"] == True)]  # noqa: E712
    return rows.drop_duplicates("round").set_index("round")


def matched_makespans(df, reference_id, candidate_id):
    """Makespans for rounds where both runs are usable and recorded controls match."""
    left, right = usable_by_round(df, reference_id), usable_by_round(df, candidate_id)
    rounds = left.index.intersection(right.index)
    keep = [r for r in rounds if all(left.at[r, c] == right.at[r, c] for c in MATCH_CONTROLS
                                     if c in left and pd.notna(left.at[r, c]))]
    return left.loc[keep, MAKESPAN], right.loc[keep, MAKESPAN]


# ---------------------------------------------------------------- completeness

def completeness(df, campaign, schedule):
    target = campaign["settings"]["repetitions"]
    planned_slots = pd.Series([slot["config_id"] for slot in schedule]).value_counts() if schedule else pd.Series(dtype=int)
    finished = df[df["status"].isin(["completed", "timeout"])]
    rows = []
    for config in config_table(campaign).itertuples():
        mine = df[df["config_id"] == config.config_id]
        done = finished[finished["config_id"] == config.config_id]
        planned = int(planned_slots.get(config.config_id, 0))
        usable = int(mine["usable"].sum())
        rows.append({
            "config_id": config.config_id, "role": config.role, "planned_slots": planned,
            "attempts": len(mine), "finalized": len(done), "usable": usable,
            "failed": int((~done["usable"].astype(bool)).sum()),
            "timeouts": int((mine["status"] == "timeout").sum()),
            "interrupted": int((mine["status"] == "interrupted").sum()),
            "missing_slots": max(planned - done["slot_id"].nunique(), 0),
            "below_target": usable < target,
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- summary

def summarize(df, campaign, comparisons):
    target = campaign["settings"]["repetitions"]
    speedups = comparisons[comparisons["comparison"] == "speedup"].set_index("candidate_config") \
        if not comparisons.empty else pd.DataFrame()
    rows = []
    for config in config_table(campaign).itertuples():
        mine = df[df["config_id"] == config.config_id]
        usable = mine[mine["usable"] == True]  # noqa: E712
        finalized = mine[mine["status"].isin(["completed", "timeout"])]
        failed = finalized[finalized["usable"] != True]  # noqa: E712
        baseline_id = f"{config.topology}-sequential-fifo-p1-c1"
        baseline = df[(df["config_id"] == baseline_id) & (df["usable"] == True)]  # noqa: E712
        stats = quantiles(usable[MAKESPAN]) if MAKESPAN in usable else quantiles([])
        row = {"config_id": config.config_id, "role": config.role,
               **{key: getattr(config, key) for key in CONFIG_KEYS},
               "declared_server_parallelism": campaign["settings"]["declared_server_parallelism"],
               "target_usable": target, "n_attempts": len(mine), "n_finalized": len(finalized),
               "n_usable": stats["n"], "meets_target": stats["n"] >= target,
               "makespan_median_ns": stats["median"], "makespan_iqr_ns": stats["iqr"],
               "makespan_p95_ns": stats["p95"], "makespan_min_ns": stats["min"], "makespan_max_ns": stats["max"],
               "completion_rate": len(usable) / len(finalized) if len(finalized) else np.nan,
               "failure_rate": len(failed) / len(finalized) if len(finalized) else np.nan,
               "time_to_failure_median_ns": quantiles(failed.get("global_time_to_failure_ns", []))["median"]}
        if config.config_id in speedups.index:
            item = speedups.loc[config.config_id]
            row.update(speedup=item["ratio"], speedup_ci_low=item["ci_low"], speedup_ci_high=item["ci_high"],
                       speedup_pairs=item["n_pairs"], speedup_label=item["label"],
                       speedup_per_worker=item["ratio"] / config.workers)
        for view, metrics in VIEW_METRICS.items():
            for metric in metrics:
                if metric == MAKESPAN or metric not in usable:
                    continue
                values = quantiles(usable[metric])
                row[f"{metric}_median"] = values["median"]
                row[f"{metric}_iqr"] = values["iqr"]
                row[f"{metric}_n"] = values["n"]
        for name in ("prompt_tokens", "output_tokens", "cached_prompt_tokens"):
            reported, total = f"backend_{name}_reported", f"backend_{name}_total"
            if reported in usable and len(usable):
                row[f"{name}_coverage"] = usable[reported].sum() / usable[total].sum() if usable[total].sum() else np.nan
        for metric in ("ollama_backend_prompt_tokens", "ollama_backend_output_tokens", "ollama_client_calls",
                       "global_registered_tasks"):
            if metric in usable:
                row[f"{metric}_delta_vs_sequential"] = (quantiles(usable[metric])["median"]
                                                        - quantiles(baseline[metric])["median"])
        row["assignment_accuracy_median"] = quantiles(usable.get("assignment_accuracy", []))["median"]
        row["assignment_accuracy_mean"] = float(usable["assignment_accuracy"].mean()) \
            if "assignment_accuracy" in usable and usable["assignment_accuracy"].notna().any() else np.nan
        row["output_complete_rate"] = float(usable["output_complete"].mean()) \
            if "output_complete" in usable and len(usable) else np.nan
        row["summary_quality"] = "unevaluated"
        rows.append(row)
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- comparisons

def comparison_row(df, kind, label, factor, reference, candidate, fixed, bootstrap, seed, definition):
    left, right = matched_makespans(df, reference, candidate)
    result = paired_ratio(left, right, bootstrap, seed)
    return {"comparison": kind, "label": label, "factor": factor, **fixed,
            "reference_config": reference, "candidate_config": candidate, **result,
            "reference_median_ns": float(left.median()) if len(left) else np.nan,
            "candidate_median_ns": float(right.median()) if len(right) else np.nan,
            "ratio_definition": definition,
            "ci_excludes_1": bool(result["n_pairs"] >= 2 and (result["ci_low"] > 1 or result["ci_high"] < 1))}


def compare(df, campaign, bootstrap=10000, seed=0):
    configs = config_table(campaign)
    concurrent = configs[configs["executor"] != "sequential"]
    ids = set(configs["config_id"])
    faster = "median(reference)/median(candidate); > 1 means the candidate is faster"
    rows = []

    def cid(topology, executor, policy, workers, limit):
        return f"{topology}-{executor}-{policy}-p{workers}-c{limit}"

    for config in concurrent.itertuples():
        label = "configuration_speedup" if config.inference_limit > 1 else "speedup"
        rows.append(comparison_row(df, "speedup", label, "executor", f"{config.topology}-sequential-fifo-p1-c1",
                                   config.config_id, {k: getattr(config, k) for k in CONFIG_KEYS},
                                   bootstrap, seed, "median(sequential)/median(concurrent)"))
    for (topology, policy, workers, limit), group in concurrent.groupby(["topology", "policy", "workers", "inference_limit"]):
        executors = [e for e in EXECUTOR_ORDER if e in set(group["executor"])]
        for i, first in enumerate(executors):
            for second in executors[i + 1:]:
                rows.append(comparison_row(df, "executor", f"{first} vs {second}", "executor",
                                           cid(topology, first, policy, workers, limit),
                                           cid(topology, second, policy, workers, limit),
                                           {"topology": topology, "executor": "*", "policy": policy,
                                            "workers": workers, "inference_limit": limit}, bootstrap, seed, faster))
    for (topology, executor, workers, limit), _ in concurrent.groupby(["topology", "executor", "workers", "inference_limit"]):
        a, b = cid(topology, executor, "fifo", workers, limit), cid(topology, executor, "criticalPath", workers, limit)
        if a in ids and b in ids:
            rows.append(comparison_row(df, "policy", "fifo vs criticalPath", "policy", a, b,
                                       {"topology": topology, "executor": executor, "policy": "*",
                                        "workers": workers, "inference_limit": limit}, bootstrap, seed, faster))
    for (topology, executor, policy, limit), group in concurrent.groupby(["topology", "executor", "policy", "inference_limit"]):
        counts = sorted(group["workers"])
        for workers in counts[1:]:
            rows.append(comparison_row(df, "workers", f"p{counts[0]} vs p{workers}", "workers",
                                       cid(topology, executor, policy, counts[0], limit),
                                       cid(topology, executor, policy, workers, limit),
                                       {"topology": topology, "executor": executor, "policy": policy,
                                        "workers": "*", "inference_limit": limit}, bootstrap, seed, faster))
    for (topology, executor, policy, workers), group in concurrent.groupby(["topology", "executor", "policy", "workers"]):
        limits = sorted(group["inference_limit"])
        for limit in limits[1:]:
            rows.append(comparison_row(df, "inference_limit", f"c{limits[0]} vs c{limit}", "inference_limit",
                                       cid(topology, executor, policy, workers, limits[0]),
                                       cid(topology, executor, policy, workers, limit),
                                       {"topology": topology, "executor": executor, "policy": policy,
                                        "workers": workers, "inference_limit": "*"}, bootstrap, seed, faster))
    if {"T1", "T2"} <= set(configs["topology"]):
        for config in configs[configs["topology"] == "T1"].itertuples():
            other = config.config_id.replace("T1-", "T2-", 1)
            if other not in ids:
                continue
            # Reversed operands: T2/T1 makespan ratio, which compares different work, not a speedup.
            row = comparison_row(df, "topology", "T2/T1 makespan ratio (different work)", "topology",
                                 other, config.config_id,
                                 {"topology": "*", **{k: getattr(config, k) for k in CONFIG_KEYS[1:]}},
                                 bootstrap, seed, "median(T2)/median(T1); different logical work")
            for metric in ("global_registered_tasks", "ollama_client_calls", "ollama_backend_prompt_tokens",
                           "ollama_backend_output_tokens"):
                for topology, config_name in (("t1", config.config_id), ("t2", other)):
                    values = df[(df["config_id"] == config_name) & (df["usable"] == True)].get(metric)  # noqa: E712
                    row[f"{topology}_{metric}_median"] = quantiles(values if values is not None else [])["median"]
            rows.append(row)
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- ranking

def rank(summary, comparisons_df, df, campaign, bootstrap, seed):
    rule = campaign["ranking"]
    results = {}
    for topology, group in summary.groupby("topology"):
        eligible = group[(group["n_usable"] >= rule["min_usable"])
                         & (group["failure_rate"].fillna(1) <= rule["max_failure_rate"])]
        if rule.get("require_output_complete"):
            eligible = eligible[eligible["output_complete_rate"] == 1]
        if rule.get("min_accuracy") is not None:
            eligible = eligible[eligible["assignment_accuracy_median"] >= rule["min_accuracy"]]
        eligible = eligible.sort_values("makespan_median_ns")
        entry = {"eligible": eligible, "ineligible": group[~group["config_id"].isin(eligible["config_id"])],
                 "leader_comparisons": []}
        if len(eligible) >= 2:
            leader = eligible.iloc[0]["config_id"]
            for other in eligible.iloc[1:6]["config_id"]:
                left, right = matched_makespans(df, other, leader)
                entry["leader_comparisons"].append({"leader": leader, "other": other,
                                                    **paired_ratio(left, right, bootstrap, seed)})
        results[topology] = entry
    return results


# ---------------------------------------------------------------- figures

def setup_matplotlib():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({
        "figure.dpi": 110, "savefig.dpi": 150, "font.size": 9, "axes.edgecolor": MUTED,
        "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED, "axes.grid": True,
        "grid.color": GRID, "grid.linewidth": 0.6, "axes.spines.top": False, "axes.spines.right": False,
        "axes.titlecolor": INK, "axes.titlesize": 10, "legend.frameon": False, "lines.linewidth": 2,
    })
    return plt


def series_legend(ax, executors, policies):
    from matplotlib.lines import Line2D
    handles = [Line2D([], [], color=EXECUTOR_COLOR[e], linestyle=POLICY_STYLE[p][0], marker=POLICY_STYLE[p][1],
                      markersize=6, label=f"{e} · {p}") for e in executors for p in policies]
    ax.legend(handles=handles, loc="best", fontsize=8)


def figure_makespan(plt, df, summary, out, suffix):
    topologies = sorted(summary["topology"].unique())
    heights = [max(3, 0.22 * (summary["topology"] == t).sum() + 1) for t in topologies]
    fig, axes = plt.subplots(len(topologies), 1, figsize=(9, sum(heights)), squeeze=False,
                             gridspec_kw={"height_ratios": heights})
    rng = np.random.default_rng(0)
    for ax, topology in zip(axes[:, 0], topologies):
        order = summary[summary["topology"] == topology].sort_values("makespan_median_ns", ascending=False)
        data, labels, colors = [], [], []
        for config in order.itertuples():
            values = df[(df["config_id"] == config.config_id) & (df["usable"] == True)][MAKESPAN] / 1e9  # noqa: E712
            data.append(values.dropna().to_numpy())
            labels.append(f"{config.config_id.split('-', 1)[1]} (n={len(values)})")
            colors.append(EXECUTOR_COLOR[config.executor])
        positions = np.arange(1, len(data) + 1)
        nonempty = [i for i, d in enumerate(data) if len(d)]
        if nonempty:
            ax.boxplot([data[i] for i in nonempty], positions=positions[nonempty], orientation="horizontal", widths=0.55,
                       showfliers=False, medianprops={"color": INK}, boxprops={"color": MUTED},
                       whiskerprops={"color": MUTED}, capprops={"color": MUTED})
        for i, values in enumerate(data):
            ax.scatter(values, positions[i] + rng.uniform(-0.18, 0.18, len(values)), s=9, color=colors[i],
                       alpha=0.75, linewidths=0, zorder=3)
        ax.set_yticks(positions, labels, fontsize=7)
        ax.set_xlabel("workflow makespan (s)")
        ax.set_title(f"{topology}: makespan per configuration, usable runs{suffix}", loc="left")
    fig.tight_layout()
    fig.savefig(out / "makespan_boxplots.png")
    plt.close(fig)


def figure_speedup(plt, summary, out, suffix):
    concurrent = summary[(summary["executor"] != "sequential") & summary.get("speedup", pd.Series(dtype=float)).notna()] \
        if "speedup" in summary else summary.iloc[0:0]
    if concurrent.empty:
        return False
    topologies, limits = sorted(concurrent["topology"].unique()), sorted(concurrent["inference_limit"].unique())
    fig, axes = plt.subplots(len(topologies), len(limits), figsize=(4.2 * len(limits), 3.4 * len(topologies)),
                             squeeze=False, sharey=True)
    for r, topology in enumerate(topologies):
        for c, limit in enumerate(limits):
            ax = axes[r][c]
            part = concurrent[(concurrent["topology"] == topology) & (concurrent["inference_limit"] == limit)]
            for (executor, policy), line in part.groupby(["executor", "policy"]):
                line = line.sort_values("workers")
                style, marker = POLICY_STYLE[policy]
                err = np.vstack([line["speedup"] - line["speedup_ci_low"], line["speedup_ci_high"] - line["speedup"]])
                ax.errorbar(line["workers"], line["speedup"], yerr=np.nan_to_num(err), color=EXECUTOR_COLOR[executor],
                            linestyle=style, marker=marker, markersize=6, capsize=3, linewidth=2)
            ax.axhline(1, color=MUTED, linewidth=1)
            ax.set_xticks(sorted(part["workers"].unique()))
            ax.set_title(f"{topology} · client limit {limit}{suffix}", loc="left")
            ax.set_xlabel("configured workers")
            if c == 0:
                ax.set_ylabel("speedup vs sequential (95% CI)")
    series_legend(axes[0][0], [e for e in EXECUTOR_ORDER[1:] if e in set(concurrent["executor"])],
                  [p for p in POLICY_STYLE if p in set(concurrent["policy"])])
    fig.tight_layout()
    fig.savefig(out / "speedup_vs_workers.png")
    plt.close(fig)
    return True


def figure_limits(plt, summary, out, suffix):
    concurrent = summary[summary["executor"] != "sequential"]
    if concurrent.empty:
        return False
    workers = concurrent["workers"].max()
    part = concurrent[concurrent["workers"] == workers]
    topologies = sorted(part["topology"].unique())
    metrics = [("output_tokens_per_workflow_s_median", "output tokens per workflow second", 1),
               ("ollama_http_elapsed_p95_ns_median", "HTTP p95 per run (ms)", 1e-6)]
    # Two measures of different scale: separate rows, never a second y-axis.
    fig, axes = plt.subplots(len(metrics), len(topologies), figsize=(4.6 * len(topologies), 6.4), squeeze=False)
    for r, (metric, label, scale) in enumerate(metrics):
        for c, topology in enumerate(topologies):
            ax = axes[r][c]
            if metric not in part:
                continue
            for (executor, policy), line in part[part["topology"] == topology].groupby(["executor", "policy"]):
                line = line.sort_values("inference_limit")
                style, marker = POLICY_STYLE[policy]
                ax.plot(line["inference_limit"], line[metric] * scale, color=EXECUTOR_COLOR[executor],
                        linestyle=style, marker=marker, markersize=6)
            ax.set_xticks(sorted(part["inference_limit"].unique()))
            ax.set_xlabel("client inference limit")
            ax.set_ylabel(label)
            ax.set_title(f"{topology} · p={workers}{suffix}", loc="left")
    series_legend(axes[0][0], [e for e in EXECUTOR_ORDER[1:] if e in set(part["executor"])],
                  [p for p in POLICY_STYLE if p in set(part["policy"])])
    fig.tight_layout()
    fig.savefig(out / "throughput_http_vs_limit.png")
    plt.close(fig)
    return True


def figure_cpu(plt, df, out, suffix):
    metrics = [("cpu_task_run_active_wall_ns", "CPU task active wall"), ("cpu_source_lexical_ready_ns", "source lexical ready"),
               ("cpu_lexical_prepare_sum_ns", "lexical prepare (sum)")]
    usable = df[df["usable"] == True]  # noqa: E712
    topologies = sorted(usable["topology"].unique())
    if usable.empty:
        return False
    fig, axes = plt.subplots(len(topologies), len(metrics), figsize=(4.2 * len(metrics), 3.2 * len(topologies)),
                             squeeze=False)
    for r, topology in enumerate(topologies):
        for c, (metric, label) in enumerate(metrics):
            ax = axes[r][c]
            part = usable[usable["topology"] == topology]
            executors = [e for e in EXECUTOR_ORDER if e in set(part["executor"])]
            data = [part[part["executor"] == e][metric].dropna().to_numpy() / 1e6 for e in executors]
            keep = [i for i, d in enumerate(data) if len(d)]
            if keep:
                ax.boxplot([data[i] for i in keep], positions=[i + 1 for i in keep], widths=0.55, showfliers=False,
                           medianprops={"color": INK}, boxprops={"color": MUTED}, whiskerprops={"color": MUTED},
                           capprops={"color": MUTED})
                rng = np.random.default_rng(1)
                for i in keep:
                    ax.scatter(i + 1 + rng.uniform(-0.15, 0.15, len(data[i])), data[i], s=8, alpha=0.6,
                               color=EXECUTOR_COLOR[executors[i]], linewidths=0, zorder=3)
            ax.set_xticks(range(1, len(executors) + 1), executors, fontsize=8)
            ax.set_ylabel("ms")
            ax.set_title(f"{topology} · {label}{suffix}", loc="left")
    fig.tight_layout()
    fig.savefig(out / "cpu_lexical_timings.png")
    plt.close(fig)
    return True


def figure_timeline(plt, df, out, suffix):
    ordered = df.sort_values("run_index")
    topologies = sorted(ordered["topology"].unique())
    fig, axes = plt.subplots(len(topologies), 1, figsize=(10, 3.2 * len(topologies)), squeeze=False, sharex=True)
    starts = ordered.groupby("session_id", sort=False)["run_index"].min()
    supplemental = ordered[ordered["supplemental"] == True]["run_index"]  # noqa: E712
    for ax, topology in zip(axes[:, 0], topologies):
        part = ordered[ordered["topology"] == topology]
        for role, color, label in (("baseline", EXECUTOR_COLOR["sequential"], "sequential baseline"),
                                   (None, EXECUTOR_COLOR["masterWorker"], "concurrent")):
            rows = part[(part["role"] == role) if role else (part["role"] != "baseline")]
            good = rows[rows["usable"] == True]  # noqa: E712
            ax.scatter(good["run_index"], good[MAKESPAN] / 1e9, s=10, color=color, label=label, linewidths=0)
        bad = part[part["usable"] != True]  # noqa: E712
        if len(bad):
            ax.scatter(bad["run_index"], np.zeros(len(bad)), marker="x", s=18, color="#e34948",
                       label="unusable (at 0)")
        for number, (session, start) in enumerate(starts.items(), 1):
            ax.axvline(start - 0.5, color=MUTED, linewidth=1, linestyle=":")
            ax.annotate(f"S{number}", (start - 0.5, 1), xycoords=("data", "axes fraction"), fontsize=7,
                        color=MUTED, ha="left", va="top")
        if len(supplemental):
            ax.axvspan(supplemental.min() - 0.5, supplemental.max() + 0.5, color=GRID, alpha=0.5, linewidth=0)
        ax.set_ylabel("makespan (s)")
        ax.set_title(f"{topology}: makespan by execution order (S = session start; shaded = supplemental){suffix}",
                     loc="left")
        ax.legend(loc="upper right", fontsize=8)
    axes[-1][0].set_xlabel("run index")
    fig.tight_layout()
    fig.savefig(out / "timeline_by_round.png")
    plt.close(fig)
    return True


def figures(df, summary, out, campaign):
    plt = setup_matplotlib()
    out.mkdir(parents=True, exist_ok=True)
    suffix = f" · q={campaign['settings']['declared_server_parallelism']}"
    made = ["makespan_boxplots.png"]
    figure_makespan(plt, df, summary, out, suffix)
    for name, function, args in (("speedup_vs_workers.png", figure_speedup, (summary,)),
                                 ("throughput_http_vs_limit.png", figure_limits, (summary,)),
                                 ("cpu_lexical_timings.png", figure_cpu, (df,)),
                                 ("timeline_by_round.png", figure_timeline, (df,))):
        if function(plt, *args, out, suffix):
            made.append(name)
    return made


# ---------------------------------------------------------------- report

def fmt_ns(value, view="global"):
    return pilot.readable("x_ns", None if pd.isna(value) else float(value), view)


def fmt(value, digits=3):
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return "n/a"
    return f"{value:.{digits}f}" if isinstance(value, float) else str(value)


def table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join(str(cell) for cell in row) + " |" for row in rows]
    return lines


def report(campaign, df, complete, summary, comparisons_df, ranking, figure_names, provisional):
    settings, backend = campaign["settings"], campaign["backend"]
    lines = [f"# Benchmark report: {campaign['campaign_id']}", ""]
    if provisional:
        lines += ["> **PROVISIONAL.** The campaign is incomplete: some configurations are below the target or "
                  "scheduled slots are unfinished. Estimates will change.", ""]
    lines += [f"Purpose `{campaign['purpose']}` (final verdict: {campaign.get('for_final_verdict')}). "
              f"Model `{settings['model']}` digest `{(backend.get('model_digest') or 'n/a')[:19]}`, Ollama "
              f"{backend.get('version')}, declared server parallelism q={settings['declared_server_parallelism']}, "
              f"GOMAXPROCS={settings['gomaxprocs']}, context {settings['context']}, max tokens {settings['max_tokens']}, "
              f"request timeout {settings['timeout']}. Dataset `{Path(settings['dataset']).name}` "
              f"({campaign['fingerprints']['dataset']['documents']} documents). Warm-up `{settings['warmup']}`, "
              f"residency `{settings['expect_residency']}`, seed {settings['seed']}.", "",
              "Times are wall time. Values are medians of per-run values over usable runs; `n/a` means "
              "unavailable, never zero. Views overlap in time and are not additive parts of makespan.", ""]

    lines += ["## Completeness", "",
              f"Target: {settings['repetitions']} usable runs per configuration. {len(df)} recorded attempts, "
              f"{int(df['usable'].sum())} usable, {int((df['status'] == 'interrupted').sum())} interrupted.", ""]
    lines += table(["Configuration", "Planned", "Attempts", "Usable", "Failed", "Timeouts", "Interrupted", "Missing"],
                   [(r.config_id + (" **below target**" if r.below_target else ""), r.planned_slots, r.attempts,
                     r.usable, r.failed, r.timeouts, r.interrupted, r.missing_slots) for r in complete.itertuples()])
    excluded = campaign["matrix"].get("excluded", [])
    if excluded:
        lines += ["", f"Excluded cells ({len(excluded)}): rule `{campaign['matrix']['exclusion_rule']}`.", ""]
        lines += [f"- `{item['config_id']}`: {item['reason']}" for item in excluded[:40]]
        if len(excluded) > 40:
            lines.append(f"- … and {len(excluded) - 40} more (see campaign.json)")

    failures = df[(df["usable"] != True) & df["status"].isin(["completed", "timeout"])]  # noqa: E712
    lines += ["", "## Failures", ""]
    if failures.empty:
        lines.append("No finalized run was unusable.")
    else:
        reasons = failures["issues"].fillna("").str.split("; ").str[0].value_counts()
        lines += table(["First issue", "Runs"], list(reasons.items()))

    lines += ["", "## Ranking", "", campaign["ranking"]["rule"], "",
              f"Reliability: at least {campaign['ranking']['min_usable']} usable runs, failure rate ≤ "
              f"{campaign['ranking']['max_failure_rate']}, complete output"
              + (f", accuracy ≥ {campaign['ranking']['min_accuracy']}" if campaign['ranking'].get('min_accuracy') is not None else "")
              + ". Ranked within each topology, because T1 and T2 do different work.", ""]
    for topology, entry in ranking.items():
        lines += [f"### {topology}", ""]
        eligible = entry["eligible"]
        if eligible.empty:
            lines += ["No configuration meets the ranking criteria yet.", ""]
        else:
            lines += table(["#", "Configuration", "Median", "IQR", "p95", "Failure rate", "Accuracy", "Speedup [95% CI]"],
                           [(i, r.config_id, fmt_ns(r.makespan_median_ns), fmt_ns(r.makespan_iqr_ns),
                             fmt_ns(r.makespan_p95_ns), fmt(r.failure_rate, 2), fmt(r.assignment_accuracy_median, 2),
                             f"{fmt(getattr(r, 'speedup', np.nan), 2)} [{fmt(getattr(r, 'speedup_ci_low', np.nan), 2)}, "
                             f"{fmt(getattr(r, 'speedup_ci_high', np.nan), 2)}]")
                            for i, r in enumerate(eligible.head(10).itertuples(), 1)])
            lines.append("")
            leader = eligible.iloc[0]["config_id"]
            ties = [c for c in entry["leader_comparisons"] if not (c["ci_low"] > 1)]
            if entry["leader_comparisons"]:
                first = entry["leader_comparisons"][0]
                lines.append(f"Leader `{leader}` vs `{first['other']}`: median ratio {fmt(first['ratio'], 3)} "
                             f"[{fmt(first['ci_low'], 3)}, {fmt(first['ci_high'], 3)}] over {first['n_pairs']} paired rounds "
                             "(> 1 means the leader is faster).")
                if ties:
                    lines.append(f"`{leader}` has the lowest observed median, but the evidence does not establish a "
                                 f"winner: the paired CI includes 1 against {', '.join('`' + c['other'] + '`' for c in ties)}.")
                else:
                    lines.append(f"`{leader}` is faster than each of the next candidates; every paired 95% CI is above 1.")
            else:
                lines.append(f"`{leader}` is the only eligible configuration.")
            lines.append("")
        if not entry["ineligible"].empty:
            lines.append(f"Not ranked: {', '.join('`' + c + '`' for c in entry['ineligible']['config_id'])}.")
            lines.append("")

    lines += ["## Workload and quality", "",
              "Token and request deltas are medians against the same topology's sequential baseline. "
              "Summary quality is unevaluated: no rubric has been applied.", ""]
    lines += table(["Configuration", "Tasks", "Calls", "Prompt tok", "Δ prompt", "Output tok", "Δ output",
                    "Cache ratio", "Accuracy", "Complete"],
                   [(r.config_id, fmt(r._asdict().get("global_registered_tasks_median"), 0),
                     fmt(r._asdict().get("ollama_client_calls_median"), 0),
                     fmt(r._asdict().get("ollama_backend_prompt_tokens_median"), 0),
                     fmt(r._asdict().get("ollama_backend_prompt_tokens_delta_vs_sequential"), 0),
                     fmt(r._asdict().get("ollama_backend_output_tokens_median"), 0),
                     fmt(r._asdict().get("ollama_backend_output_tokens_delta_vs_sequential"), 0),
                     fmt(r._asdict().get("ollama_cached_prompt_tokens_per_prompt_token_median"), 3),
                     fmt(r.assignment_accuracy_median, 2), fmt(r.output_complete_rate, 2))
                    for r in summary.itertuples()])

    topology = comparisons_df[comparisons_df["comparison"] == "topology"] if not comparisons_df.empty else comparisons_df
    if not topology.empty:
        lines += ["", "T2/T1 makespan ratios compare different logical work and are not scheduler speedups.", ""]
        lines += table(["T1 configuration", "T2/T1 ratio [95% CI]", "Pairs", "Tasks T1→T2", "Calls T1→T2"],
                       [(r.candidate_config, f"{fmt(r.ratio, 3)} [{fmt(r.ci_low, 3)}, {fmt(r.ci_high, 3)}]", r.n_pairs,
                         f"{fmt(r.t1_global_registered_tasks_median, 0)}→{fmt(r.t2_global_registered_tasks_median, 0)}",
                         f"{fmt(r.t1_ollama_client_calls_median, 0)}→{fmt(r.t2_ollama_client_calls_median, 0)}")
                        for r in topology.itertuples()])

    for view, title in (("global", "Global"), ("cpu_lexical", "CPU/lexical"), ("ollama", "Ollama")):
        lines += ["", f"## {title} view", ""]
        metrics = [m for m in VIEW_METRICS[view] if m != MAKESPAN and f"{m}_median" in summary]
        rows = []
        for r in summary.itertuples():
            values = r._asdict()
            cells = []
            for metric in metrics:
                value = values.get(f"{metric}_median")
                cells.append(fmt_ns(value, view) if metric.endswith("_ns") else fmt(value, 3 if isinstance(value, float) and not float(value).is_integer() else 0))
            rows.append((r.config_id, *cells))
        lines += table(["Configuration", *metrics], rows)

    if figure_names:
        lines += ["", "## Figures", ""] + [f"![{name}](figures/{name})" for name in figure_names]

    lines += ["", "## Harness overhead", ""]
    measured = df[df["status"] == "completed"]
    if len(measured) and measured["harness_cpu_ns"].notna().any():
        lines.append(f"Median Python CPU time during a Go run: {fmt_ns(measured['harness_cpu_ns'].median())} against a "
                     f"median child wall time of {fmt_ns(measured['child_wall_ns'].median())}. The runner only waits on "
                     "the child, and the Windows process-time clock has about 15.6 ms resolution, so values near zero "
                     "are expected.")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------- main

def is_provisional(complete, campaign):
    return bool(complete["below_target"].any() or complete["missing_slots"].sum() > 0
                or not campaign.get("completion", {}).get("complete", False))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--bootstrap", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--no-figures", action="store_true")
    args = parser.parse_args(argv)
    campaign_dir, campaign, schedule, df = load(args.csv)
    out = campaign_dir / "analysis"
    out.mkdir(exist_ok=True)
    complete = completeness(df, campaign, schedule)
    provisional = is_provisional(complete, campaign)
    comparisons_df = compare(df, campaign, args.bootstrap, args.seed)
    summary = summarize(df, campaign, comparisons_df)
    summary.insert(0, "provisional", provisional)
    comparisons_df.insert(0, "provisional", provisional)
    ranking = rank(summary, comparisons_df, df, campaign, args.bootstrap, args.seed)
    summary.merge(complete[["config_id", "planned_slots", "missing_slots", "interrupted", "timeouts"]], on="config_id") \
        .to_csv(out / "summary.csv", index=False, lineterminator="\n")
    comparisons_df.to_csv(out / "comparisons.csv", index=False, lineterminator="\n")
    names = [] if args.no_figures else figures(df, summary, out / "figures", campaign)
    (out / "report.md").write_text(report(campaign, df, complete, summary, comparisons_df, ranking, names, provisional),
                                   encoding="utf-8", newline="\n")
    print(f"{'PROVISIONAL ' if provisional else ''}analysis · {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
