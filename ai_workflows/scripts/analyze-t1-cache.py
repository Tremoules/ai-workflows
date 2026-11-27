#!/usr/bin/env python3
"""Cache-stratified comparisons for T1.

T1 runs split cleanly into prompt-cache hits (cached share of prompt tokens near 1)
and misses (near 0.1), independently of the configuration. This script compares
configurations within each stratum, so the cache coin flip no longer adds noise.

For each comparison A vs B and stratum s, the estimate is
median(A_s) / median(B_s). The combined estimate is the geometric mean of the hit and
miss ratios, which weights both strata equally whatever their size in each cell. The
95% CI resamples runs with replacement inside every (configuration, stratum) group.
Within-round pairing is not used, because a round's two runs rarely share a stratum.

Usage:
    .venv\\Scripts\\python scripts\\analyze-t1-cache.py --csv output\\benchmarks\\<id>\\runs.csv
Writes analysis/t1-cache-comparisons.csv and analysis/t1-cache-summary.csv next to the CSV.
"""
from __future__ import annotations

import argparse
import itertools
from pathlib import Path

import numpy as np
import pandas as pd

THRESHOLD = 0.5
CACHE = "ollama_cached_prompt_tokens_per_prompt_token"
MAKESPAN = "global_workflow_makespan_ns"
STRATA = ("hit", "miss")


def load(csv: Path) -> pd.DataFrame:
    data = pd.read_csv(csv)
    data = data[(data.topology == "T1") & data.usable.astype(bool) & ~data.supplemental.astype(bool)].copy()
    data = data[data[CACHE].notna()]
    data["stratum"] = np.where(data[CACHE] >= THRESHOLD, "hit", "miss")
    data["makespan_s"] = data[MAKESPAN] / 1e9
    return data


def boot_medians(values: np.ndarray, rng: np.random.Generator, n_boot: int) -> np.ndarray:
    idx = rng.integers(0, len(values), size=(n_boot, len(values)))
    return np.median(values[idx], axis=1)


class Comparer:
    def __init__(self, data: pd.DataFrame, n_boot: int, seed: int):
        self.n_boot = n_boot
        self.rng = np.random.default_rng(seed)
        self.groups = {key: g.makespan_s.to_numpy() for key, g in data.groupby(["config_id", "stratum"])}
        self.cache: dict[tuple[str, str], np.ndarray] = {}

    def boot(self, config: str, stratum: str) -> np.ndarray | None:
        key = (config, stratum)
        if key not in self.groups or len(self.groups[key]) < 3:
            return None
        if key not in self.cache:
            self.cache[key] = boot_medians(self.groups[key], self.rng, self.n_boot)
        return self.cache[key]

    def compare(self, a: str, b: str) -> dict:
        row: dict = {"a": a, "b": b}
        logs, boots = [], []
        for s in STRATA:
            va, vb = self.groups.get((a, s)), self.groups.get((b, s))
            ba, bb = self.boot(a, s), self.boot(b, s)
            row[f"n_a_{s}"] = 0 if va is None else len(va)
            row[f"n_b_{s}"] = 0 if vb is None else len(vb)
            if ba is None or bb is None:
                row[f"ratio_{s}"] = row[f"ci_low_{s}"] = row[f"ci_high_{s}"] = np.nan
                continue
            point = np.median(va) / np.median(vb)
            dist = ba / bb
            row[f"ratio_{s}"] = point
            row[f"ci_low_{s}"], row[f"ci_high_{s}"] = np.percentile(dist, [2.5, 97.5])
            logs.append(np.log(point))
            boots.append(np.log(dist))
        if len(logs) == 2:
            row["ratio"] = float(np.exp(np.mean(logs)))
            combined = np.exp(np.mean(boots, axis=0))
            row["ci_low"], row["ci_high"] = np.percentile(combined, [2.5, 97.5])
        else:
            row["ratio"] = row["ci_low"] = row["ci_high"] = np.nan
        row["significant"] = bool(row["ci_low"] > 1 or row["ci_high"] < 1) if np.isfinite(row["ratio"]) else False
        return row


def config_id(executor: str, policy: str, workers: int, limit: int) -> str:
    return f"T1-{executor}-{policy}-p{workers}-c{limit}"


def comparisons(data: pd.DataFrame, comparer: Comparer) -> pd.DataFrame:
    conc = data[data.executor != "sequential"]
    executors = sorted(conc.executor.unique())
    policies = sorted(conc.policy.unique())
    workers = sorted(conc.workers.unique())
    limits = sorted(conc.inference_limit.unique())
    present = set(data.config_id)
    rows = []

    def add(kind: str, a: str, b: str, **fixed):
        if a in present and b in present:
            rows.append({"comparison": kind, **fixed, **comparer.compare(a, b)})

    for c, pol, p in itertools.product(limits, policies, workers):
        for ea, eb in itertools.combinations(executors, 2):
            add("executor", config_id(ea, pol, p, c), config_id(eb, pol, p, c), inference_limit=c, policy=pol, workers=p)
    for c, ex, p in itertools.product(limits, executors, workers):
        add("policy", config_id(ex, "criticalPath", p, c), config_id(ex, "fifo", p, c), inference_limit=c, executor=ex, workers=p)
        if p != workers[0]:
            for pol in policies:
                add("workers", config_id(ex, pol, p, c), config_id(ex, pol, workers[0], c), inference_limit=c, executor=ex, policy=pol, workers=p)
    for ex, pol, p in itertools.product(executors, policies, workers):
        if len(limits) > 1:
            add("inference_limit", config_id(ex, pol, p, limits[-1]), config_id(ex, pol, p, limits[0]), executor=ex, policy=pol, workers=p)
    seq = "T1-sequential-fifo-p1-c1"
    for cid in sorted(conc.config_id.unique()):
        add("vs_sequential", cid, seq)
    return pd.DataFrame(rows)


def summary(data: pd.DataFrame) -> pd.DataFrame:
    g = data.groupby(["config_id", "executor", "policy", "workers", "inference_limit", "stratum"]).makespan_s
    out = g.agg(n="size", median="median").unstack("stratum")
    out.columns = [f"{m}_{s}" for m, s in out.columns]
    out = out.reset_index()
    for s in STRATA:
        for m in ("n", "median"):
            if f"{m}_{s}" not in out:
                out[f"{m}_{s}"] = 0 if m == "n" else np.nan
    out[["n_hit", "n_miss"]] = out[["n_hit", "n_miss"]].fillna(0).astype(int)
    out["miss_share"] = out.n_miss / (out.n_hit + out.n_miss)
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--bootstrap", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    data = load(args.csv)
    out_dir = args.csv.parent / "analysis"
    out_dir.mkdir(exist_ok=True)
    summ = summary(data)
    comp = comparisons(data, Comparer(data, args.bootstrap, args.seed))
    summ.to_csv(out_dir / "t1-cache-summary.csv", index=False, lineterminator="\n")
    comp.to_csv(out_dir / "t1-cache-comparisons.csv", index=False, lineterminator="\n")

    print(f"T1 runs: {len(data)}  hit: {(data.stratum == 'hit').sum()}  miss: {(data.stratum == 'miss').sum()}")
    between = data[CACHE].between(0.3, 0.8, inclusive="neither").sum()
    print(f"runs between the modes (cached share 0.3-0.8): {between}"
          + ("" if between == 0 else "  <- the hit/miss split is not clean; check before using these results"))
    for limit, g in data.groupby("inference_limit"):
        print(f"  c={limit}: miss share {(g.stratum == 'miss').mean():.0%} of {len(g)} runs")
    if data.stratum.nunique() < 2:
        print("only one cache stratum is present: stratification adds nothing here; use the paired comparisons")
    for kind, g in comp.groupby("comparison", sort=False):
        print(f"{kind}: {int(g.significant.sum())} / {len(g)} significant")
    print(f"wrote {out_dir / 't1-cache-comparisons.csv'} and {out_dir / 't1-cache-summary.csv'}")


if __name__ == "__main__":
    main()
