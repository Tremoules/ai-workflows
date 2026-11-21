#!/usr/bin/env python3
"""Derive a frozen critical-path cost profile from a pilot campaign.

Reads the usable sequential runs of a pilot (or smoke) campaign created by
run-benchmarks.py and writes two files:

  data/costs/<name>.json              strict profile: name, units, costs (what Go loads)
  data/costs/<name>.calibration.json  provenance, per-family statistics, sensitivity

Estimator: for each task family, the mean Run wall time (run_ns) of every
completed instance, averaged with equal weight over the topologies where the
family occurs. The policy applies one cost per family instance, so the mean over
all instances (including singleton and empty coordination reductions) is the
expected per-instance cost. Means rather than medians, because per-task clocks
can be coarse (about 0.5 ms steps on Windows): averaging many quantized samples
recovers sub-step durations that a median would round to zero. Families with no
observed tick are floored at 1 ns, the smallest value the loader accepts.

Sequential runs are the source because they are uncontended and do not depend on
workers or the client inference limit; one profile serves every (p, c) cell. The
concurrent FIFO runs of the same pilot are summarized as a sensitivity check only.
Standard library only.
"""

import argparse
import datetime as dt
import importlib.util
import json
import os
import re
import statistics
import sys
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("run_benchmarks", Path(__file__).with_name("run-benchmarks.py"))
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)

# Same order as workflow.Costs in engine/internal/workflow/priority.go; the loader requires all of them.
FAMILIES = ("prepare", "classify", "summarize", "chunk", "document-group", "topic-group", "combine", "corpus",
            "vector", "pairs", "overlap", "membership", "terms", "lexical-report", "report")
MAX_COST_NS = 1_000_000_000_000
# A family never registered by the source runs borrows the estimate of its closest analogue.
IMPUTE = {"document-group": "topic-group", "topic-group": "document-group"}
ESTIMATOR = "mean run_ns over completed instances, equal weight per topology"


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--campaign", type=Path, required=True, help="pilot campaign directory from run-benchmarks.py")
    parser.add_argument("--name", help="profile name (default <model>-<dataset>-sequential-v1)")
    parser.add_argument("--output-dir", type=Path, default=PROJECT / "data" / "costs")
    parser.add_argument("--min-runs", type=int, default=5, help="usable sequential runs required per topology")
    parser.add_argument("--allow-campaign-source", action="store_true",
                        help="permit a purpose=campaign source (breaks calibration/evaluation separation)")
    parser.add_argument("--force", action="store_true", help="overwrite an existing profile of the same name")
    parser.add_argument("--dry-run", action="store_true", help="print the profile without writing it")
    return parser.parse_args(argv)


def default_name(campaign):
    model = re.sub(r"[^a-z0-9]+", "-", campaign["settings"]["model"].lower()).strip("-")
    dataset = re.sub(r"[^a-z0-9]+", "-", Path(campaign["settings"]["dataset"]).name.lower()).strip("-")
    return f"{model}-{dataset}-sequential-v1"


def family(task_id):
    return task_id.split(":", 1)[0]


def task_samples(record):
    """{family: [(run_ns, resource)]} for completed tasks of one manifest."""
    samples = {}
    for task in (record.get("metrics") or {}).get("tasks") or []:
        if task.get("status") == "completed" and isinstance(task.get("run_ns"), int):
            samples.setdefault(family(task["id"]), []).append((task["run_ns"], task.get("resource")))
    return samples


def describe(values):
    if not values:
        return {"n": 0, "mean_ns": None, "median_ns": None, "p25_ns": None, "p75_ns": None, "nonzero_fraction": None}
    ordered = sorted(values)
    quartiles = statistics.quantiles(ordered, n=4, method="inclusive") if len(ordered) >= 2 else [ordered[0]] * 3
    return {"n": len(ordered), "mean_ns": statistics.fmean(ordered), "median_ns": statistics.median(ordered),
            "p25_ns": quartiles[0], "p75_ns": quartiles[2],
            "nonzero_fraction": sum(1 for value in ordered if value > 0) / len(ordered)}


def collect(campaign_dir, campaign, attempts, executor_filter):
    """Pool task samples by topology and family from usable attempts matching the filter."""
    pooled, runs = {}, []
    for attempt in attempts:
        config = campaign["configs_by_id"].get(attempt["config_id"])
        if not attempt.get("usable") or config is None or not executor_filter(config):
            continue
        record = runner.pilot.read_json(Path(campaign_dir) / attempt["directory"] / attempt["manifest"])
        runs.append({"directory": attempt["directory"], "config_id": config["config_id"],
                     "topology": config["topology"], "record": record})
        for name, items in task_samples(record).items():
            pooled.setdefault((config["topology"], config["config_id"]), {}).setdefault(name, []).extend(items)
    return pooled, runs


def check_consistency(runs, campaign):
    """Every source run must share dataset, model, generation, binary and lexical/workflow controls."""
    keys = {
        "corpus": lambda r: r["inputs"]["normalized_corpus_sha256"],
        "model_digest": lambda r: r["backend"]["model_digest"],
        "binary": lambda r: r["software"]["binary_sha256"],
        "inference": lambda r: {k: v for k, v in r["config"]["inference"].items() if k != "url"},
        "lexical": lambda r: r["config"]["lexical"],
        "t2_parameters": lambda r: {k: r["config"]["workflow"].get(k)
                                    for k in ("chunk_bytes", "classification_bytes", "group_size")},
        "prompt_version": lambda r: r["config"]["fixed"]["prompt_version"],
    }
    problems = []
    for name, getter in keys.items():
        values = {json.dumps(getter(run["record"]), sort_keys=True) for run in runs}
        if len(values) > 1:
            problems.append(f"source runs differ in {name}")
    digest = campaign["backend"].get("model_digest")
    if any(run["record"]["backend"]["model_digest"] != digest for run in runs):
        problems.append("a source run's model digest differs from the campaign preflight")
    return problems


def estimate(pooled_by_topology):
    """{family: details} with the equal-topology-weight mean as the estimate."""
    families = {}
    for topology, by_family in pooled_by_topology.items():
        for name, items in by_family.items():
            entry = families.setdefault(name, {"by_topology": {}})
            entry["by_topology"][topology] = {
                **describe([value for value, _ in items]),
                "inference_only": describe([value for value, resource in items if resource == "inference"]),
                "resources": sorted({resource for _, resource in items if resource}),
            }
    for name, entry in families.items():
        means = [stats["mean_ns"] for stats in entry["by_topology"].values() if stats["n"]]
        entry["estimate_ns"] = statistics.fmean(means) if means else None
        inference = [stats["inference_only"]["mean_ns"] for stats in entry["by_topology"].values()
                     if stats["inference_only"]["n"]]
        entry["inference_only_estimate_ns"] = statistics.fmean(inference) if inference else None
    return families


def build_profile(families):
    """Integer costs for every family plus a source note per family."""
    costs, sources = {}, {}
    for name in FAMILIES:
        observed = families.get(name, {}).get("estimate_ns")
        if observed is None and IMPUTE.get(name) in families:
            observed = families[IMPUTE[name]]["estimate_ns"]
            sources[name] = f"imputed from {IMPUTE[name]} (family never registered in source runs)"
        elif observed is None:
            raise ValueError(f"family {name!r} was never observed and has no imputation rule")
        else:
            sources[name] = "observed"
        value = int(round(observed))
        if value < 1:
            value = 1
            sources[name] += "; no clock tick observed, floored at 1 ns"
        costs[name] = min(value, MAX_COST_NS)
    return costs, sources


def tick_estimate(pooled_by_topology):
    """Smallest positive CPU run_ns observed, a rough upper bound on the per-task clock step."""
    positives = [value for by_family in pooled_by_topology.values() for items in by_family.values()
                 for value, resource in items if resource == "cpu" and value > 0]
    return min(positives) if positives else None


def by_topology(pooled):
    merged = {}
    for (topology, _), by_family in pooled.items():
        for name, items in by_family.items():
            merged.setdefault(topology, {}).setdefault(name, []).extend(items)
    return merged


def sensitivity(pooled_concurrent, families):
    """Mean inference run_ns under concurrency relative to the sequential inference-only mean."""
    rows = []
    for (topology, config_id), by_family in sorted(pooled_concurrent.items()):
        row = {"topology": topology, "config_id": config_id}
        for name, items in sorted(by_family.items()):
            values = [value for value, resource in items if resource == "inference"]
            reference = families.get(name, {}).get("inference_only_estimate_ns")
            if values and reference:
                row[name] = statistics.fmean(values) / reference
        rows.append(row)
    return rows


def main(argv=None):
    args = parse_args(argv)
    campaign_dir = args.campaign.resolve()
    campaign = runner.load_campaign(campaign_dir)
    if campaign["purpose"] == "campaign" and not args.allow_campaign_source:
        print("error: refusing a purpose=campaign source; calibrate from a pilot so evaluation runs stay separate",
              file=sys.stderr)
        return 2
    attempts = runner.load_attempts(campaign_dir)
    sequential, runs = collect(campaign_dir, campaign, attempts, lambda c: c["executor"] == "sequential")
    counts = {topology: sum(1 for run in runs if run["topology"] == topology)
              for topology in campaign["settings"]["topologies"]}
    short = {topology: count for topology, count in counts.items() if count < args.min_runs}
    if short:
        print(f"error: fewer than {args.min_runs} usable sequential runs: {short}", file=sys.stderr)
        return 2
    problems = check_consistency(runs, campaign)
    if problems:
        print("error: " + "; ".join(problems), file=sys.stderr)
        return 2
    merged = by_topology(sequential)
    families = estimate(merged)
    try:
        costs, sources = build_profile(families)
    except ValueError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    concurrent, concurrent_runs = collect(campaign_dir, campaign, attempts,
                                          lambda c: c["executor"] != "sequential" and c["policy"] == "fifo")
    name = args.name or default_name(campaign)
    profile = {"name": name, "units": "ns", "costs": costs}
    first = runs[0]["record"]
    calibration = {
        "profile": name, "created_at": runner.iso(runner.utc_now()),
        "estimator": ESTIMATOR,
        "source": {
            "campaign_id": campaign["campaign_id"], "purpose": campaign["purpose"],
            "campaign_dir": os.path.relpath(campaign_dir, PROJECT).replace("\\", "/")
            if campaign_dir.is_relative_to(PROJECT) else str(campaign_dir),
            "sequential_runs_by_topology": counts, "runs": [run["directory"] for run in runs],
        },
        "controls": {
            "dataset": campaign["settings"]["dataset"], "dataset_fingerprint": campaign["fingerprints"]["dataset"],
            "normalized_corpus_sha256": first["inputs"]["normalized_corpus_sha256"],
            "model": campaign["settings"]["model"], "model_digest": campaign["backend"]["model_digest"],
            "backend_version": campaign["backend"]["version"],
            "inference": {k: v for k, v in first["config"]["inference"].items() if k != "url"},
            "lexical": first["config"]["lexical"],
            "t2_parameters": {k: first["config"]["workflow"].get(k)
                              for k in ("chunk_bytes", "classification_bytes", "group_size")},
            "prompt_version": first["config"]["fixed"]["prompt_version"],
            "binary_sha256": first["software"]["binary_sha256"], "gomaxprocs": campaign["settings"]["gomaxprocs"],
            "host": campaign.get("host"),
        },
        "clock": {"smallest_positive_cpu_run_ns": tick_estimate(merged),
                  "note": "per-task run_ns is quantized by the host clock; means over many tasks average the steps"},
        "families": {name_: {"cost_ns": costs[name_], "source": sources[name_],
                             **({"estimate_ns": families[name_]["estimate_ns"],
                                 "inference_only_estimate_ns": families[name_]["inference_only_estimate_ns"],
                                 "by_topology": families[name_]["by_topology"]} if name_ in families else {})}
                     for name_ in FAMILIES},
        "sensitivity": {
            "note": "mean inference-resource run_ns of usable concurrent FIFO runs divided by the sequential "
                    "inference-only mean of the same family; "
                    "values well above 1 that change with the client limit mean contention reshapes the cost ratios",
            "runs": len(concurrent_runs), "by_config": sensitivity(concurrent, families),
        },
        "use": "Pass to run-benchmarks.py with --cost-profile; the profile must stay byte-identical for the campaign.",
    }
    print(f"{'family':16} {'cost':>16}  source")
    for name_ in FAMILIES:
        print(f"{name_:16} {runner.pilot.readable('x_ns', costs[name_], 'cpu_lexical'):>16}  {sources[name_]}")
    if args.dry_run:
        return 0
    args.output_dir.mkdir(parents=True, exist_ok=True)
    target = args.output_dir / f"{name}.json"
    sidecar = args.output_dir / f"{name}.calibration.json"
    if (target.exists() or sidecar.exists()) and not args.force:
        print(f"error: {target.name} already exists; a frozen profile is never overwritten (use a new --name)",
              file=sys.stderr)
        return 2
    with target.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(json.dumps(profile, indent=2) + "\n")
    with sidecar.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(json.dumps(calibration, indent=2) + "\n")
    print(f"Wrote {target}\n      {sidecar}\nsha256 {runner.sha256_file(target)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
