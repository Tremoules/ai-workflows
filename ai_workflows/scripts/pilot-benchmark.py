#!/usr/bin/env python3
"""Build and run a serial, pilot-only workflow comparison."""

import argparse
import json
import random
import statistics
import subprocess
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
ENGINE = PROJECT / "engine"
EXECUTORS = ("sequential", "masterWorker", "forkJoin", "mapReducer")
TOKEN_FIELDS = ("prompt_tokens", "output_tokens")


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", choices=("T1", "T2"), default="T1")
    parser.add_argument("--rounds", type=positive, default=3)
    parser.add_argument("--workers", type=positive, default=4)
    parser.add_argument("--parallel-inference-limit", type=positive,
                        help="client limit for concurrent executors in the comparison (default 1)")
    parser.add_argument("--chunk-bytes", type=positive, help="T2 source bytes per chunk")
    parser.add_argument("--group-size", type=positive, help="T2 maximum reduction fan-in")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dataset", type=Path,
                        default=PROJECT / "data/examples/document-analysis")
    parser.add_argument("--output", type=Path, required=True,
                        help="new directory for pilot results")
    parser.add_argument("--ollama-url", default="http://localhost:11434")
    parser.add_argument("--model", default="qwen3:4b-instruct")
    parser.add_argument("--expect-residency", choices=("resident", "unloaded", "uncontrolled"),
                        default="uncontrolled")
    parser.add_argument("--sweep-executor", choices=EXECUTORS[1:])
    parser.add_argument("--inference-limits", nargs="+", type=positive)
    args = parser.parse_args()
    if args.chunk_bytes is not None and args.chunk_bytes < 4:
        parser.error("--chunk-bytes must be at least 4")
    if args.group_size is not None and args.group_size < 2:
        parser.error("--group-size must be at least 2")
    if bool(args.sweep_executor) != bool(args.inference_limits):
        parser.error("use --sweep-executor and --inference-limits together")
    if args.parallel_inference_limit is not None:
        if args.sweep_executor:
            parser.error("--parallel-inference-limit applies to executor comparisons only")
        if args.parallel_inference_limit > args.workers:
            parser.error("--parallel-inference-limit must not exceed --workers")
    if args.inference_limits and (
        1 not in args.inference_limits or max(args.inference_limits) > args.workers
        or len(set(args.inference_limits)) != len(args.inference_limits)
        or len(args.inference_limits) < 2
    ):
        parser.error("sweep limits must be unique, include 1, and range from 1 to --workers")
    return args


def configurations(args):
    if args.sweep_executor:
        return [(f"{args.sweep_executor}-limit-{limit}", args.sweep_executor, args.workers, limit)
                for limit in sorted(args.inference_limits)]
    limit = args.parallel_inference_limit or 1
    return [("sequential", "sequential", 1, 1),
            *((executor, executor, args.workers, limit) for executor in EXECUTORS[1:])]


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def run_case(binary, root, args, round_number, case):
    name, executor, workers, limit = case
    directory = root / f"round-{round_number:03d}" / name
    directory.mkdir(parents=True)
    command = [
        str(binary), "-metrics", "-executor", executor, "-topology", args.topology,
        "-policy", "fifo", "-workers", str(workers), "-inference-limit", str(limit),
        "-dataset", str(args.dataset.resolve()), "-output", str(directory),
        "-ollama-url", args.ollama_url, "-model", args.model,
    ]
    if args.chunk_bytes is not None:
        command.extend(["-chunk-bytes", str(args.chunk_bytes)])
    if args.group_size is not None:
        command.extend(["-group-size", str(args.group_size)])
    with (directory / "console.log").open("w", encoding="utf-8") as log:
        completed = subprocess.run(command, cwd=ENGINE, stdout=log, stderr=subprocess.STDOUT)
    attempt = {
        "case": name, "round": round_number, "command": command,
        "returncode": completed.returncode, "console": str((directory / "console.log").relative_to(root)),
        "issues": [], "warnings": [],
    }
    manifests = list(directory.glob("run-*/run.json"))
    if len(manifests) != 1:
        attempt["issues"].append(f"expected one manifest, found {len(manifests)}")
        return attempt
    manifest_path = manifests[0]
    attempt["manifest"] = str(manifest_path.relative_to(root))
    try:
        record = read_json(manifest_path)
        outcome = attempt["outcome"] = record["outcome"]
        metrics = record["metrics"]
        attempt["time_to_failure_ns"] = metrics["time_to_failure_ns"]
        if completed.returncode or outcome["workflow"] != "success" or outcome["persistence"] != "complete":
            attempt["issues"].append("workflow or artifact persistence did not succeed")
            return attempt
        if record["config"]["fixed"]["instrumentation"] != "task-and-request-wall-events-v1":
            raise ValueError("expected a measured run")
        makespan = metrics["workflow_makespan_ns"]
        if not isinstance(makespan, int) or makespan <= 0:
            raise ValueError("expected a positive workflow makespan")
        result = read_json(manifest_path.parent / "results.json")
        collect_observations(attempt, record, result, args.expect_residency)
        attempt["makespan_ns"] = makespan
    except (KeyError, TypeError, ValueError, OSError) as error:
        attempt["issues"].append(f"unusable artifacts: {error}")
    return attempt


def collect_observations(attempt, record, result, expected_residency):
    config, backend, metrics = (record[key] for key in ("config", "backend", "metrics"))
    resident = attempt["resident_before_workflow"] = backend["resident_before_workflow"]
    if expected_residency != "uncontrolled" and resident is not (expected_residency == "resident"):
        attempt["issues"].append(f"expected residency {expected_residency}, observed {resident}")
    elif resident is None:
        attempt["warnings"].append("model residency unavailable")
    attempt["controls"] = {
        "corpus": record["inputs"]["normalized_corpus_sha256"],
        "binary": record["software"]["binary_sha256"],
        "environment": record["environment"],
        "backend_version": backend["version"],
        "model_digest": backend["model_digest"],
        "inference": config["inference"],
        "lexical": config["lexical"],
        "workflow": {key: value for key, value in config["workflow"].items()
                     if key not in ("executor", "workers", "inference_limit")},
        "prompt_version": config["fixed"]["prompt_version"],
    }
    if backend["model_digest"] is None or backend["version"] is None:
        attempt["warnings"].append("Ollama version or model digest unavailable")
    attempt["workload"] = {
        "tasks_by_family": metrics["registered_by_family"],
        "http_attempts": metrics["http_attempts"],
        "accepted_responses": metrics["accepted_responses"],
        "assignments": sorted((item["document_id"], item["topic_id"])
                              for item in result["classification"]["assignments"]),
    }
    attempt["backend_usage"] = {
        name: metrics["backend_totals"].get(name)
        for name in (*TOKEN_FIELDS, "load_duration_ns")
    }
    for name in TOKEN_FIELDS:
        if complete_sum(attempt["backend_usage"][name]) is None:
            attempt["warnings"].append(f"{name} coverage incomplete")


def complete_sum(aggregate):
    if aggregate and aggregate["reported_requests"] == aggregate["total_requests"]:
        return aggregate["observed_sum"]
    return None


def differences(baseline, attempt):
    findings = []
    for group in ("controls", "workload"):
        findings.extend(f"{group}.{key}" for key, value in baseline[group].items()
                        if attempt[group][key] != value)
    if attempt["resident_before_workflow"] != baseline["resident_before_workflow"]:
        findings.append("model residency")
    for name in TOKEN_FIELDS:
        left, right = (complete_sum(run["backend_usage"][name]) for run in (baseline, attempt))
        if left is not None and right is not None and left != right:
            findings.append(name)
    return findings


def timing_stats(samples):
    quartiles = statistics.quantiles(samples, n=4, method="inclusive") if len(samples) >= 2 else None
    return {
        "median_ns": statistics.median(samples) if samples else None,
        "iqr_ns": quartiles[2] - quartiles[0] if quartiles else None,
    }


def summarize(cases, attempts):
    baseline_name = cases[0][0]
    baselines = {run["round"]: run for run in attempts if run["case"] == baseline_name}
    reference = next((run for run in baselines.values() if not run["issues"]), None)
    summary = {}
    for name, *_ in cases:
        runs = [run for run in attempts if run["case"] == name]
        matched = []
        for run in runs:
            baseline = baselines[run["round"]]
            if run["issues"] or baseline["issues"]:
                run["comparison"] = ["run or round baseline unavailable"]
                continue
            run["comparison"] = differences(baseline, run)
            if reference is not None and baseline is not reference:
                run["comparison"].extend(f"baseline changed since round {reference['round']}: {item}"
                                         for item in differences(reference, baseline))
            if not run["comparison"]:
                matched.append((baseline["makespan_ns"], run["makespan_ns"]))
        samples = [run["makespan_ns"] for run in runs if not run["issues"]]
        summary[name] = {
            "attempts": len(runs), "usable_runs": len(samples), "matched_rounds": len(matched),
            **timing_stats(samples),
            "matched_speedup": (statistics.median(base for base, _ in matched) /
                                statistics.median(value for _, value in matched)) if matched else None,
        }
    return summary


def main():
    args = parse_args()
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    binary = root / "ai-workflows"
    cases = configurations(args)
    rng = random.Random(args.seed)
    orders = [rng.sample(cases, len(cases)) for _ in range(args.rounds)]
    report = {
        "purpose": "pilot", "for_final_verdict": False, "seed": args.seed,
        "topology": args.topology, "expected_residency": args.expect_residency,
        "baseline": cases[0][0], "execution_order": [[case[0] for case in order] for order in orders],
        "attempts": [],
    }
    report_path = root / "pilot-summary.json"

    def save_report():
        temporary = report_path.with_suffix(".tmp")
        temporary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        temporary.replace(report_path)

    save_report()
    subprocess.run(["go", "build", "-o", str(binary), "./cmd/ai-workflows"], cwd=ENGINE, check=True)
    for number, order in enumerate(orders, 1):
        for case in order:
            print(f"Pilot round {number}/{args.rounds} · {case[0]}", flush=True)
            report["attempts"].append(run_case(binary, root, args, number, case))
            save_report()
    report["summary"] = summarize(cases, report["attempts"])
    save_report()
    print(f"Pilot results · {report_path}")
    return int(any(attempt["issues"] for attempt in report["attempts"]))


if __name__ == "__main__":
    raise SystemExit(main())
