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
POLICIES = ("fifo", "criticalPath")
TOKEN_FIELDS = ("prompt_tokens", "output_tokens")
BACKEND_FIELDS = ("prompt_tokens", "cached_prompt_tokens", "output_tokens",
                  "load_duration_ns", "prompt_duration_ns", "output_duration_ns")
# v1 records predate preparation spans and metrics.breakdown; their global
# timings stay comparable, and breakdown-only measurements are unavailable.
INSTRUMENTATION = ("task-and-request-wall-events-v1", "task-and-request-wall-events-v2")
VIEWS = ("cpu_lexical", "ollama", "global")


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", choices=("T1", "T2"), default="T1")
    parser.add_argument("--rounds", type=positive, default=3)
    parser.add_argument("--workers", type=positive, default=4)
    parser.add_argument("--parallel-inference-limit", type=positive,
                        help="client limit for concurrent executors in the comparison (default 1)")
    parser.add_argument("--policy", choices=POLICIES, default="fifo",
                        help="ready policy for concurrent cases; sequential always uses fifo")
    parser.add_argument("--cost-profile", type=Path,
                        help="frozen cost profile, required whenever criticalPath runs")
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
    parser.add_argument("--sweep-policy", choices=EXECUTORS[1:],
                        help="compare fifo and criticalPath on one concurrent executor")
    args = parser.parse_args(argv)
    if args.chunk_bytes is not None and args.chunk_bytes < 4:
        parser.error("--chunk-bytes must be at least 4")
    if args.group_size is not None and args.group_size < 2:
        parser.error("--group-size must be at least 2")
    if bool(args.sweep_executor) != bool(args.inference_limits):
        parser.error("use --sweep-executor and --inference-limits together")
    if args.sweep_executor and args.sweep_policy:
        parser.error("run --sweep-executor and --sweep-policy in separate pilot outputs")
    if args.parallel_inference_limit is not None:
        if args.sweep_executor:
            parser.error("--parallel-inference-limit applies to executor and policy comparisons only")
        if args.parallel_inference_limit > args.workers:
            parser.error("--parallel-inference-limit must not exceed --workers")
    if args.inference_limits and (
        1 not in args.inference_limits or max(args.inference_limits) > args.workers
        or len(set(args.inference_limits)) != len(args.inference_limits)
        or len(args.inference_limits) < 2
    ):
        parser.error("sweep limits must be unique, include 1, and range from 1 to --workers")
    if (args.policy == "criticalPath" or args.sweep_policy) and args.cost_profile is None:
        parser.error("criticalPath requires --cost-profile")
    return args


def case(name, executor, workers, limit, policy):
    return {"name": name, "executor": executor, "workers": workers,
            "inference_limit": limit, "policy": policy}


def configurations(args):
    if args.sweep_executor:
        return [case(f"{args.sweep_executor}-limit-{limit}", args.sweep_executor,
                     args.workers, limit, args.policy)
                for limit in sorted(args.inference_limits)]
    limit = args.parallel_inference_limit or 1
    if args.sweep_policy:
        return [case(f"{args.sweep_policy}-{policy}", args.sweep_policy, args.workers, limit, policy)
                for policy in POLICIES]
    # Sequential is always FIFO with one worker and one inference slot.
    return [case("sequential", "sequential", 1, 1, "fifo"),
            *(case(executor, executor, args.workers, limit, args.policy)
              for executor in EXECUTORS[1:])]


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def build_command(binary, args, spec, directory):
    command = [
        str(binary), "-metrics", "-executor", spec["executor"], "-topology", args.topology,
        "-policy", spec["policy"], "-workers", str(spec["workers"]),
        "-inference-limit", str(spec["inference_limit"]),
        "-dataset", str(args.dataset.resolve()), "-output", str(directory),
        "-ollama-url", args.ollama_url, "-model", args.model,
    ]
    if spec["policy"] == "criticalPath":
        command.extend(["-cost-profile", str(args.cost_profile.resolve())])
    if args.chunk_bytes is not None:
        command.extend(["-chunk-bytes", str(args.chunk_bytes)])
    if args.group_size is not None:
        command.extend(["-group-size", str(args.group_size)])
    return command


def run_case(binary, root, args, round_number, spec):
    name = spec["name"]
    directory = root / f"round-{round_number:03d}" / name
    directory.mkdir(parents=True)
    command = build_command(binary, args, spec, directory)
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
        evaluate_record(attempt, record, completed.returncode, manifest_path.parent, args.expect_residency)
    except (KeyError, TypeError, ValueError, OSError) as error:
        attempt["issues"].append(f"unusable artifacts: {error}")
    return attempt


def evaluate_record(attempt, record, returncode, run_directory, expected_residency):
    """Fill one attempt from a manifest; failures keep their partial views."""
    outcome = attempt["outcome"] = record["outcome"]
    metrics = record["metrics"]
    attempt["time_to_failure_ns"] = metrics["time_to_failure_ns"]
    instrumentation = record["config"]["fixed"]["instrumentation"]
    if instrumentation not in INSTRUMENTATION:
        raise ValueError(f"expected a measured run, found instrumentation {instrumentation!r}")
    attempt["configuration"] = configuration(record)
    attempt["views"] = extract_views(metrics)
    if returncode or outcome["workflow"] != "success" or outcome["persistence"] != "complete":
        attempt["issues"].append("workflow or artifact persistence did not succeed")
        return
    makespan = metrics["workflow_makespan_ns"]
    if not isinstance(makespan, int) or makespan <= 0:
        raise ValueError("expected a positive workflow makespan")
    result = read_json(run_directory / "results.json")
    collect_observations(attempt, record, result, expected_residency)
    attempt["makespan_ns"] = makespan


def configuration(record):
    """The effective configuration recorded by the run, for cross-output comparison."""
    config = record["config"]
    workflow = config["workflow"]
    profile = workflow.get("cost_profile") or {}
    return {
        "topology": workflow["topology"],
        "executor": workflow["executor"],
        "policy": workflow["policy"],
        "scheduler_policy": config.get("scheduler_policy"),
        "workers": config["workers"],
        # Effective admitted inference slots; application_inference_limit is the
        # concurrent-executor client limit and is null for sequential runs.
        "inference_limit": workflow["inference_limit"],
        "application_inference_limit": config.get("application_inference_limit"),
        "declared_server_parallelism": config.get("declared_server_parallelism"),
        "cost_profile": {"name": profile.get("name"), "sha256": profile.get("sha256")}
        if profile.get("sha256") else None,
        "instrumentation": config["fixed"]["instrumentation"],
    }


def path(value, *keys):
    for key in keys:
        if not isinstance(value, dict) or key not in value:
            return None
        value = value[key]
    return value


def complete_sum(aggregate):
    if aggregate and aggregate["reported_requests"] == aggregate["total_requests"]:
        return aggregate["observed_sum"]
    return None


def ratio(numerator, denominator, scale=1):
    if numerator is None or denominator is None or denominator <= 0:
        return None
    return numerator * scale / denominator


def extract_views(metrics):
    """Per-run values for the three views. None means unavailable, never zero."""
    b = metrics.get("breakdown")
    cpu = path(b, "cpu_lexical")
    cpu_total = path(cpu, "tasks", "total")
    prep = path(cpu, "preparation_detail") or {}
    ollama = path(b, "ollama")
    inference = path(ollama, "inference_tasks", "total")
    client = path(ollama, "client", "total")
    http = path(ollama, "client", "http_intervals")
    backend = metrics.get("backend_totals") or {}
    totals = {name: complete_sum(backend.get(name)) for name in BACKEND_FIELDS}
    return {
        "cpu_lexical": {
            "cpu_tasks": path(cpu_total, "registered"),
            "task_run_wall_sum_ns": path(cpu, "task_run_wall_sum_ns"),
            "task_run_active_wall_ns": path(cpu, "task_run_active_wall_ns"),
            "task_run_span_ns": path(cpu, "task_run_span_ns"),
            "peak_concurrent_tasks": path(cpu, "peak_concurrent_tasks"),
            "task_run_p50_ns": path(cpu_total, "run_ns", "p50_ns"),
            "task_run_p95_ns": path(cpu_total, "run_ns", "p95_ns"),
            "ready_to_dispatch_p95_ns": path(cpu_total, "ready_to_dispatch_ns", "p95_ns"),
            "dispatch_to_start_p95_ns": path(cpu_total, "dispatch_to_start_ns", "p95_ns"),
            "source_lexical_ready_ns": path(cpu, "source_lexical_ready_ns"),
            "lexical_report_ready_ns": path(cpu, "lexical_report_ready_ns"),
            "lexical_prepare_sum_ns": path(prep, "lexical_prepare", "elapsed_ns", "sum_ns"),
            "lexical_prepare_p50_ns": path(prep, "lexical_prepare", "elapsed_ns", "p50_ns"),
            "t2_document_plan_sum_ns": path(prep, "t2_document_plan", "elapsed_ns", "sum_ns"),
            "t2_document_plan_p50_ns": path(prep, "t2_document_plan", "elapsed_ns", "p50_ns"),
        },
        "ollama": {
            "inference_tasks": path(inference, "registered"),
            "inference_task_run_p50_ns": path(inference, "run_ns", "p50_ns"),
            "inference_task_run_p95_ns": path(inference, "run_ns", "p95_ns"),
            "inference_ready_to_dispatch_p95_ns": path(inference, "ready_to_dispatch_ns", "p95_ns"),
            "inference_capacity_wait_sum_ns": path(inference, "inference_capacity_wait_ns", "sum_ns"),
            "client_calls": path(client, "calls"),
            "http_attempts": metrics.get("http_attempts"),
            "local_rejections": metrics.get("local_request_rejections"),
            "accepted_responses": metrics.get("accepted_responses"),
            "unsuccessful_attempts": path(client, "unsuccessful_attempts"),
            "client_elapsed_p50_ns": path(client, "client_elapsed_ns", "p50_ns"),
            "client_elapsed_p95_ns": path(client, "client_elapsed_ns", "p95_ns"),
            "http_elapsed_p50_ns": path(client, "http_elapsed_ns", "p50_ns"),
            "http_elapsed_p95_ns": path(client, "http_elapsed_ns", "p95_ns"),
            "http_active_wall_ns": path(http, "active_wall_ns"),
            "http_span_ns": path(http, "span_ns"),
            "http_peak_in_flight": path(http, "peak_concurrent"),
            **{f"backend_{name}": value for name, value in totals.items()},
            # Named denominators; both require complete coverage and a positive denominator.
            "cached_prompt_tokens_per_prompt_token": ratio(totals["cached_prompt_tokens"],
                                                            totals["prompt_tokens"]),
            "output_tokens_per_backend_eval_s": ratio(totals["output_tokens"],
                                                      totals["output_duration_ns"], 1e9),
        },
        "global": {
            "workflow_makespan_ns": metrics.get("workflow_makespan_ns"),
            "time_to_failure_ns": metrics.get("time_to_failure_ns"),
            "setup_ns": metrics.get("setup_ns"),
            "artifact_save_ns": metrics.get("artifact_save_ns"),
            "workers_joined_ns": metrics.get("workers_joined_ns"),
            "topic_summaries_ready_ns": metrics.get("topic_summaries_ready_ns"),
            "registered_tasks": metrics.get("registered_tasks"),
            "completed_tasks": metrics.get("completed_tasks"),
            "compared_pairs": metrics.get("compared_pairs"),
            "validated_assignments": metrics.get("validated_assignments"),
            "cpu_task_active_wall_ns": path(b, "global", "cpu_task_active_wall_ns"),
            "http_active_wall_ns": path(b, "global", "http_active_wall_ns"),
        },
    }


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
        # Varied per case and recorded in attempt["configuration"] instead.
        "workflow": {key: value for key, value in config["workflow"].items()
                     if key not in ("executor", "workers", "inference_limit", "policy", "cost_profile")},
        "prompt_version": config["fixed"]["prompt_version"],
        "instrumentation": config["fixed"]["instrumentation"],
        "declared_server_parallelism": config.get("declared_server_parallelism"),
    }
    if backend["model_digest"] is None or backend["version"] is None:
        attempt["warnings"].append("Ollama version or model digest unavailable")
    attempt["workload"] = {
        "tasks_by_family": metrics["registered_by_family"],
        "http_attempts": metrics["http_attempts"],
        "accepted_responses": metrics["accepted_responses"],
        "assignments": sorted((item["document_id"], item["topic_id"])
                              for item in result["classification"]["assignments"]),
        "prompt_sha256": sorted(request["prompt_sha256"] for request in metrics.get("requests") or []),
    }
    attempt["backend_usage"] = {
        name: metrics["backend_totals"].get(name)
        for name in (*TOKEN_FIELDS, "cached_prompt_tokens", "load_duration_ns")
    }
    for name in TOKEN_FIELDS:
        if complete_sum(attempt["backend_usage"][name]) is None:
            attempt["warnings"].append(f"{name} coverage incomplete")


def differences(baseline, attempt):
    """Workload differences that make a timing ratio compare different work."""
    findings = []
    for group in ("controls", "workload"):
        findings.extend(f"{group}.{key}" for key, value in baseline[group].items()
                        if attempt[group].get(key) != value)
    if attempt["resident_before_workflow"] != baseline["resident_before_workflow"]:
        findings.append("model residency")
    for name in TOKEN_FIELDS:
        left, right = (complete_sum(run["backend_usage"][name]) for run in (baseline, attempt))
        if left is not None and right is not None and left != right:
            findings.append(name)
    return findings


def audit_notes(baseline, attempt):
    """Differences that a scheduler may legitimately cause; kept visible, not excluded."""
    left, right = (complete_sum(run["backend_usage"].get("cached_prompt_tokens"))
                   for run in (baseline, attempt))
    if left is not None and right is not None and left != right:
        return ["cached_prompt_tokens"]
    return []


def timing_stats(samples):
    quartiles = statistics.quantiles(samples, n=4, method="inclusive") if len(samples) >= 2 else None
    return {
        "median_ns": statistics.median(samples) if samples else None,
        "iqr_ns": quartiles[2] - quartiles[0] if quartiles else None,
    }


def per_run_stats(values):
    """Median and IQR across per-run values; unavailable runs are excluded."""
    samples = [value for value in values if value is not None]
    stats = timing_stats(samples)
    return {"usable_runs": len(samples), "median_of_runs": stats["median_ns"],
            "iqr_of_runs": stats["iqr_ns"]}


def view_summary(runs):
    summary = {}
    for view in VIEWS:
        names = []
        for run in runs:
            names.extend(name for name in run["views"][view] if name not in names)
        summary[view] = {name: per_run_stats([run["views"][view].get(name) for run in runs])
                         for name in names}
    return summary


def summarize(cases, attempts):
    baseline_name = cases[0]["name"]
    baselines = {run["round"]: run for run in attempts if run["case"] == baseline_name}
    reference = next((run for run in baselines.values() if not run["issues"]), None)
    summary = {}
    for spec in cases:
        name = spec["name"]
        runs = [run for run in attempts if run["case"] == name]
        matched = []
        for run in runs:
            baseline = baselines.get(run["round"])
            if run["issues"] or baseline is None or baseline["issues"]:
                run["comparison"] = ["run or round baseline unavailable"]
                continue
            run["comparison"] = differences(baseline, run)
            run["audit"] = audit_notes(baseline, run)
            if reference is not None and baseline is not reference:
                run["comparison"].extend(f"baseline changed since round {reference['round']}: {item}"
                                         for item in differences(reference, baseline))
            if not run["comparison"]:
                matched.append((baseline["makespan_ns"], run["makespan_ns"]))
        usable = [run for run in runs if not run["issues"]]
        samples = [run["makespan_ns"] for run in usable]
        summary[name] = {
            "attempts": len(runs), "usable_runs": len(samples), "matched_rounds": len(matched),
            **timing_stats(samples),
            "matched_speedup": (statistics.median(base for base, _ in matched) /
                                statistics.median(value for _, value in matched)) if matched else None,
            "configuration": next((run["configuration"] for run in usable), spec),
            "flagged_rounds": sum(1 for run in runs if run.get("comparison")
                                  and run["comparison"] != ["run or round baseline unavailable"]),
            "views": view_summary(usable),
        }
    return summary


def readable(name, value, view):
    """ns stay in JSON; display CPU in µs/ms and Ollama/global in ms/s."""
    if value is None:
        return "n/a"
    if not name.endswith("_ns"):
        if isinstance(value, float) and not value.is_integer():
            return f"{value:,.3f}"
        return f"{int(value):,}"
    if view == "cpu_lexical":
        return f"{value / 1e3:.3f} µs" if abs(value) < 1e6 else f"{value / 1e6:.3f} ms"
    return f"{value / 1e6:.3f} ms" if abs(value) < 1e9 else f"{value / 1e9:.3f} s"


def markdown(report):
    summary = report["summary"]
    names = list(summary)
    lines = [f"# Pilot summary ({report['topology']})", "",
             "Pilot only, not a final verdict. Each cell is the median of per-run values "
             "[IQR] (usable runs); `n/a` means unavailable, never zero. Views overlap in "
             "time and are not additive parts of makespan.", "",
             "## Configurations", "",
             "| Case | Topology | Executor | Policy | Workers | Inference limit | Server parallelism | Cost profile | Instrumentation |",
             "|---|---|---|---|---|---|---|---|---|"]
    for name in names:
        c = summary[name]["configuration"]
        profile = (c.get("cost_profile") or {}).get("name") if isinstance(c.get("cost_profile"), dict) else None
        limit = c.get("inference_limit")
        cells = (name, c.get("topology", report["topology"]), c.get("executor"), c.get("policy"),
                 c.get("workers"), limit, c.get("declared_server_parallelism"), profile,
                 c.get("instrumentation"))
        lines.append("| " + " | ".join("n/a" if cell is None else str(cell) for cell in cells) + " |")
    for view, title in zip(VIEWS, ("CPU/lexical", "Ollama", "Global")):
        lines += ["", f"## {title}", "", "| Metric | " + " | ".join(names) + " |",
                  "|---|" + "---|" * len(names)]
        metrics = []
        for name in names:
            metrics.extend(m for m in summary[name]["views"][view] if m not in metrics)
        for metric in metrics:
            cells = []
            for name in names:
                stats = summary[name]["views"][view].get(metric) or per_run_stats([])
                cell = readable(metric, stats["median_of_runs"], view)
                if stats["iqr_of_runs"] is not None:
                    cell += f" [{readable(metric, stats['iqr_of_runs'], view)}]"
                cells.append(f"{cell} ({stats['usable_runs']})")
            lines.append(f"| {metric} | " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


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
        "cost_profile": str(args.cost_profile.resolve()) if args.cost_profile else None,
        "cases": cases,
        "baseline": cases[0]["name"], "execution_order": [[spec["name"] for spec in order] for order in orders],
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
        for spec in order:
            print(f"Pilot round {number}/{args.rounds} · {spec['name']}", flush=True)
            report["attempts"].append(run_case(binary, root, args, number, spec))
            save_report()
    report["summary"] = summarize(cases, report["attempts"])
    save_report()
    (root / "pilot-summary.md").write_text(markdown(report), encoding="utf-8")
    print(f"Pilot results · {report_path}")
    return int(any(attempt["issues"] for attempt in report["attempts"]))


if __name__ == "__main__":
    raise SystemExit(main())
