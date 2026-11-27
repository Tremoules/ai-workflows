#!/usr/bin/env python3
"""Execute, checkpoint, and resume a full benchmark campaign.

Each campaign lives in output/benchmarks/<campaign-id>/ with campaign.json,
schedule.json, sessions.jsonl, warmups/, runs/, and an atomically rebuilt
runs.csv. One Go process runs at a time; Python only waits for it. Standard
library only, so the runner works without the analysis venv.
"""

import argparse
import csv
import datetime as dt
import hashlib
import importlib.util
import io
import json
import os
import platform
import random
import re
import socket
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
ENGINE = PROJECT / "engine"
_spec = importlib.util.spec_from_file_location("pilot_benchmark", Path(__file__).with_name("pilot-benchmark.py"))
pilot = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pilot)

CAMPAIGN_SCHEMA = 1
MIN_CAMPAIGN_REPETITIONS = 30
CONCURRENT_EXECUTORS = pilot.EXECUTORS[1:]
MEASURED_INSTRUMENTATION = "task-and-request-wall-events-v2"
VIEW_PREFIX = {"cpu_lexical": "cpu", "ollama": "ollama", "global": "global"}
FINAL_STATUSES = ("completed", "timeout")
RANKING_RULE = ("Lowest median workflow_makespan_ns among configurations with at least the target "
                "number of usable runs that meet the reliability and quality criteria. Report the "
                "paired comparison between leaders; if its 95% CI includes 1, report the lowest observed "
                "median without declaring a winner.")


class CampaignError(RuntimeError):
    """A condition that stops the campaign before or between runs."""


# ---------------------------------------------------------------- utilities

def utc_now():
    return dt.datetime.now(dt.timezone.utc)


def iso(moment):
    return moment.isoformat().replace("+00:00", "Z")


def write_json_atomic(target, payload):
    target = Path(target)
    temporary = target.with_name(target.name + ".tmp")
    temporary.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, target)


def write_text_atomic(target, text):
    target = Path(target)
    temporary = target.with_name(target.name + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        handle.write(text)
    os.replace(temporary, target)


def append_jsonl(target, payload):
    with Path(target).open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload) + "\n")


def sha256_file(target):
    digest = hashlib.sha256()
    with Path(target).open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def fingerprint_dataset(directory):
    """sha256 over sorted relative paths and bytes of every input the campaign depends on."""
    directory = Path(directory)
    files = [directory / "topics.json", *sorted((directory / "documents").glob("*.txt"))]
    key = directory / "expected_assignments.json"
    if key.exists():
        files.append(key)
    digest = hashlib.sha256()
    inventory = []
    for item in files:
        relative = item.relative_to(directory).as_posix()
        data = item.read_bytes()
        digest.update(relative.encode() + b"\0" + hashlib.sha256(data).digest())
        inventory.append({"path": relative, "bytes": len(data)})
    return {"sha256": digest.hexdigest(), "files": len(inventory),
            "documents": sum(1 for item in inventory if item["path"].startswith("documents/")),
            "answer_key": key.exists()}


_DURATION = re.compile(r"(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)")
_UNITS = {"ns": 1e-9, "us": 1e-6, "µs": 1e-6, "ms": 1e-3, "s": 1, "m": 60, "h": 3600}


def go_duration_seconds(text):
    """Parse a Go duration string such as 5m, 90s, or 5m0s."""
    text = str(text).strip()
    parts = _DURATION.findall(text)
    if not parts or "".join(number + unit for number, unit in parts) != text:
        raise ValueError(f"invalid Go duration {text!r}")
    return sum(float(number) * _UNITS[unit] for number, unit in parts)


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def non_negative(value):
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("expected a non-negative integer")
    return number


def duration(value):
    try:
        go_duration_seconds(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from None
    return value


# ---------------------------------------------------------------- arguments

def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_argument_group("mode")
    mode.add_argument("--purpose", choices=("campaign", "pilot", "smoke"), default="campaign")
    mode.add_argument("--dry-run", action="store_true", help="print the matrix, run count and ETA; write nothing")
    mode.add_argument("--resume", type=Path, metavar="CAMPAIGN_DIR")
    mode.add_argument("--export-only", type=Path, metavar="CAMPAIGN_DIR", help="rebuild runs.csv and exit")
    mode.add_argument("--allow-backend-change", action="store_true",
                      help="on resume, accept a different Ollama version (recorded); a model digest change is always refused")
    run = parser.add_argument_group("workload and backend")
    run.add_argument("--dataset", type=Path)
    run.add_argument("--model", default="qwen3:4b-instruct")
    # 127.0.0.1, not localhost: on hosts where localhost resolves to ::1 first and Ollama
    # listens on IPv4 only, each Python probe would wait about 2 s before falling back.
    run.add_argument("--ollama-url", default="http://127.0.0.1:11434")
    run.add_argument("--context", type=positive, default=8192)
    run.add_argument("--max-tokens", type=positive, default=1024)
    run.add_argument("--think", choices=("true", "false"),
                     help="reasoning mode sent with every request; omitted (model default) when not given")
    run.add_argument("--timeout", type=duration, default="5m", help="per model request, passed to Go")
    run.add_argument("--run-timeout", type=duration,
                     help="kill a Go invocation after this long (default max(30m, 6 x --timeout))")
    run.add_argument("--declared-server-parallelism",
                     help="operator-declared OLLAMA_NUM_PARALLEL (integer or 'unknown'); required for new campaigns")
    run.add_argument("--server-observation", help="free-text server-side observation, stored separately")
    run.add_argument("--cost-profile", type=Path, help="frozen profile; required when criticalPath is in the matrix")
    run.add_argument("--chunk-bytes", type=positive)
    run.add_argument("--classification-bytes", type=positive)
    run.add_argument("--group-size", type=positive)
    run.add_argument("--gomaxprocs", type=positive, default=8, help="Go CPU budget for every child")
    matrix = parser.add_argument_group("matrix")
    matrix.add_argument("--topologies", nargs="+", choices=("T1", "T2"), default=["T1", "T2"])
    matrix.add_argument("--executors", nargs="+", choices=CONCURRENT_EXECUTORS, default=list(CONCURRENT_EXECUTORS))
    matrix.add_argument("--policies", nargs="+", choices=pilot.POLICIES, default=list(pilot.POLICIES))
    matrix.add_argument("--workers", nargs="+", type=positive, default=[4, 7, 8, 16])
    matrix.add_argument("--inference-limits", nargs="+", type=positive, default=[1])
    matrix.add_argument("--include-saturation-controls", action="store_true",
                        help="run cells with inference limit > workers, tagged saturation_control")
    protocol = parser.add_argument_group("protocol")
    protocol.add_argument("--repetitions", type=positive, default=MIN_CAMPAIGN_REPETITIONS)
    protocol.add_argument("--supplemental-cap", type=non_negative, default=5,
                          help="maximum supplemental rounds to reach the repetition target")
    protocol.add_argument("--seed", type=int, default=42)
    protocol.add_argument("--warmup", choices=("sequential", "max-concurrency", "both", "none"), default="both")
    protocol.add_argument("--expect-residency", choices=("resident", "uncontrolled"),
                          help="default resident, except uncontrolled for smoke")
    protocol.add_argument("--max-failure-rate", type=float, default=0.0,
                          help="ranking reliability criterion, declared before data collection")
    protocol.add_argument("--min-accuracy", type=float,
                          help="optional ranking quality criterion on assignment accuracy")
    protocol.add_argument("--backend-wait", type=positive, default=600,
                          help="seconds to wait for an unreachable backend before stopping")
    output = parser.add_argument_group("output")
    output.add_argument("--campaign-id")
    output.add_argument("--output-root", type=Path, default=PROJECT / "output" / "benchmarks")
    output.add_argument("--eta-from", type=Path, help="runs.csv from a pilot campaign, for --dry-run")
    output.add_argument("--seconds-per-run", type=float, default=30.0, help="ETA fallback for --dry-run")
    args = parser.parse_args(argv)

    if args.resume or args.export_only:
        return args
    if args.dataset is None:
        parser.error("--dataset is required")
    if args.purpose == "campaign" and args.repetitions < MIN_CAMPAIGN_REPETITIONS:
        parser.error(f"a full campaign needs --repetitions >= {MIN_CAMPAIGN_REPETITIONS}; use --purpose pilot or smoke")
    if args.purpose == "campaign" and args.warmup == "none":
        parser.error("a full campaign requires a warm-up")
    if args.max_tokens >= args.context:
        parser.error("--max-tokens must be smaller than --context")
    if args.chunk_bytes is not None and args.chunk_bytes < 4:
        parser.error("--chunk-bytes must be at least 4")
    if args.group_size is not None and args.group_size < 2:
        parser.error("--group-size must be at least 2")
    for name in ("topologies", "executors", "policies", "workers", "inference_limits"):
        values = getattr(args, name)
        if len(set(values)) != len(values):
            parser.error(f"--{name.replace('_', '-')} has duplicates")
    if "criticalPath" in args.policies and args.cost_profile is None:
        parser.error("criticalPath requires --cost-profile")
    if not args.dry_run:
        if args.declared_server_parallelism is None:
            parser.error("--declared-server-parallelism is required (an integer or 'unknown')")
        if args.declared_server_parallelism != "unknown":
            try:
                positive(args.declared_server_parallelism)
            except (ValueError, argparse.ArgumentTypeError):
                parser.error("--declared-server-parallelism must be a positive integer or 'unknown'")
    if args.expect_residency is None:
        args.expect_residency = "uncontrolled" if args.purpose == "smoke" else "resident"
    return args


def settings_from_args(args):
    timeout_s = go_duration_seconds(args.timeout)
    run_timeout = args.run_timeout or f"{int(max(1800, 6 * timeout_s))}s"
    parallelism = args.declared_server_parallelism
    return {
        "dataset": str(args.dataset.resolve()),
        "model": args.model, "ollama_url": args.ollama_url.rstrip("/"),
        "context": args.context, "max_tokens": args.max_tokens,
        "think": None if args.think is None else args.think == "true",
        "timeout": args.timeout, "timeout_s": timeout_s,
        "run_timeout": run_timeout, "run_timeout_s": go_duration_seconds(run_timeout),
        "declared_server_parallelism": int(parallelism) if parallelism not in (None, "unknown") else parallelism,
        "server_observation": args.server_observation,
        "cost_profile": str(args.cost_profile.resolve()) if args.cost_profile else None,
        "chunk_bytes": args.chunk_bytes, "classification_bytes": args.classification_bytes,
        "group_size": args.group_size, "gomaxprocs": args.gomaxprocs,
        "topologies": list(args.topologies), "executors": list(args.executors),
        "policies": list(args.policies), "workers": sorted(args.workers),
        "inference_limits": sorted(args.inference_limits),
        "include_saturation_controls": args.include_saturation_controls,
        "repetitions": args.repetitions, "supplemental_cap": args.supplemental_cap,
        "seed": args.seed, "warmup": args.warmup, "expect_residency": args.expect_residency,
        "backend_wait_s": args.backend_wait,
    }


# ---------------------------------------------------------------- matrix and schedule

def config_id(topology, executor, policy, workers, limit):
    return f"{topology}-{executor}-{policy}-p{workers}-c{limit}"


def make_config(topology, executor, policy, workers, limit, role):
    return {"config_id": config_id(topology, executor, policy, workers, limit), "topology": topology,
            "executor": executor, "policy": policy, "workers": workers, "inference_limit": limit,
            "role": role}


def expand_matrix(settings):
    """Planned configurations plus every excluded cell with its reason."""
    configs, excluded = [], []
    for topology in settings["topologies"]:
        configs.append(make_config(topology, "sequential", "fifo", 1, 1, "baseline"))
        for executor in settings["executors"]:
            for policy in settings["policies"]:
                for workers in settings["workers"]:
                    for limit in settings["inference_limits"]:
                        role = "concurrent"
                        if limit > workers:
                            if not settings["include_saturation_controls"]:
                                excluded.append({
                                    "config_id": config_id(topology, executor, policy, workers, limit),
                                    "reason": "workers < client inference limit (rule: workers >= limit)"})
                                continue
                            role = "saturation_control"
                        configs.append(make_config(topology, executor, policy, workers, limit, role))
    return configs, excluded


def make_round(round_number, config_ids, seed, supplemental=False):
    rng = random.Random(f"{seed}:{round_number}")
    order = rng.sample(list(config_ids), len(config_ids))
    return [{"slot_id": f"r{round_number:03d}-s{position:03d}", "round": round_number,
             "config_id": cid, "supplemental": supplemental}
            for position, cid in enumerate(order, 1)]


def make_schedule(configs, repetitions, seed):
    ids = [config["config_id"] for config in configs]
    return [slot for number in range(1, repetitions + 1) for slot in make_round(number, ids, seed)]


# ---------------------------------------------------------------- backend probes

def ollama_get(base, path, timeout=3.0):
    with urllib.request.urlopen(base + path, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def canonical_tag(tag):
    last = tag.rsplit("/", 1)[-1]
    return tag if ":" in last else tag + ":latest"


def probe_backend(base, model):
    """Read-only probe; never loads or unloads a model."""
    result = {"reachable": False, "version": None, "installed": False, "model_digest": None,
              "quantization": None, "resident": None, "size_vram_bytes": None, "observed_at": iso(utc_now())}
    try:
        result["version"] = ollama_get(base, "/api/version").get("version")
        result["reachable"] = True
        for item in ollama_get(base, "/api/tags").get("models", []):
            if canonical_tag(model) in (canonical_tag(item.get("name", "")), canonical_tag(item.get("model", ""))):
                result.update(installed=True, model_digest=item.get("digest"),
                              quantization=(item.get("details") or {}).get("quantization_level"))
                break
        running = ollama_get(base, "/api/ps").get("models")
        if running is not None:
            result["resident"] = False
            for item in running:
                if canonical_tag(model) in (canonical_tag(item.get("name", "")), canonical_tag(item.get("model", ""))):
                    result.update(resident=True, size_vram_bytes=item.get("size_vram"))
                    break
    except (urllib.error.URLError, OSError, ValueError) as error:
        result["error"] = str(error)
    return result


# ---------------------------------------------------------------- go invocation

def binary_name():
    return "ai-workflows.exe" if os.name == "nt" else "ai-workflows"


def build_binary(campaign_dir):
    target = Path(campaign_dir) / "bin" / binary_name()
    target.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["go", "build", "-o", str(target), "./cmd/ai-workflows"], cwd=ENGINE, check=True)
    return target


def go_version():
    try:
        return subprocess.run(["go", "version"], capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def build_command(binary, settings, config, directory):
    command = [
        str(binary), "-metrics", "-executor", config["executor"], "-topology", config["topology"],
        "-policy", config["policy"], "-workers", str(config["workers"]),
        "-inference-limit", str(config["inference_limit"]),
        "-dataset", settings["dataset"], "-output", str(directory),
        "-ollama-url", settings["ollama_url"], "-model", settings["model"],
        "-context", str(settings["context"]), "-max-tokens", str(settings["max_tokens"]),
        "-timeout", settings["timeout"],
    ]
    if settings.get("think") is not None:
        command += ["-think", "true" if settings["think"] else "false"]
    if config["policy"] == "criticalPath":
        command += ["-cost-profile", settings["cost_profile"]]
    for flag, key in (("-chunk-bytes", "chunk_bytes"), ("-classification-bytes", "classification_bytes"),
                      ("-group-size", "group_size")):
        if settings.get(key) is not None:
            command += [flag, str(settings[key])]
    return command


def child_environment(settings):
    environment = dict(os.environ)
    environment["GOMAXPROCS"] = str(settings["gomaxprocs"])
    return environment


def run_child(command, log_path, environment, timeout_s):
    """Run Go with output redirected to the log; returns status, return code, and wall ns."""
    cpu_before = time.process_time_ns()
    with Path(log_path).open("w", encoding="utf-8") as log:
        started = time.perf_counter_ns()
        try:
            process = subprocess.Popen(command, cwd=ENGINE, stdout=log, stderr=subprocess.STDOUT, env=environment)
        except OSError as error:
            log.write(f"launch error: {error}\n")
            return {"status": "launch_error", "returncode": None, "child_wall_ns": None,
                    "harness_cpu_ns": time.process_time_ns() - cpu_before}
        status = "completed"
        try:
            returncode = process.wait(timeout=timeout_s)
        except subprocess.TimeoutExpired:
            status = "timeout"
            process.kill()
            returncode = process.wait()
        except KeyboardInterrupt:
            # Go receives the same console interrupt and finalizes its manifest as canceled.
            status = "interrupted"
            try:
                returncode = process.wait(timeout=15)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                process.kill()
                returncode = process.wait()
        wall = time.perf_counter_ns() - started
    return {"status": status, "returncode": returncode, "child_wall_ns": wall,
            "harness_cpu_ns": time.process_time_ns() - cpu_before}


# ---------------------------------------------------------------- evaluation

def load_answer_key(dataset):
    key = Path(dataset) / "expected_assignments.json"
    if not key.exists():
        return None
    data = json.loads(key.read_text(encoding="utf-8"))
    return {item["document_id"]: item["topic_id"] for item in data["assignments"]}


def quality(record, result, answer_key):
    """Answer-key accuracy and output completeness; never part of technical usability."""
    out = {"assignments_correct": None, "assignments_total": None, "assignment_accuracy": None,
           "output_complete": None}
    if result is None:
        return out
    assignments = {item["document_id"]: item["topic_id"] for item in result["classification"]["assignments"]}
    documents = record.get("inputs", {}).get("documents")
    expected_documents = len(documents) if isinstance(documents, list) else documents
    summaries = result.get("topic_summaries") or []
    out["output_complete"] = (expected_documents is not None and len(assignments) == expected_documents
                              and bool(summaries) and all(str(item.get("text", "")).strip() for item in summaries)
                              and bool(str(result.get("report", "")).strip()))
    if answer_key:
        out["assignments_total"] = len(answer_key)
        out["assignments_correct"] = sum(1 for doc, topic in answer_key.items() if assignments.get(doc) == topic)
        out["assignment_accuracy"] = out["assignments_correct"] / len(answer_key)
    return out


def find_manifests(directory):
    return sorted(Path(directory).glob("run-*/run.json"))


def evaluate_attempt(campaign, config, directory, returncode):
    """Usability verdict plus every per-run observation the CSV needs."""
    settings = campaign["settings"]
    verdict = {"usable": False, "issues": [], "warnings": [], "manifest": None, "results": None}
    manifests = find_manifests(directory)
    if len(manifests) != 1:
        verdict["issues"].append(f"expected one manifest, found {len(manifests)}")
        return verdict
    manifest = manifests[0]
    verdict["manifest"] = manifest.relative_to(directory).as_posix()
    attempt = {"issues": [], "warnings": []}
    try:
        record = pilot.read_json(manifest)
        pilot.evaluate_record(attempt, record, 1 if returncode is None else returncode,
                              manifest.parent, settings["expect_residency"])
    except (KeyError, TypeError, ValueError, OSError) as error:
        verdict["issues"].append(f"unusable artifacts: {error}")
        return verdict
    if returncode:
        attempt["issues"].insert(0, f"exit status {returncode}")
    verdict["issues"].extend(attempt["issues"])
    verdict["warnings"].extend(attempt["warnings"])
    if (manifest.parent / "results.json").exists():
        verdict["results"] = (manifest.parent / "results.json").relative_to(directory).as_posix()
    config_record = record["config"]
    workflow = config_record["workflow"]
    if config_record["fixed"]["instrumentation"] != MEASURED_INSTRUMENTATION:
        verdict["issues"].append(f"instrumentation {config_record['fixed']['instrumentation']} is not measured v2")
    planned = {"executor": config["executor"], "topology": config["topology"], "policy": config["policy"],
               "workers": config["workers"], "inference_limit": config["inference_limit"]}
    for key, value in planned.items():
        if workflow.get(key) != value:
            verdict["issues"].append(f"config mismatch: {key}={workflow.get(key)!r}, planned {value!r}")
    inference = config_record["inference"]
    for key in ("model", "context", "max_tokens"):
        if inference.get(key) != settings[key]:
            verdict["issues"].append(f"generation mismatch: {key}")
    # Campaigns created before the think setting existed never sent it.
    if inference.get("think") != settings.get("think"):
        verdict["issues"].append("generation mismatch: think")
    try:
        if go_duration_seconds(inference.get("timeout")) != settings["timeout_s"]:
            verdict["issues"].append("generation mismatch: timeout")
    except ValueError:
        verdict["issues"].append("generation mismatch: timeout")
    if record["software"].get("binary_sha256") != campaign["binary"]["sha256"]:
        verdict["issues"].append("binary hash differs from campaign build")
    if record["environment"].get("gomaxprocs") != settings["gomaxprocs"]:
        verdict["issues"].append(f"GOMAXPROCS {record['environment'].get('gomaxprocs')} != {settings['gomaxprocs']}")
    if record["backend"].get("model_digest") != campaign["backend"]["model_digest"]:
        verdict["issues"].append("model digest differs from campaign preflight")
    if config["policy"] == "criticalPath":
        if (workflow.get("cost_profile") or {}).get("sha256") != campaign["fingerprints"]["cost_profile_sha256"]:
            verdict["issues"].append("cost profile hash differs from campaign")
    controls = attempt.get("controls")
    reference = campaign.get("reference_controls", {}).get(config["topology"])
    if controls is not None and reference is not None:
        for key, value in reference.items():
            if controls.get(key) != value:
                verdict["issues"].append(f"control mismatch: {key}")
    verdict["usable"] = not verdict["issues"]
    verdict["controls"] = controls
    return verdict


# ---------------------------------------------------------------- CSV export

def view_columns():
    empty = pilot.extract_views({})
    return [f"{VIEW_PREFIX[view]}_{name}" for view in pilot.VIEWS for name in empty[view]]


HEAD_COLUMNS = [
    "campaign_id", "purpose", "session_id", "run_index", "round", "slot_id", "attempt", "config_id", "role",
    "supplemental", "topology", "executor", "policy", "workers", "inference_limit",
    "declared_server_parallelism", "gomaxprocs", "model", "think", "status", "returncode", "workflow_outcome",
    "persistence_outcome", "usable", "issues", "warnings", "started_at", "finished_at", "child_wall_ns",
    "harness_cpu_ns", "resident_before_workflow", "resident_size_vram_bytes", "model_digest",
    "backend_version", "binary_sha256", "corpus_sha256",
]
COVERAGE_COLUMNS = [f"backend_{name}_{part}" for name in pilot.BACKEND_FIELDS for part in ("reported", "total")]
TAIL_COLUMNS = ["registered_tasks_by_family", "assignments_correct", "assignments_total", "assignment_accuracy",
                "output_complete", "run_json", "results_json", "console_log"]


def csv_columns():
    return HEAD_COLUMNS + view_columns() + COVERAGE_COLUMNS + TAIL_COLUMNS


def cell(value):
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True, separators=(",", ":"))
    return str(value)


def attempt_row(campaign_dir, campaign, attempt, answer_key):
    directory = Path(campaign_dir) / attempt["directory"]
    config = campaign["configs_by_id"][attempt["config_id"]]
    row = {key: None for key in csv_columns()}
    row.update({
        "campaign_id": campaign["campaign_id"], "purpose": campaign["purpose"],
        "session_id": attempt["session_id"], "round": attempt["round"], "slot_id": attempt["slot_id"],
        "attempt": attempt["attempt"], "config_id": config["config_id"], "role": config["role"],
        "supplemental": attempt.get("supplemental", False), "topology": config["topology"],
        "executor": config["executor"], "policy": config["policy"], "workers": config["workers"],
        "inference_limit": config["inference_limit"],
        "declared_server_parallelism": campaign["settings"]["declared_server_parallelism"],
        "gomaxprocs": campaign["settings"]["gomaxprocs"], "model": campaign["settings"]["model"],
        "think": campaign["settings"].get("think"), "status": attempt["status"],
        "returncode": attempt["returncode"], "usable": attempt["usable"],
        "issues": "; ".join(attempt["issues"]), "warnings": "; ".join(attempt.get("warnings", [])),
        "started_at": attempt["started_at"], "finished_at": attempt["finished_at"],
        "child_wall_ns": attempt["child_wall_ns"], "harness_cpu_ns": attempt["harness_cpu_ns"],
        "console_log": (Path(attempt["directory"]) / "console.log").as_posix(),
    })
    if attempt.get("manifest"):
        manifest = directory / attempt["manifest"]
        row["run_json"] = (Path(attempt["directory"]) / attempt["manifest"]).as_posix()
        try:
            record = pilot.read_json(manifest)
        except (OSError, ValueError):
            record = None
        if record is not None:
            metrics = record.get("metrics") or {}
            outcome = record.get("outcome") or {}
            backend = record.get("backend") or {}
            row.update({
                "workflow_outcome": outcome.get("workflow"), "persistence_outcome": outcome.get("persistence"),
                "resident_before_workflow": backend.get("resident_before_workflow"),
                "resident_size_vram_bytes": backend.get("resident_size_vram_bytes"),
                "model_digest": backend.get("model_digest"), "backend_version": backend.get("version"),
                "binary_sha256": (record.get("software") or {}).get("binary_sha256"),
                "corpus_sha256": (record.get("inputs") or {}).get("normalized_corpus_sha256"),
                "registered_tasks_by_family": metrics.get("registered_by_family"),
            })
            views = pilot.extract_views(metrics)
            for view in pilot.VIEWS:
                for name, value in views[view].items():
                    row[f"{VIEW_PREFIX[view]}_{name}"] = value
            totals = metrics.get("backend_totals") or {}
            for name in pilot.BACKEND_FIELDS:
                aggregate = totals.get(name) or {}
                row[f"backend_{name}_reported"] = aggregate.get("reported_requests")
                row[f"backend_{name}_total"] = aggregate.get("total_requests")
            result = None
            if attempt.get("results"):
                row["results_json"] = (Path(attempt["directory"]) / attempt["results"]).as_posix()
                try:
                    result = pilot.read_json(directory / attempt["results"])
                except (OSError, ValueError):
                    result = None
            try:
                row.update(quality(record, result, answer_key))
            except (KeyError, TypeError):
                pass
    return row


def load_attempts(campaign_dir):
    attempts = []
    for path in sorted((Path(campaign_dir) / "runs").glob("*/attempt.json")):
        attempts.append(json.loads(path.read_text(encoding="utf-8")))
    attempts.sort(key=lambda item: (item["started_at"], item["slot_id"], item["attempt"]))
    return attempts


def campaign_answer_key(campaign):
    dataset = Path(campaign["settings"]["dataset"])
    return load_answer_key(dataset) if dataset.exists() else None


def cached_row(campaign_dir, campaign, attempt, answer_key, rebuild=False):
    """The CSV row for one attempt, cached beside its checkpoint as csv_row.json."""
    cache = Path(campaign_dir) / attempt["directory"] / "csv_row.json"
    if not rebuild and cache.exists():
        return json.loads(cache.read_text(encoding="utf-8"))
    row = attempt_row(campaign_dir, campaign, attempt, answer_key)
    write_json_atomic(cache, row)
    return row


def write_csv(campaign_dir, rows):
    """One row per measured attempt in execution order; written atomically."""
    columns = csv_columns()
    ordered = sorted(rows, key=lambda row: (row["started_at"], row["slot_id"], row["attempt"]))
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    for index, row in enumerate(ordered, 1):
        writer.writerow({key: cell(index if key == "run_index" else row.get(key)) for key in columns})
    write_text_atomic(Path(campaign_dir) / "runs.csv", buffer.getvalue())
    return Path(campaign_dir) / "runs.csv"


def export_csv(campaign_dir, rebuild=True):
    """Rebuild runs.csv from the per-run checkpoints (attempt.json plus the Go manifests)."""
    campaign_dir = Path(campaign_dir)
    campaign = load_campaign(campaign_dir)
    answer_key = campaign_answer_key(campaign)
    rows = [cached_row(campaign_dir, campaign, attempt, answer_key, rebuild)
            for attempt in load_attempts(campaign_dir)]
    return write_csv(campaign_dir, rows)


# ---------------------------------------------------------------- campaign state

def load_campaign(campaign_dir):
    campaign = json.loads((Path(campaign_dir) / "campaign.json").read_text(encoding="utf-8"))
    campaign["configs_by_id"] = {config["config_id"]: config for config in campaign["matrix"]["configs"]}
    return campaign


def save_campaign(campaign_dir, campaign):
    payload = {key: value for key, value in campaign.items() if key != "configs_by_id"}
    write_json_atomic(Path(campaign_dir) / "campaign.json", payload)


def load_schedule(campaign_dir):
    return json.loads((Path(campaign_dir) / "schedule.json").read_text(encoding="utf-8"))


def save_schedule(campaign_dir, schedule):
    write_json_atomic(Path(campaign_dir) / "schedule.json", schedule)


def recover_crashed_attempts(campaign_dir, session_id):
    """An attempt directory without attempt.json was cut off mid-run: keep it as interrupted."""
    recovered = []
    for command_file in sorted((Path(campaign_dir) / "runs").glob("*/command.json")):
        directory = command_file.parent
        if (directory / "attempt.json").exists():
            continue
        command = json.loads(command_file.read_text(encoding="utf-8"))
        attempt = {**command["slot"], "attempt": command["attempt"], "session_id": command["session_id"],
                   "directory": directory.relative_to(campaign_dir).as_posix(), "status": "interrupted",
                   "returncode": None, "child_wall_ns": None, "harness_cpu_ns": None,
                   "started_at": command["started_at"], "finished_at": None, "usable": False,
                   "issues": ["attempt interrupted before completion (recovered on resume)"], "warnings": [],
                   "manifest": None, "results": None, "recovered_by_session": session_id}
        manifests = find_manifests(directory)
        if len(manifests) == 1:
            attempt["manifest"] = manifests[0].relative_to(directory).as_posix()
        write_json_atomic(directory / "attempt.json", attempt)
        recovered.append(attempt["directory"])
    return recovered


def finalized(attempts):
    return any(attempt["status"] in FINAL_STATUSES for attempt in attempts)


# ---------------------------------------------------------------- execution

class Runner:
    def __init__(self, campaign_dir, campaign, session_id, allow_backend_change=False):
        self.dir = Path(campaign_dir)
        self.campaign = campaign
        self.settings = campaign["settings"]
        self.session_id = session_id
        self.allow_backend_change = allow_backend_change
        self.binary = self.dir / campaign["binary"]["path"]
        self.environment = child_environment(self.settings)
        self.warmup_count = 0

    def event(self, event_name, /, **fields):
        append_jsonl(self.dir / "sessions.jsonl",
                     {"session_id": self.session_id, "event": event_name, "at": iso(utc_now()), **fields})

    # ---- warm-up

    def warmup_configs(self, topology):
        kinds = {"sequential": ["sequential"], "max-concurrency": ["max-concurrency"],
                 "both": ["sequential", "max-concurrency"], "none": []}[self.settings["warmup"]]
        configs = []
        for kind in kinds:
            if kind == "sequential":
                configs.append((kind, make_config(topology, "sequential", "fifo", 1, 1, "warmup")))
            else:
                workers = max(self.settings["workers"])
                limit = min(max(self.settings["inference_limits"]), workers)
                configs.append((kind, make_config(topology, "masterWorker", "fifo", workers, limit, "warmup")))
        return configs

    def warmup(self, reason):
        """Same documented procedure for a new session, a resume, and a suspected restart."""
        self.warmup_count += 1
        root = self.dir / "warmups" / f"{self.session_id}-{self.warmup_count:02d}"
        for topology in self.settings["topologies"]:
            for kind, config in self.warmup_configs(topology):
                directory = root / f"{topology}-{kind}"
                directory.mkdir(parents=True)
                print(f"Warm-up ({reason}) · {topology} {kind}", flush=True)
                command = build_command(self.binary, self.settings, config, directory)
                outcome = run_child(command, directory / "console.log", self.environment, self.settings["run_timeout_s"])
                verdict = {"issues": [], "warnings": []}
                manifests = find_manifests(directory)
                record = None
                if len(manifests) == 1:
                    record = pilot.read_json(manifests[0])
                    try:
                        pilot.evaluate_record(verdict, record, outcome["returncode"] or 0, manifests[0].parent,
                                              "uncontrolled")
                    except (KeyError, TypeError, ValueError, OSError) as error:
                        verdict["issues"].append(str(error))
                else:
                    verdict["issues"].append(f"expected one manifest, found {len(manifests)}")
                if outcome["status"] != "completed" or outcome["returncode"]:
                    verdict["issues"].append(f"warm-up {outcome['status']} with exit {outcome['returncode']}")
                self.event("warmup", reason=reason, topology=topology, kind=kind,
                           directory=directory.relative_to(self.dir).as_posix(), status=outcome["status"],
                           returncode=outcome["returncode"], child_wall_ns=outcome["child_wall_ns"],
                           issues=verdict["issues"], cached_prompt_tokens=pilot.complete_sum(
                               ((record or {}).get("metrics") or {}).get("backend_totals", {}).get("cached_prompt_tokens")))
                if outcome["status"] == "interrupted":
                    raise KeyboardInterrupt
                if verdict["issues"]:
                    raise CampaignError(f"warm-up failed for {topology} {kind}: {verdict['issues']}")
                references = self.campaign.setdefault("reference_controls", {})
                if topology not in references and verdict.get("controls") is not None:
                    references[topology] = verdict["controls"]
                    save_campaign(self.dir, self.campaign)
        probe = probe_backend(self.settings["ollama_url"], self.settings["model"])
        self.event("residency_after_warmup", resident=probe["resident"], size_vram_bytes=probe["size_vram_bytes"])
        if self.settings["expect_residency"] == "resident" and probe["resident"] is not True:
            raise CampaignError("model is not resident after warm-up")

    # ---- backend checks

    def check_backend(self):
        """Out-of-interval probe before each measured run; re-warm after a suspected restart."""
        probe = probe_backend(self.settings["ollama_url"], self.settings["model"])
        suspected = []
        if not probe["reachable"]:
            self.event("backend_unreachable", error=probe.get("error"))
            deadline = time.monotonic() + self.settings["backend_wait_s"]
            while not probe["reachable"] and time.monotonic() < deadline:
                time.sleep(10)
                probe = probe_backend(self.settings["ollama_url"], self.settings["model"])
            if not probe["reachable"]:
                raise CampaignError("Ollama stayed unreachable; resume later with --resume")
            suspected.append("backend was unreachable")
        self.check_identity(probe)
        if self.settings["expect_residency"] == "resident" and probe["resident"] is not True:
            suspected.append("model no longer resident")
        if suspected:
            self.event("server_restart_suspected", reasons=suspected)
            self.warmup("restart suspected: " + ", ".join(suspected))

    def check_identity(self, probe):
        backend = self.campaign["backend"]
        if not probe["installed"]:
            raise CampaignError(f"model {self.settings['model']} is not installed on the backend")
        if probe["model_digest"] != backend["model_digest"]:
            raise CampaignError("model digest changed since campaign preflight; start a new campaign")
        if probe["version"] != backend["version"]:
            if not self.allow_backend_change:
                raise CampaignError(f"Ollama version changed ({backend['version']} -> {probe['version']}); "
                                    "pass --allow-backend-change to continue and record it")
            self.campaign.setdefault("backend_changes", []).append(
                {"session_id": self.session_id, "at": iso(utc_now()), "from": backend["version"],
                 "to": probe["version"]})
            backend["version"] = probe["version"]
            for controls in self.campaign.get("reference_controls", {}).values():
                controls["backend_version"] = probe["version"]
            save_campaign(self.dir, self.campaign)
            self.event("backend_version_changed", to=probe["version"])

    # ---- measured runs

    def run_slot(self, slot, attempt_number):
        config = self.campaign["configs_by_id"][slot["config_id"]]
        name = f"{slot['slot_id']}-{config['config_id']}-a{attempt_number}"
        directory = self.dir / "runs" / name
        directory.mkdir(parents=True)
        command = build_command(self.binary, self.settings, config, directory)
        started = utc_now()
        write_json_atomic(directory / "command.json", {
            "slot": slot, "attempt": attempt_number, "session_id": self.session_id, "started_at": iso(started),
            "command": command, "cwd": str(ENGINE), "environment": {"GOMAXPROCS": self.environment["GOMAXPROCS"]}})
        outcome = run_child(command, directory / "console.log", self.environment, self.settings["run_timeout_s"])
        attempt = {**slot, "attempt": attempt_number, "session_id": self.session_id,
                   "directory": directory.relative_to(self.dir).as_posix(), **outcome,
                   "started_at": iso(started), "finished_at": iso(utc_now())}
        verdict = evaluate_attempt(self.campaign, config, directory, outcome["returncode"])
        if outcome["status"] != "completed":
            verdict["issues"].insert(0, f"runner status {outcome['status']}")
            verdict["usable"] = False
        attempt.update(usable=verdict["usable"], issues=verdict["issues"], warnings=verdict["warnings"],
                       manifest=verdict["manifest"], results=verdict["results"])
        if (verdict["usable"] and verdict.get("controls") is not None
                and config["topology"] not in self.campaign.setdefault("reference_controls", {})):
            # Without a warm-up, the first usable run fixes the reference controls.
            self.campaign["reference_controls"][config["topology"]] = verdict["controls"]
            save_campaign(self.dir, self.campaign)
        write_json_atomic(directory / "attempt.json", attempt)
        self.record(attempt)
        self.flush_csv()
        return attempt

    def load_state(self):
        """Read every checkpoint once; later attempts are tracked in memory."""
        self.answer_key = campaign_answer_key(self.campaign)
        self.by_slot, self.rows = {}, {}
        for attempt in load_attempts(self.dir):
            self.record(attempt)

    def record(self, attempt):
        self.by_slot.setdefault(attempt["slot_id"], []).append(attempt)
        self.rows[attempt["directory"]] = cached_row(self.dir, self.campaign, attempt, self.answer_key)

    def flush_csv(self):
        write_csv(self.dir, self.rows.values())

    def usable_counts(self):
        counts = {cid: 0 for cid in self.campaign["configs_by_id"]}
        for attempts in self.by_slot.values():
            for attempt in attempts:
                counts[attempt["config_id"]] += bool(attempt["usable"])
        return counts

    def extend_supplemental(self, schedule):
        """Append one supplemental round of short configurations plus their topology baselines."""
        target = self.settings["repetitions"]
        counts = self.usable_counts()
        short = [cid for cid, count in counts.items() if count < target]
        used = len({slot["round"] for slot in schedule if slot.get("supplemental")})
        if not short or used >= self.settings["supplemental_cap"]:
            return False
        topologies = {self.campaign["configs_by_id"][cid]["topology"] for cid in short}
        baselines = [config["config_id"] for config in self.campaign["matrix"]["configs"]
                     if config["role"] == "baseline" and config["topology"] in topologies]
        ids = list(dict.fromkeys(short + baselines))
        round_number = max(slot["round"] for slot in schedule) + 1
        schedule.extend(make_round(round_number, ids, self.settings["seed"], supplemental=True))
        save_schedule(self.dir, schedule)
        self.event("supplemental_round", round=round_number, configs=ids)
        return True

    def execute(self, schedule):
        while True:
            todo = [slot for slot in schedule if not finalized(self.by_slot.get(slot["slot_id"], []))]
            done = len(schedule) - len(todo)
            for index, slot in enumerate(todo):
                self.check_backend()
                attempt_number = len(self.by_slot.get(slot["slot_id"], [])) + 1
                print(f"[{done + index + 1}/{len(schedule)}] round {slot['round']} · {slot['config_id']}"
                      f"{' (supplemental)' if slot['supplemental'] else ''}"
                      f"{f' · attempt {attempt_number}' if attempt_number > 1 else ''}", flush=True)
                attempt = self.run_slot(slot, attempt_number)
                if attempt["status"] == "interrupted":
                    raise KeyboardInterrupt
                if not attempt["usable"]:
                    print(f"    unusable: {'; '.join(attempt['issues'][:3])}", flush=True)
            if not self.extend_supplemental(schedule):
                break
        self.finish()

    def finish(self):
        target = self.settings["repetitions"]
        counts = self.usable_counts()
        incomplete = sorted(cid for cid, count in counts.items() if count < target)
        self.campaign["completion"] = {"finished_at": iso(utc_now()), "target_usable": target,
                                       "usable_by_config": counts, "incomplete": incomplete,
                                       "complete": not incomplete}
        save_campaign(self.dir, self.campaign)
        self.event("campaign_finished", incomplete=incomplete)
        print(f"Finished · {len(incomplete)} incomplete configuration(s) · {self.dir / 'runs.csv'}")


# ---------------------------------------------------------------- dry run

def eta_seconds(configs, settings, eta_from, seconds_per_run):
    per_config, per_topology = {}, {}
    if eta_from:
        with Path(eta_from).open(encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                if row.get("status") == "completed" and row.get("child_wall_ns"):
                    seconds = int(row["child_wall_ns"]) / 1e9
                    per_config.setdefault(row["config_id"], []).append(seconds)
                    per_topology.setdefault(row["topology"], []).append(seconds)

    def estimate(config):
        if config["config_id"] in per_config:
            return statistics.median(per_config[config["config_id"]]), "config"
        if config["topology"] in per_topology:
            return statistics.median(per_topology[config["topology"]]), "topology"
        return seconds_per_run, "fallback"

    estimates = {config["config_id"]: estimate(config) for config in configs}
    return estimates


def human(seconds):
    hours, rest = divmod(int(seconds), 3600)
    return f"{hours} h {rest // 60:02d} min" if hours else f"{rest // 60} min {rest % 60:02d} s"


def dry_run(args):
    settings = settings_from_args(args)
    configs, excluded = expand_matrix(settings)
    estimates = eta_seconds(configs, settings, args.eta_from, args.seconds_per_run)
    print(f"{'config_id':40} {'role':18} {'est s/run':>9}  source")
    for config in configs:
        seconds, source = estimates[config["config_id"]]
        print(f"{config['config_id']:40} {config['role']:18} {seconds:9.1f}  {source}")
    for item in excluded:
        print(f"excluded  {item['config_id']:40} {item['reason']}")
    runs = len(configs) * settings["repetitions"]
    round_seconds = sum(seconds for seconds, _ in estimates.values())
    measured = round_seconds * settings["repetitions"]
    warm_kinds = {"sequential": 1, "max-concurrency": 1, "both": 2, "none": 0}[settings["warmup"]]
    warm = sum(estimates[config_id(t, "sequential", "fifo", 1, 1)][0] for t in settings["topologies"]) * warm_kinds
    print(f"\n{len(configs)} configurations ({len(excluded)} excluded) x {settings['repetitions']} repetitions"
          f" = {runs} measured runs")
    print(f"Supplemental cap: {settings['supplemental_cap']} rounds (at most "
          f"{settings['supplemental_cap'] * len(configs)} extra runs)")
    print(f"ETA: measured {human(measured)}; one warm-up pass {human(warm)}; "
          f"supplemental worst case +{human(round_seconds * settings['supplemental_cap'])}")
    return 0


# ---------------------------------------------------------------- entry points

def new_campaign(args):
    settings = settings_from_args(args)
    dataset = Path(settings["dataset"])
    if not (dataset / "topics.json").exists() or not (dataset / "documents").is_dir():
        raise CampaignError(f"{dataset} is not a dataset (topics.json and documents/ required)")
    configs, excluded = expand_matrix(settings)
    started = utc_now()
    campaign_id = args.campaign_id or f"{started:%Y%m%dT%H%M%SZ}-{args.purpose}"
    campaign_dir = args.output_root.resolve() / campaign_id
    if campaign_dir.exists():
        raise CampaignError(f"{campaign_dir} already exists; use --resume or a new --campaign-id")
    probe = probe_backend(settings["ollama_url"], settings["model"])
    if not probe["reachable"]:
        raise CampaignError(f"Ollama is not reachable at {settings['ollama_url']}: {probe.get('error')}")
    if not probe["installed"]:
        raise CampaignError(f"model {settings['model']} is not installed")
    campaign_dir.mkdir(parents=True)
    (campaign_dir / "runs").mkdir()
    (campaign_dir / "warmups").mkdir()
    print("Building the campaign binary", flush=True)
    binary = build_binary(campaign_dir)
    campaign = {
        "schema_version": CAMPAIGN_SCHEMA, "campaign_id": campaign_id, "purpose": args.purpose,
        "for_final_verdict": args.purpose == "campaign", "created_at": iso(started),
        "settings": settings,
        "matrix": {"configs": configs, "excluded": excluded,
                   "exclusion_rule": "workers >= client inference limit unless --include-saturation-controls",
                   "sequential_baseline": "one per topology: fifo, 1 worker, client limit 1"},
        "protocol": {
            "repetitions": settings["repetitions"], "supplemental_cap_rounds": settings["supplemental_cap"],
            "order": "each round runs every configuration once in a seeded shuffle",
            "warmup": settings["warmup"], "expect_residency": settings["expect_residency"],
            "usable_run": "exit 0, workflow success, persistence complete, one v2 manifest with positive makespan, "
                          "planned config and campaign controls matched, expected residency",
            "quality": "assignment accuracy recorded separately; summary quality not evaluated",
        },
        "ranking": {"rule": RANKING_RULE, "min_usable": settings["repetitions"],
                    "max_failure_rate": args.max_failure_rate, "require_output_complete": True,
                    "min_accuracy": args.min_accuracy, "declared_at": iso(started)},
        "fingerprints": {"dataset": fingerprint_dataset(dataset),
                         "cost_profile_sha256": sha256_file(settings["cost_profile"]) if settings["cost_profile"] else None},
        "binary": {"path": binary.relative_to(campaign_dir).as_posix(), "sha256": sha256_file(binary),
                   "go_version": go_version()},
        "backend": {"url": settings["ollama_url"], "version": probe["version"], "model": settings["model"],
                    "model_digest": probe["model_digest"], "quantization": probe["quantization"],
                    "declared_server_parallelism": settings["declared_server_parallelism"],
                    "server_observation": settings["server_observation"], "preflight": probe},
        "host": {"hostname": socket.gethostname(), "platform": platform.platform(),
                 "machine": platform.machine(), "logical_cpus": os.cpu_count(),
                 "processor": platform.processor() or None, "python": sys.version.split()[0]},
        "harness": "Python waits on one Go child at a time; build, warm-up, probes, CSV export and analysis "
                   "happen outside the engine's measured workflow interval.",
    }
    save_campaign(campaign_dir, campaign)
    schedule = make_schedule(configs, settings["repetitions"], settings["seed"])
    save_schedule(campaign_dir, schedule)
    campaign["configs_by_id"] = {config["config_id"]: config for config in configs}
    print(f"Campaign {campaign_id}: {len(configs)} configurations, {len(schedule)} scheduled runs", flush=True)
    return campaign_dir, campaign, schedule, "new"


def resume_campaign(args):
    campaign_dir = args.resume.resolve()
    campaign = load_campaign(campaign_dir)
    settings = campaign["settings"]
    if fingerprint_dataset(settings["dataset"])["sha256"] != campaign["fingerprints"]["dataset"]["sha256"]:
        raise CampaignError("dataset fingerprint changed since campaign start")
    if settings["cost_profile"] and sha256_file(settings["cost_profile"]) != campaign["fingerprints"]["cost_profile_sha256"]:
        raise CampaignError("cost profile changed since campaign start")
    binary = campaign_dir / campaign["binary"]["path"]
    if not binary.exists() or sha256_file(binary) != campaign["binary"]["sha256"]:
        raise CampaignError("campaign binary is missing or its hash changed")
    return campaign_dir, campaign, load_schedule(campaign_dir), "resume"


def main(argv=None):
    args = parse_args(argv)
    if args.export_only:
        print(export_csv(args.export_only.resolve()))
        return 0
    if args.dry_run:
        return dry_run(args)
    try:
        campaign_dir, campaign, schedule, reason = resume_campaign(args) if args.resume else new_campaign(args)
    except CampaignError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    session_id = f"s{utc_now():%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    runner = Runner(campaign_dir, campaign, session_id, args.allow_backend_change)
    recovered = recover_crashed_attempts(campaign_dir, session_id)
    runner.load_state()
    runner.flush_csv()
    runner.event("session_start", reason=reason, recovered_attempts=recovered, pid=os.getpid(),
                 python_cpu_ns=time.process_time_ns())
    try:
        runner.check_identity(probe_backend(campaign["settings"]["ollama_url"], campaign["settings"]["model"]))
        runner.warmup(reason)
        runner.execute(schedule)
    except KeyboardInterrupt:
        runner.event("session_interrupted")
        runner.flush_csv()
        print(f"\nInterrupted. Resume with: --resume {campaign_dir}", file=sys.stderr)
        return 130
    except CampaignError as error:
        runner.event("session_stopped", error=str(error))
        runner.flush_csv()
        print(f"error: {error}\nResume with: --resume {campaign_dir}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
