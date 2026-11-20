"""Unit tests for the pilot runner; no engine build, Ollama, or network."""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "pilot-benchmark.py"
spec = importlib.util.spec_from_file_location("pilot_benchmark", SCRIPT)
pilot = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pilot)


def aggregate(total, reported, value):
    return {"observed_sum": value if reported else None, "reported_requests": reported,
            "total_requests": total}


def manifest(instrumentation="task-and-request-wall-events-v2", makespan=1_000_000, policy="fifo"):
    record = {
        "outcome": {"workflow": "success", "persistence": "complete"},
        "config": {
            "workflow": {"topology": "T1", "executor": "masterWorker", "policy": policy,
                         "cost_profile": {"name": "dev", "sha256": "abc"} if policy == "criticalPath" else {},
                         "workers": 4, "inference_limit": 2, "chunk_bytes": 1800},
            "workers": 4, "application_inference_limit": 2, "declared_server_parallelism": None,
            "scheduler_policy": "fifo-admissible-v1",
            "inference": {"model": "fake"}, "lexical": {"top_terms": 5},
            "fixed": {"instrumentation": instrumentation, "prompt_version": "p1"},
        },
        "inputs": {"normalized_corpus_sha256": "corpus"},
        "software": {"binary_sha256": "bin"},
        "environment": {"os": "darwin"},
        "backend": {"resident_before_workflow": True, "version": "v", "model_digest": "d"},
        "metrics": {
            "workflow_makespan_ns": makespan, "time_to_failure_ns": None, "setup_ns": 10,
            "artifact_save_ns": 20, "workers_joined_ns": makespan, "topic_summaries_ready_ns": 900,
            "registered_tasks": 9, "completed_tasks": 9, "compared_pairs": 1,
            "validated_assignments": 2, "http_attempts": 4, "accepted_responses": 4,
            "local_request_rejections": 0, "registered_by_family": {"prepare": 2},
            "tasks": [], "requests": [{"prompt_sha256": "h1"}, {"prompt_sha256": "h2"}],
            "backend_totals": {
                "prompt_tokens": aggregate(4, 4, 400), "cached_prompt_tokens": aggregate(4, 0, None),
                "output_tokens": aggregate(4, 4, 40), "output_duration_ns": aggregate(4, 4, 2_000_000_000),
                "load_duration_ns": aggregate(4, 4, 0), "prompt_duration_ns": aggregate(4, 2, 5),
            },
        },
    }
    if instrumentation.endswith("v2"):
        record["metrics"]["breakdown"] = {
            "version": 1,
            "cpu_lexical": {
                "tasks": {"total": {"registered": 5, "run_ns": {"samples": 5, "sum_ns": 500, "p50_ns": 100, "p95_ns": 200},
                                    "ready_to_dispatch_ns": {"samples": 0, "sum_ns": None, "p50_ns": None, "p95_ns": None}}},
                "task_run_wall_sum_ns": 500, "task_run_active_wall_ns": 300, "task_run_span_ns": 700,
                "peak_concurrent_tasks": 2, "source_lexical_ready_ns": 800, "lexical_report_ready_ns": 950,
                "preparation_detail": {"lexical_prepare": {"elapsed_ns": {"samples": 2, "sum_ns": 0, "p50_ns": 0}}},
            },
            "ollama": {
                "inference_tasks": {"total": {"registered": 4, "run_ns": {"p50_ns": 1000, "p95_ns": 2000}}},
                "client": {"total": {"calls": 4, "unsuccessful_attempts": 0,
                                     "http_elapsed_ns": {"p50_ns": 900, "p95_ns": 1900}},
                           "http_intervals": {"active_wall_ns": 5000, "span_ns": 6000, "peak_concurrent": 2}},
            },
            "global": {"cpu_task_active_wall_ns": 300, "http_active_wall_ns": 5000},
        }
    return record


def evaluate(record, returncode=0):
    attempt = {"issues": [], "warnings": []}
    with tempfile.TemporaryDirectory() as directory:
        Path(directory, "results.json").write_text(json.dumps(
            {"classification": {"assignments": [{"document_id": "a", "topic_id": "x"}]}}))
        pilot.evaluate_record(attempt, record, returncode, Path(directory), "uncontrolled")
    return attempt


class ArgumentTests(unittest.TestCase):
    base = ["--output", "/tmp/unused"]

    def test_critical_path_requires_profile(self):
        with self.assertRaises(SystemExit):
            pilot.parse_args(self.base + ["--policy", "criticalPath"])
        with self.assertRaises(SystemExit):
            pilot.parse_args(self.base + ["--sweep-policy", "masterWorker"])

    def test_policy_forwarding_and_sequential_fifo(self):
        args = pilot.parse_args(self.base + ["--policy", "criticalPath", "--cost-profile", "costs.json",
                                             "--parallel-inference-limit", "2"])
        cases = pilot.configurations(args)
        sequential = cases[0]
        self.assertEqual((sequential["policy"], sequential["workers"], sequential["inference_limit"]),
                         ("fifo", 1, 1))
        command = pilot.build_command("bin", args, sequential, Path("out"))
        self.assertNotIn("-cost-profile", command)
        concurrent = cases[1]
        command = pilot.build_command("bin", args, concurrent, Path("out"))
        self.assertEqual(command[command.index("-policy") + 1], "criticalPath")
        self.assertEqual(command[command.index("-inference-limit") + 1], "2")
        self.assertTrue(command[command.index("-cost-profile") + 1].endswith("costs.json"))

    def test_policy_sweep_cases(self):
        args = pilot.parse_args(self.base + ["--sweep-policy", "forkJoin", "--cost-profile", "c.json"])
        cases = pilot.configurations(args)
        self.assertEqual([(c["name"], c["policy"]) for c in cases],
                         [("forkJoin-fifo", "fifo"), ("forkJoin-criticalPath", "criticalPath")])
        self.assertEqual({c["executor"] for c in cases}, {"forkJoin"})


class ManifestTests(unittest.TestCase):
    def test_new_manifest_views(self):
        attempt = evaluate(manifest())
        self.assertEqual(attempt["issues"], [])
        views = attempt["views"]
        self.assertEqual(views["cpu_lexical"]["task_run_active_wall_ns"], 300)
        # An observed zero stays zero; a missing span family is unavailable.
        self.assertEqual(views["cpu_lexical"]["lexical_prepare_sum_ns"], 0)
        self.assertIsNone(views["cpu_lexical"]["t2_document_plan_sum_ns"])
        self.assertIsNone(views["cpu_lexical"]["ready_to_dispatch_p95_ns"])
        self.assertEqual(views["ollama"]["http_elapsed_p95_ns"], 1900)
        # Incomplete coverage is unavailable, and ratios need complete numerators.
        self.assertIsNone(views["ollama"]["backend_prompt_duration_ns"])
        self.assertIsNone(views["ollama"]["cached_prompt_tokens_per_prompt_token"])
        self.assertEqual(views["ollama"]["output_tokens_per_backend_eval_s"], 20)
        self.assertEqual(views["global"]["http_active_wall_ns"], 5000)
        self.assertEqual(attempt["configuration"]["instrumentation"], "task-and-request-wall-events-v2")

    def test_legacy_manifest_keeps_global_only(self):
        attempt = evaluate(manifest("task-and-request-wall-events-v1"))
        self.assertEqual(attempt["issues"], [])
        self.assertEqual(attempt["makespan_ns"], 1_000_000)
        views = attempt["views"]
        self.assertEqual(views["global"]["workflow_makespan_ns"], 1_000_000)
        self.assertEqual(views["ollama"]["http_attempts"], 4)
        for view, name in (("cpu_lexical", "task_run_active_wall_ns"), ("ollama", "http_active_wall_ns"),
                           ("global", "cpu_task_active_wall_ns")):
            self.assertIsNone(views[view][name])

    def test_unmeasured_and_failed_records(self):
        with self.assertRaises(ValueError):
            evaluate(manifest("disabled"))
        failed = manifest()
        failed["outcome"]["workflow"] = "failed"
        failed["metrics"]["workflow_makespan_ns"] = None
        failed["metrics"]["time_to_failure_ns"] = 77
        attempt = evaluate(failed, returncode=1)
        self.assertTrue(attempt["issues"])
        self.assertEqual(attempt["views"]["global"]["time_to_failure_ns"], 77)


class SummaryTests(unittest.TestCase):
    def test_per_run_stats(self):
        self.assertEqual(pilot.per_run_stats([None, None]),
                         {"usable_runs": 0, "median_of_runs": None, "iqr_of_runs": None})
        self.assertEqual(pilot.per_run_stats([5, None]),
                         {"usable_runs": 1, "median_of_runs": 5, "iqr_of_runs": None})
        stats = pilot.per_run_stats([1, 2, 3, 4, 5])
        self.assertEqual((stats["median_of_runs"], stats["iqr_of_runs"], stats["usable_runs"]), (3, 2, 5))

    def test_summary_mixes_legacy_and_new_without_zero_filling(self):
        cases = [pilot.case("sequential", "sequential", 1, 1, "fifo"),
                 pilot.case("masterWorker", "masterWorker", 4, 2, "fifo")]
        attempts = []
        for round_number, instrumentation in ((1, "task-and-request-wall-events-v1"),
                                              (2, "task-and-request-wall-events-v2")):
            for spec, makespan in zip(cases, (2_000_000, 1_000_000)):
                attempt = evaluate(manifest(instrumentation, makespan))
                attempt.update(case=spec["name"], round=round_number)
                attempts.append(attempt)
        summary = pilot.summarize(cases, attempts)
        worker = summary["masterWorker"]
        self.assertEqual(worker["usable_runs"], 2)
        self.assertEqual(worker["matched_speedup"], 2)
        self.assertEqual(worker["views"]["global"]["workflow_makespan_ns"]["usable_runs"], 2)
        active = worker["views"]["cpu_lexical"]["task_run_active_wall_ns"]
        self.assertEqual((active["usable_runs"], active["median_of_runs"]), (1, 300))
        text = pilot.markdown({"topology": "T1", "summary": summary})
        self.assertIn("## CPU/lexical", text)
        self.assertIn("| task_run_active_wall_ns | 0.300 µs (1) | 0.300 µs (1) |", text)
        self.assertIn("| t2_document_plan_sum_ns | n/a (0) | n/a (0) |", text)
        self.assertIn("| workflow_makespan_ns | 2.000 ms [0.000 ms] (2) | 1.000 ms [0.000 ms] (2) |", text)
        self.assertIn("| fifo | 4 | 2 | n/a | n/a |", text)

    def test_policy_changes_are_recorded_not_flagged(self):
        cases = [pilot.case("fj-fifo", "forkJoin", 4, 1, "fifo"),
                 pilot.case("fj-critical", "forkJoin", 4, 1, "criticalPath")]
        baseline = evaluate(manifest(policy="fifo"))
        baseline.update(case="fj-fifo", round=1)
        changed = manifest(policy="criticalPath")
        changed["metrics"]["backend_totals"]["cached_prompt_tokens"] = aggregate(4, 4, 10)
        baseline["backend_usage"]["cached_prompt_tokens"] = aggregate(4, 4, 0)
        other = evaluate(changed)
        other.update(case="fj-critical", round=1)
        summary = pilot.summarize(cases, [baseline, other])
        self.assertEqual(other["comparison"], [])
        self.assertEqual(other["audit"], ["cached_prompt_tokens"])
        self.assertEqual(summary["fj-critical"]["configuration"]["policy"], "criticalPath")
        self.assertEqual(summary["fj-critical"]["configuration"]["cost_profile"]["name"], "dev")

    def test_prompt_differences_flag_workload(self):
        cases = [pilot.case("a", "sequential", 1, 1, "fifo"), pilot.case("b", "masterWorker", 4, 1, "fifo")]
        first = evaluate(manifest())
        first.update(case="a", round=1)
        record = manifest()
        record["metrics"]["requests"] = [{"prompt_sha256": "other"}]
        second = evaluate(record)
        second.update(case="b", round=1)
        summary = pilot.summarize(cases, [first, second])
        self.assertIn("workload.prompt_sha256", second["comparison"])
        self.assertIsNone(summary["b"]["matched_speedup"])
        self.assertEqual(summary["b"]["usable_runs"], 1)


if __name__ == "__main__":
    unittest.main()
