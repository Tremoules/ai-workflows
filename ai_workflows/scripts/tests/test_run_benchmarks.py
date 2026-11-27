"""Unit tests for the campaign runner; no engine build, Ollama, or network."""

import csv
import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_pilot_benchmark import manifest  # noqa: E402

SCRIPT = Path(__file__).resolve().parents[1] / "run-benchmarks.py"
spec = importlib.util.spec_from_file_location("run_benchmarks", SCRIPT)
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)

BASE = ["--dataset", "data/examples/document-analysis", "--cost-profile", "costs.json",
        "--declared-server-parallelism", "1"]


def settings(*extra):
    return runner.settings_from_args(runner.parse_args(BASE + list(extra)))


class MatrixTests(unittest.TestCase):
    def test_default_counts(self):
        configs, excluded = runner.expand_matrix(settings())
        self.assertEqual(len(configs), 50)
        self.assertEqual(excluded, [])
        baselines = [c for c in configs if c["role"] == "baseline"]
        self.assertEqual([c["config_id"] for c in baselines], ["T1-sequential-fifo-p1-c1", "T2-sequential-fifo-p1-c1"])

    def test_three_limits(self):
        configs, excluded = runner.expand_matrix(settings("--inference-limits", "1", "2", "4"))
        self.assertEqual((len(configs), len(excluded)), (146, 0))

    def test_exclusions_and_saturation_controls(self):
        configs, excluded = runner.expand_matrix(settings("--inference-limits", "1", "8"))
        # limit 8 with 4 or 7 workers: 2 topologies x 3 executors x 2 policies x 2 worker counts.
        self.assertEqual(len(excluded), 24)
        self.assertTrue(all("workers < client inference limit" in item["reason"] for item in excluded))
        self.assertEqual(len(configs), 2 + 48 + 24)
        configs, excluded = runner.expand_matrix(settings("--inference-limits", "1", "8", "--include-saturation-controls"))
        self.assertEqual(excluded, [])
        self.assertEqual(sum(c["role"] == "saturation_control" for c in configs), 24)

    def test_campaign_rejects_few_repetitions(self):
        with self.assertRaises(SystemExit):
            runner.parse_args(BASE + ["--repetitions", "10"])
        args = runner.parse_args(BASE + ["--repetitions", "2", "--purpose", "smoke"])
        self.assertEqual(args.expect_residency, "uncontrolled")
        with self.assertRaises(SystemExit):
            runner.parse_args(["--dataset", "x", "--declared-server-parallelism", "1"])  # criticalPath needs a profile

    def test_schedule_is_seeded_and_complete(self):
        configs, _ = runner.expand_matrix(settings())
        first, second = runner.make_schedule(configs, 3, 42), runner.make_schedule(configs, 3, 42)
        self.assertEqual(first, second)
        self.assertNotEqual(first, runner.make_schedule(configs, 3, 7))
        for number in (1, 2, 3):
            ids = [slot["config_id"] for slot in first if slot["round"] == number]
            self.assertEqual(sorted(ids), sorted(c["config_id"] for c in configs))
        self.assertEqual(len({slot["slot_id"] for slot in first}), len(first))

    def test_go_durations(self):
        self.assertEqual(runner.go_duration_seconds("5m0s"), 300)
        self.assertEqual(runner.go_duration_seconds("1h2m"), 3720)
        self.assertAlmostEqual(runner.go_duration_seconds("250ms"), 0.25)
        with self.assertRaises(ValueError):
            runner.go_duration_seconds("5 minutes")


class CellTests(unittest.TestCase):
    def test_types_zero_and_missing(self):
        self.assertEqual(runner.cell(None), "")
        self.assertEqual(runner.cell(0), "0")
        self.assertEqual(runner.cell(1_234_567_890_123), "1234567890123")
        self.assertEqual(runner.cell(0.5), "0.5")
        self.assertEqual(runner.cell(True), "true")
        self.assertEqual(runner.cell({"b": 1, "a": 2}), '{"a":2,"b":1}')

    def test_columns_are_unique_and_cover_views(self):
        columns = runner.csv_columns()
        self.assertEqual(len(columns), len(set(columns)))
        for name in ("cpu_task_run_active_wall_ns", "ollama_http_peak_in_flight", "global_workflow_makespan_ns",
                     "backend_prompt_tokens_reported", "assignment_accuracy"):
            self.assertIn(name, columns)


def campaign_fixture(policy="fifo"):
    config = runner.make_config("T1", "masterWorker", policy, 4, 2, "concurrent")
    record = manifest(policy=policy)
    record["config"]["inference"] = {"model": "fake", "context": 8192, "max_tokens": 1024, "timeout": "5m0s"}
    record["environment"] = {"gomaxprocs": 8}
    record["inputs"]["documents"] = 1
    campaign = {
        "campaign_id": "c", "purpose": "smoke",
        "settings": {"expect_residency": "uncontrolled", "model": "fake", "context": 8192, "max_tokens": 1024,
                     "timeout_s": 300, "gomaxprocs": 8, "declared_server_parallelism": 1, "dataset": "missing"},
        "binary": {"sha256": "bin"}, "backend": {"model_digest": "d"},
        "fingerprints": {"cost_profile_sha256": "abc"},
        "matrix": {"configs": [config]}, "configs_by_id": {config["config_id"]: config},
    }
    return campaign, config, record


def write_run(directory, record, assignments=(("a", "x"),)):
    run = Path(directory) / "run-1"
    run.mkdir(parents=True)
    (run / "run.json").write_text(json.dumps(record))
    (run / "results.json").write_text(json.dumps({
        "classification": {"assignments": [{"document_id": d, "topic_id": t} for d, t in assignments]},
        "topic_summaries": [{"id": "x", "text": "summary"}], "report": "# r"}))


class EvaluationTests(unittest.TestCase):
    def test_usable_run(self):
        campaign, config, record = campaign_fixture("criticalPath")
        with tempfile.TemporaryDirectory() as directory:
            write_run(directory, record)
            verdict = runner.evaluate_attempt(campaign, config, Path(directory), 0)
        self.assertEqual(verdict["issues"], [])
        self.assertTrue(verdict["usable"])
        self.assertEqual(verdict["manifest"], "run-1/run.json")

    def test_mismatched_controls_are_unusable(self):
        campaign, config, record = campaign_fixture()
        record["software"]["binary_sha256"] = "other"
        record["environment"]["gomaxprocs"] = 16
        record["config"]["workflow"]["workers"] = 8
        campaign["reference_controls"] = {"T1": {"prompt_version": "p0"}}
        with tempfile.TemporaryDirectory() as directory:
            write_run(directory, record)
            verdict = runner.evaluate_attempt(campaign, config, Path(directory), 0)
        self.assertFalse(verdict["usable"])
        text = "; ".join(verdict["issues"])
        for fragment in ("binary hash", "GOMAXPROCS", "config mismatch: workers", "control mismatch: prompt_version"):
            self.assertIn(fragment, text)

    def test_think_is_sent_and_checked(self):
        config = runner.make_config("T1", "sequential", "fifo", 1, 1, "baseline")
        unset = settings()
        self.assertIsNone(unset["think"])
        self.assertNotIn("-think", runner.build_command("bin", unset, config, "out"))
        disabled = settings("--think", "false")
        self.assertFalse(disabled["think"])
        command = runner.build_command("bin", disabled, config, "out")
        self.assertEqual(command[command.index("-think") + 1], "false")

        campaign, config, record = campaign_fixture()
        campaign["settings"]["think"] = False
        with tempfile.TemporaryDirectory() as directory:
            write_run(directory, record)  # the run did not record think
            verdict = runner.evaluate_attempt(campaign, config, Path(directory), 0)
        self.assertIn("generation mismatch: think", verdict["issues"])
        record["config"]["inference"]["think"] = False
        with tempfile.TemporaryDirectory() as directory:
            write_run(directory, record)
            verdict = runner.evaluate_attempt(campaign, config, Path(directory), 0)
        self.assertEqual(verdict["issues"], [])

    def test_failed_and_missing_runs(self):
        campaign, config, record = campaign_fixture()
        record["outcome"]["workflow"] = "failed"
        record["metrics"]["workflow_makespan_ns"] = None
        with tempfile.TemporaryDirectory() as directory:
            write_run(directory, record)
            verdict = runner.evaluate_attempt(campaign, config, Path(directory), 1)
        self.assertFalse(verdict["usable"])
        self.assertIn("exit status 1", verdict["issues"][0])
        with tempfile.TemporaryDirectory() as directory:
            verdict = runner.evaluate_attempt(campaign, config, Path(directory), None)
        self.assertEqual(verdict["issues"], ["expected one manifest, found 0"])

    def test_quality_is_separate_from_usability(self):
        _, _, record = campaign_fixture()
        record["inputs"]["documents"] = 2
        result = {"classification": {"assignments": [{"document_id": "a", "topic_id": "x"},
                                                     {"document_id": "b", "topic_id": "y"}]},
                  "topic_summaries": [{"text": "s"}], "report": "r"}
        out = runner.quality(record, result, {"a": "x", "b": "z"})
        self.assertEqual((out["assignments_correct"], out["assignments_total"], out["assignment_accuracy"]), (1, 2, 0.5))
        self.assertTrue(out["output_complete"])
        self.assertIsNone(runner.quality(record, result, None)["assignment_accuracy"])


class CheckpointTests(unittest.TestCase):
    def test_recovery_export_and_finalization(self):
        campaign, config, record = campaign_fixture()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "runs").mkdir()
            saved = {k: v for k, v in campaign.items() if k != "configs_by_id"}
            (root / "campaign.json").write_text(json.dumps(saved))
            slot = {"slot_id": "r001-s001", "round": 1, "config_id": config["config_id"], "supplemental": False}
            done = root / "runs" / "r001-s001-x-a1"
            write_run(done, record)
            runner.write_json_atomic(done / "attempt.json", {
                **slot, "attempt": 1, "session_id": "s1", "directory": "runs/r001-s001-x-a1", "status": "completed",
                "returncode": 0, "child_wall_ns": 5, "harness_cpu_ns": 0, "started_at": "2026-01-01T00:00:00Z",
                "finished_at": "2026-01-01T00:00:01Z", "usable": True, "issues": [], "warnings": [],
                "manifest": "run-1/run.json", "results": "run-1/results.json"})
            crashed = root / "runs" / "r001-s002-x-a1"
            crashed.mkdir()
            runner.write_json_atomic(crashed / "command.json", {
                "slot": {**slot, "slot_id": "r001-s002"}, "attempt": 1, "session_id": "s1",
                "started_at": "2026-01-01T00:00:02Z", "command": []})
            recovered = runner.recover_crashed_attempts(root, "s2")
            self.assertEqual(recovered, ["runs/r001-s002-x-a1"])
            self.assertEqual(runner.recover_crashed_attempts(root, "s3"), [])
            attempts = runner.load_attempts(root)
            self.assertEqual([a["status"] for a in attempts], ["completed", "interrupted"])
            self.assertTrue(runner.finalized(attempts[:1]))
            self.assertFalse(runner.finalized(attempts[1:]))
            path = runner.export_csv(root)
            first = path.read_bytes()
            path.unlink()
            self.assertEqual(runner.export_csv(root).read_bytes(), first)
            rows = list(csv.DictReader(path.open(encoding="utf-8")))
        self.assertEqual([r["run_index"] for r in rows], ["1", "2"])
        self.assertEqual(rows[0]["global_workflow_makespan_ns"], "1000000")
        self.assertEqual(rows[0]["cpu_lexical_prepare_sum_ns"], "0")       # a real zero stays zero
        self.assertEqual(rows[0]["cpu_t2_document_plan_sum_ns"], "")       # unavailable stays blank
        self.assertEqual(rows[1]["global_workflow_makespan_ns"], "")
        self.assertEqual((rows[0]["usable"], rows[1]["status"]), ("true", "interrupted"))


if __name__ == "__main__":
    unittest.main()
