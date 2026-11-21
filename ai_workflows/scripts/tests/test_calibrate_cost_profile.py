"""Unit tests for cost-profile calibration; no engine build, Ollama, or network."""

import importlib.util
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "calibrate-cost-profile.py"
spec = importlib.util.spec_from_file_location("calibrate_cost_profile", SCRIPT)
calibrate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(calibrate)


def task(task_id, run_ns, resource="inference", status="completed"):
    return {"id": task_id, "run_ns": run_ns, "resource": resource, "status": status}


class FamilyTests(unittest.TestCase):
    def test_families_match_engine_and_example(self):
        source = (ROOT / "engine/internal/workflow/priority.go").read_text(encoding="utf-8")
        struct = source.split("type Costs struct", 1)[1].split("}", 1)[0]
        self.assertEqual(tuple(re.findall(r'json:"([^"]+)"', struct)), calibrate.FAMILIES)
        example = json.loads((ROOT / "data/costs/development.json").read_text(encoding="utf-8"))
        self.assertEqual(tuple(example["costs"]), calibrate.FAMILIES)


class EstimateTests(unittest.TestCase):
    def test_samples_skip_unfinished_and_missing(self):
        record = {"metrics": {"tasks": [task("classify:a", 10), task("classify:b", None),
                                        task("classify:c", 5, status="failed"), task("prepare:a", 0, "cpu")]}}
        self.assertEqual(calibrate.task_samples(record), {"classify": [(10, "inference")], "prepare": [(0, "cpu")]})

    def test_equal_topology_weight_and_inference_only(self):
        pooled = {
            # T1: two classify samples, mean 100; T2: four, mean 300. Equal weight gives 200, not 233.
            "T1": {"classify": [(50, "inference"), (150, "inference")],
                   "combine": [(900, "inference"), (0, "coordination"), (0, "coordination")]},
            "T2": {"classify": [(300, "inference")] * 4},
        }
        families = calibrate.estimate(pooled)
        self.assertEqual(families["classify"]["estimate_ns"], 200)
        self.assertEqual(families["combine"]["estimate_ns"], 300)
        self.assertEqual(families["combine"]["inference_only_estimate_ns"], 900)
        self.assertEqual(families["combine"]["by_topology"]["T1"]["resources"], ["coordination", "inference"])

    def test_quantized_means_survive_where_medians_vanish(self):
        # Five tasks of about 0.1 ms on a 0.5 ms clock: one tick, four zeros.
        stats = calibrate.describe([0, 0, 500_000, 0, 0])
        self.assertEqual(stats["median_ns"], 0)
        self.assertEqual(stats["mean_ns"], 100_000)
        self.assertEqual(stats["nonzero_fraction"], 0.2)

    def test_profile_floor_imputation_and_missing(self):
        families = {name: {"estimate_ns": 1000.4} for name in calibrate.FAMILIES if name != "document-group"}
        families["membership"] = {"estimate_ns": 0.0}
        costs, sources = calibrate.build_profile(families)
        self.assertEqual(tuple(costs), calibrate.FAMILIES)
        self.assertEqual(costs["classify"], 1000)
        self.assertEqual(costs["membership"], 1)
        self.assertIn("floored at 1 ns", sources["membership"])
        self.assertEqual(costs["document-group"], 1000)
        self.assertIn("imputed from topic-group", sources["document-group"])
        del families["classify"]
        with self.assertRaises(ValueError):
            calibrate.build_profile(families)

    def test_sensitivity_uses_inference_only_reference(self):
        families = {"combine": {"inference_only_estimate_ns": 1000}}
        rows = calibrate.sensitivity({("T1", "T1-masterWorker-fifo-p4-c2"):
                                      {"combine": [(2000, "inference"), (0, "coordination")]}}, families)
        self.assertEqual(rows, [{"topology": "T1", "config_id": "T1-masterWorker-fifo-p4-c2", "combine": 2.0}])

    def test_default_name(self):
        campaign = {"settings": {"model": "qwen3:4b-instruct", "dataset": "/x/document-analysis-large"}}
        self.assertEqual(calibrate.default_name(campaign), "qwen3-4b-instruct-document-analysis-large-sequential-v1")


if __name__ == "__main__":
    unittest.main()
