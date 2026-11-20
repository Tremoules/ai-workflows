"""Unit tests for the campaign analyzer against hand-calculated values.

Requires the analysis venv (pandas, numpy, matplotlib); skipped otherwise.
"""

import importlib.util
import unittest
from pathlib import Path

try:
    import numpy as np
    import pandas as pd
except ImportError:  # pragma: no cover - plain interpreter without the venv
    pd = None

SCRIPT = Path(__file__).resolve().parents[1] / "analyze-benchmarks.py"


def load_module():
    spec = importlib.util.spec_from_file_location("analyze_benchmarks", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def config(topology, executor, policy, workers, limit, role="concurrent"):
    return {"config_id": f"{topology}-{executor}-{policy}-p{workers}-c{limit}", "topology": topology,
            "executor": executor, "policy": policy, "workers": workers, "inference_limit": limit, "role": role}


@unittest.skipIf(pd is None, "analysis venv not active")
class AnalyzerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.an = load_module()
        cls.seq = config("T1", "sequential", "fifo", 1, 1, "baseline")
        cls.mw = config("T1", "masterWorker", "fifo", 4, 1)
        cls.mw2 = config("T1", "masterWorker", "fifo", 4, 2)
        cls.campaign = {
            "settings": {"repetitions": 3, "declared_server_parallelism": 1},
            "matrix": {"configs": [cls.seq, cls.mw, cls.mw2], "excluded": []},
            "ranking": {"min_usable": 3, "max_failure_rate": 0.0, "require_output_complete": True,
                        "min_accuracy": None},
        }
        rows = []
        # Round 3 concurrent fails; round 4 has only a baseline. Missing cells stay NaN.
        makespans = {"seq": [100, 120, 110, 130], "mw": [50, 40, None, None], "mw2": [25, 30, 20, None]}
        for name, item in (("seq", cls.seq), ("mw", cls.mw), ("mw2", cls.mw2)):
            for round_number, value in enumerate(makespans[name], 1):
                if name != "seq" and round_number == 4:
                    continue
                failed = value is None
                rows.append({"config_id": item["config_id"], "round": round_number, "usable": not failed,
                             "status": "completed", "slot_id": f"r{round_number}-{name}",
                             **{k: item[k] for k in ("topology", "executor", "policy", "workers", "inference_limit", "role")},
                             "global_workflow_makespan_ns": value, "global_time_to_failure_ns": 7 if failed else None,
                             "model_digest": "d", "backend_version": "v", "corpus_sha256": "c", "binary_sha256": "b",
                             "assignment_accuracy": 1.0, "output_complete": True, "ollama_backend_output_tokens": 100,
                             "global_registered_tasks": 10, "ollama_cached_prompt_tokens_per_prompt_token": None})
        cls.df = pd.DataFrame(rows)

    def test_paired_ratio_hand_calculated(self):
        result = self.an.paired_ratio(pd.Series([100, 120, 110], index=[1, 2, 3]),
                                      pd.Series([50, 40], index=[1, 2]), bootstrap=0)
        # Paired rounds 1 and 2 only: median(100, 120) / median(50, 40) = 110 / 45.
        self.assertEqual(result["n_pairs"], 2)
        self.assertAlmostEqual(result["ratio"], 110 / 45)
        self.assertTrue(np.isnan(result["ci_low"]))
        empty = self.an.paired_ratio(pd.Series([1.0], index=[1]), pd.Series([2.0], index=[2]))
        self.assertEqual(empty["n_pairs"], 0)

    def test_bootstrap_ci_brackets_estimate_and_is_seeded(self):
        a = pd.Series([100, 120, 110, 105, 115], index=range(5))
        b = pd.Series([50, 60, 55, 52, 58], index=range(5))
        first = self.an.paired_ratio(a, b, bootstrap=2000, seed=3)
        self.assertEqual(first, self.an.paired_ratio(a, b, bootstrap=2000, seed=3))
        self.assertLessEqual(first["ci_low"], first["ratio"])
        self.assertGreaterEqual(first["ci_high"], first["ratio"])

    def test_speedups_and_labels(self):
        comparisons = self.an.compare(self.df, self.campaign, bootstrap=0)
        speed = comparisons[comparisons["comparison"] == "speedup"].set_index("candidate_config")
        self.assertAlmostEqual(speed.loc[self.mw["config_id"], "ratio"], 110 / 45)
        self.assertEqual(speed.loc[self.mw["config_id"], "label"], "speedup")
        # Rounds 1-3 pair: median(100, 120, 110) / median(25, 30, 20) = 110 / 25.
        self.assertAlmostEqual(speed.loc[self.mw2["config_id"], "ratio"], 110 / 25)
        self.assertEqual(speed.loc[self.mw2["config_id"], "label"], "configuration_speedup")
        limit = comparisons[comparisons["comparison"] == "inference_limit"].iloc[0]
        self.assertAlmostEqual(limit["ratio"], 45 / 27.5)   # rounds 1-2: median(50, 40) / median(25, 30)

    def test_summary_rates_and_missing_values(self):
        comparisons = self.an.compare(self.df, self.campaign, bootstrap=0)
        summary = self.an.summarize(self.df, self.campaign, comparisons).set_index("config_id")
        mw = summary.loc[self.mw["config_id"]]
        self.assertEqual(mw["n_usable"], 2)
        self.assertAlmostEqual(mw["failure_rate"], 1 / 3)
        self.assertEqual(mw["time_to_failure_median_ns"], 7)
        self.assertEqual(mw["makespan_median_ns"], 45)
        self.assertAlmostEqual(mw["speedup_per_worker"], 110 / 45 / 4)
        self.assertTrue(np.isnan(mw["ollama_cached_prompt_tokens_per_prompt_token_median"]))
        ranking = self.an.rank(summary.reset_index(), comparisons, self.df, self.campaign, 0, 0)
        eligible = list(ranking["T1"]["eligible"]["config_id"])
        self.assertEqual(eligible, [self.mw2["config_id"], self.seq["config_id"]])   # mw has a failure
        self.assertEqual(ranking["T1"]["leader_comparisons"][0]["n_pairs"], 3)

    def test_completeness(self):
        schedule = [{"config_id": c["config_id"], "slot_id": f"r{r}-{c['config_id']}"}
                    for c in (self.seq, self.mw, self.mw2) for r in (1, 2, 3, 4)]
        table = self.an.completeness(self.df, self.campaign, schedule).set_index("config_id")
        self.assertEqual(table.loc[self.mw["config_id"], "missing_slots"], 1)
        self.assertEqual(table.loc[self.mw["config_id"], "failed"], 1)
        self.assertTrue(table.loc[self.mw["config_id"], "below_target"])
        self.assertFalse(table.loc[self.seq["config_id"], "below_target"])


if __name__ == "__main__":
    unittest.main()
