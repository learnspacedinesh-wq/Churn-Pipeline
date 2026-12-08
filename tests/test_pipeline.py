"""Unit tests - run the whole flow against a throw-away Prefect test server.

    python -m unittest discover -s tests -v
"""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd
from prefect.testing.utilities import prefect_test_harness

import pipeline


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.harness = prefect_test_harness()
        cls.harness.__enter__()
        cls.tmp = tempfile.TemporaryDirectory()
        out = Path(cls.tmp.name)
        with patch.object(pipeline, "OUTPUT_DIR", out), \
                patch.object(pipeline, "LOG_FILE", out / "pipeline.log"):
            cls.result = pipeline.telecom_churn_pipeline()
        cls.out = out

    @classmethod
    def tearDownClass(cls):
        cls.harness.__exit__(None, None, None)
        import logging
        for name in ("prefect.flow_runs", "prefect.task_runs", "churn-pipeline"):
            for h in list(logging.getLogger(name).handlers):
                if isinstance(h, logging.FileHandler):
                    h.close()
                    logging.getLogger(name).removeHandler(h)
        cls.tmp.cleanup()

    def test_ingestion(self):
        self.assertEqual(self.result["dataset"]["rows"], 7043)
        self.assertEqual(self.result["dataset"]["columns"], 21)

    def test_missing_values_are_imputed(self):
        pre = self.result["preprocessing"]
        self.assertEqual(pre["missing_values_before"].get("TotalCharges"), 11)
        self.assertEqual(pre["imputation"]["TotalCharges"]["strategy"], "median")
        self.assertEqual(pre["missing_values_after"], 0)
        cleaned = pd.read_csv(self.out / "cleaned_data.csv")
        self.assertEqual(int(cleaned.isna().sum().sum()), 0)

    def test_normalization_ranges(self):
        norm = pd.read_csv(self.out / "normalized_data.csv")
        for col in pipeline.NUMERIC_COLS:
            self.assertAlmostEqual(norm[col + "_minmax"].min(), 0.0)
            self.assertAlmostEqual(norm[col + "_minmax"].max(), 1.0)
            self.assertAlmostEqual(norm[col + "_zscore"].mean(), 0.0, places=6)

    def test_encoding_and_binning(self):
        enc = pd.read_csv(self.out / "encoded_features.csv")
        self.assertTrue(set(enc["Churn"].unique()) <= {0, 1})
        self.assertIn("Contract_Month-to-month", enc.columns)
        self.assertEqual(len(self.result["binning"]["tenure_group"]), 4)
        self.assertEqual(len(self.result["binning"]["charge_band"]), 4)

    def test_eda_outputs(self):
        eda = self.result["eda"]
        self.assertEqual(eda["categorical_vs_churn"][0]["feature"], "Contract")
        self.assertLess(eda["pearson_with_churn"]["tenure"], 0)  # longer tenure -> less churn
        self.assertGreater(self.result["model"]["metrics"]["roc_auc"], 0.75)
        for chart in self.result["charts"]:
            self.assertTrue((self.out / chart["file"]).is_file(), chart["file"])

    def test_results_published(self):
        saved = json.loads((self.out / "latest.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["dataset"]["rows"], 7043)
        history = json.loads((self.out / "run_history.json").read_text(encoding="utf-8"))
        self.assertGreaterEqual(len(history), 1)
        self.assertTrue((self.out / "pipeline.log").stat().st_size > 0)


if __name__ == "__main__":
    unittest.main()
