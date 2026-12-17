"""Run from repository root: python -m unittest discover -s tests -p test_silver_quality.py."""
import unittest
import importlib.util

from modules.config.dataset_config import dataset_config


class ConfigTests(unittest.TestCase):
    def test_all_datasets_have_quality_configuration(self):
        self.assertEqual(len(dataset_config), 11)
        for c in dataset_config.values():
            self.assertEqual(c["business_key"], c["dedup_cols"])
            self.assertIn("quality", c)

    def test_known_source_anomaly_is_a_warning(self):
        c = dataset_config["medications"]["quality"]
        self.assertIn("chronology", c["warnings"])
        self.assertNotIn("chronology", c["rules"])


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "PySpark not installed")
class SparkQualityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("silver-quality-test")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_cast_errors_duplicates_conflicts_and_warnings(self):
        from modules.common.datatype_conversions import apply_data_types
        from modules.common.data_quality import annotate_quality, quality_metrics, valid_records
        from modules.silver.dedup import remove_duplicates
        config = {"business_key": ["id"], "integer_columns": ["amount"],
                  "quality": {"required": ["amount"],
                              "warnings": {"nonnegative": "amount >= 0"}}}
        df = self.spark.createDataFrame(
            [("ok", "1"), ("ok", "1"), ("amb", "2"), ("amb", "3"),
             (None, "1"), ("bad", "x"), ("warn", "-1")], "id STRING, amount STRING")
        typed = apply_data_types(df, config, track_failures=True)
        tagged = annotate_quality(typed, config)
        metrics = quality_metrics(tagged)
        self.assertEqual(metrics["input_rows"], 7)
        self.assertEqual(metrics["rejected_rows"], 4)
        self.assertEqual(metrics["valid_rows"], 3)
        self.assertEqual(metrics["warning_rows"], 2)  # bad cast -> unknown predicate; warn row
        self.assertEqual(metrics["rule_counts"]["conflicting_business_key"], 2)
        self.assertEqual(metrics["rule_counts"]["cast:amount"], 1)
        clean = valid_records(tagged)
        self.assertFalse(any(c.startswith("_dq_") for c in clean.columns))
        self.assertEqual(remove_duplicates(clean, ["id"]).count(), 2)

    def test_ranked_fhir_versions_not_flagged_as_conflicts(self):
        from modules.common.data_quality import annotate_quality, quality_metrics
        df = self.spark.createDataFrame([("a", "2026-01-01", "old"), ("a", "2026-01-02", "new")],
                                        "id STRING, version STRING, value STRING")
        tagged = annotate_quality(df, {"business_key": ["id"]}, ["version"])
        self.assertEqual(quality_metrics(tagged)["rejected_rows"], 0)


if __name__ == "__main__":
    unittest.main()
