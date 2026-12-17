"""Run: python -m unittest discover -s tests -p test_silver_validation.py."""
import unittest
import importlib.util
import json
from pathlib import Path
from modules.config.dataset_config import dataset_config
from modules.config.validation_config import RELATIONSHIPS


class ValidationConfigTests(unittest.TestCase):
    def test_relationship_config_matches_reviewed_schemas(self):
        for source, relationships in RELATIONSHIPS.items():
            columns = dataset_config[source]["privacy"]["reviewed_columns"]
            for column, parent, parent_key, nullable in relationships:
                self.assertIn(column, columns)
                self.assertIn(parent_key, dataset_config[parent]["business_key"])
                self.assertIsInstance(nullable, bool)
        self.assertIn(("encounter", "encounters", "id", True), RELATIONSHIPS["observations"])

    def test_job_has_sequential_gate(self):
        root = Path(__file__).resolve().parents[1]
        job = json.loads((root / "databricks/jobs/JOB_Bronze_To_Silver.json").read_text())
        tasks = {t["task_key"]: t for t in job["tasks"]}
        self.assertEqual(tasks["Validate_Silver"]["depends_on"], [{"task_key": "ForEach_Dataset"}])
        self.assertEqual(tasks["Register_Silver_Tables"]["depends_on"], [{"task_key": "Validate_Silver"}])
        self.assertEqual(tasks["Validate_Silver"]["run_if"], "ALL_SUCCESS")
        self.assertEqual(tasks["Register_Silver_Tables"]["run_if"], "ALL_SUCCESS")


@unittest.skipUnless(importlib.util.find_spec("pyspark") and importlib.util.find_spec("delta"),
                     "Spark/Delta dependencies not installed")
class SparkValidationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("silver-validation-test")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_optional_foreign_key(self):
        from modules.silver.validation import foreign_key_counts
        parent = self.spark.createDataFrame([("p1",), ("p2",)], "id STRING")
        child = self.spark.createDataFrame([("p1",), (None,), ("",), ("unknown",)], "patient STRING")
        self.assertEqual(foreign_key_counts(child, parent, "patient", "id", True), (0, 1))
        self.assertEqual(foreign_key_counts(child, parent, "patient", "id", False), (2, 1))

    def test_identifiers(self):
        from modules.common.unity_catalog import identifier
        self.assertEqual(identifier("hdp"), "`hdp`")
        with self.assertRaises(ValueError):
            identifier("hdp; DROP TABLE test")


if __name__ == "__main__":
    unittest.main()
