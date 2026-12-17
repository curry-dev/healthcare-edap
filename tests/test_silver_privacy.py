"""Privacy contract tests; Spark tests run when PySpark is installed."""
import importlib.util
import unittest
from modules.config.dataset_config import dataset_config


class PrivacyConfigTests(unittest.TestCase):
    def test_all_datasets_reviewed(self):
        for name, config in dataset_config.items():
            with self.subTest(dataset=name):
                reviewed = set(config["privacy"]["reviewed_columns"])
                self.assertTrue(reviewed)
                self.assertTrue(set(config["privacy"]["null_columns"]) <= reviewed)
                self.assertFalse(set(config["business_key"]) & set(config["privacy"]["null_columns"]))

    def test_protected_codes_not_allowed(self):
        policy = dataset_config["observations"]["privacy"]
        self.assertIn("56799-0", policy["protected_observation_codes"])
        self.assertTrue(set(policy["protected_observation_codes"]).isdisjoint(
            policy["reviewed_text_observation_codes"]))


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "PySpark not installed")
class PrivacySparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("silver-privacy-test")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_observation_values_and_schema(self):
        from modules.common.privacy import validate_privacy_schema, minimize_sensitive_fields
        config = dataset_config["observations"]
        df = self.spark.createDataFrame(
            [("56799-0", "text", "synthetic street"), ("29554-3", "text", "narrative"),
             ("unknown", "text", "unreviewed"), ("72166-2", "text", "Never smoker"),
             ("123", "numeric", "2.5"), ("123", "numeric", "invalid text")],
            "code STRING, type STRING, value STRING")
        validate_privacy_schema(df, config)
        out = minimize_sensitive_fields(df, config)
        self.assertEqual(out.schema, df.schema)
        actual = sorted((r.code, r.type, r.value or "") for r in out.collect())
        self.assertIn(("56799-0", "text", ""), actual)
        self.assertIn(("29554-3", "text", ""), actual)
        self.assertIn(("unknown", "text", ""), actual)
        self.assertIn(("72166-2", "text", "Never smoker"), actual)
        self.assertIn(("123", "numeric", "2.5"), actual)
        self.assertIn(("123", "numeric", ""), actual)

    def test_patient_identifiers_and_gender(self):
        from modules.common.privacy import validate_privacy_schema, minimize_sensitive_fields
        from modules.common.normalize_values import normalize_values
        config = dataset_config["patients"]
        df = self.spark.createDataFrame(
            [("patient-1", "synthetic name", "synthetic city", "F", 100)],
            "id STRING, first STRING, city STRING, gender STRING, income LONG")
        validate_privacy_schema(df, config)
        clean = normalize_values(minimize_sensitive_fields(df, config), config)
        self.assertNotIn("first", clean.columns)
        row = clean.first()
        self.assertEqual(row.id, "patient-1")
        self.assertEqual(row.gender, "female")
        self.assertIsNone(row.city)
        self.assertIsNone(row.income)

    def test_unreviewed_field_fails_closed(self):
        from modules.common.privacy import validate_privacy_schema
        df = self.spark.createDataFrame([("synthetic",)], "new_sensitive_column STRING")
        with self.assertRaises(ValueError):
            validate_privacy_schema(df, dataset_config["patients"])


if __name__ == "__main__":
    unittest.main()
