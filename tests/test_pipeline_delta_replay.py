"""Opt-in Delta integration test. Writes only to isolated local temporary directories.

Install compatible pyspark + delta-spark and Java, then RUN_DELTA_TESTS=1
python -m unittest discover -s tests -p test_pipeline_delta_replay.py.
"""
import importlib.util
import os
import tempfile
import unittest
from datetime import date

@unittest.skipUnless(os.environ.get("RUN_DELTA_TESTS") == "1"
                     and importlib.util.find_spec("pyspark") and importlib.util.find_spec("delta"),
                     "opt-in local Delta runtime test")
class PipelineDeltaReplayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
        builder = (SparkSession.builder.master("local[2]").appName("pipeline-delta-replay")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
        cls.spark = configure_spark_with_delta_pip(builder).getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_insert_update_noop_and_late_replay(self):
        from modules.silver.merge import merge_to_silver
        spark = self.spark
        schema = "id STRING, amount INT, _row_hash STRING, _ingest_date DATE"
        def make(rows):
            return spark.createDataFrame(rows, schema)
        def current(path):
            return {r.id: r.amount for r in spark.read.format("delta").load(path).collect()}
        with tempfile.TemporaryDirectory() as root:
            path = root + "/silver"
            date1, date2 = date(2026, 1, 1), date(2026, 1, 2)
            initial = make([("a", 10, "hash10", date1)])
            merge_to_silver(spark, initial, path, ["id"])
            merge_to_silver(spark, initial, path, ["id"])
            self.assertEqual(current(path), {"a": 10})
            changed = make([("a", 20, "hash20", date2), ("b", 30, "hash30", date2)])
            merge_to_silver(spark, changed, path, ["id"])
            self.assertEqual(current(path), {"a": 20, "b": 30})
            merge_to_silver(spark, initial, path, ["id"])
            self.assertEqual(current(path), {"a": 20, "b": 30})
            corrected = make([("a", 25, "hash25", date2)])
            merge_to_silver(spark, corrected, path, ["id"])
            self.assertEqual(current(path), {"a": 25, "b": 30})
