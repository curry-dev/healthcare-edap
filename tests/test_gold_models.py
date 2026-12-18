"""Synthetic Spark tests; run with python -m unittest discover -s tests -p test_gold_models.py."""
import importlib.util
import unittest
from datetime import datetime

@unittest.skipUnless(importlib.util.find_spec("pyspark"), "requires PySpark")
class GoldModelsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = SparkSession.builder.master("local[2]").appName("gold-tests").getOrCreate()
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_source_scoped_keys(self):
        from modules.gold.models import key
        df = self.spark.createDataFrame([("same",), (None,)], "id STRING")
        rows = df.select(key("csv_patient", "id").alias("csv"),
                         key("fhir_Patient", "id").alias("fhir")).collect()
        self.assertNotEqual(rows[0].csv, rows[0].fhir)
        self.assertIsNone(rows[1].csv)

    def test_inpatient_readmission_and_outpatient(self):
        from modules.gold.models import fact_encounter
        rows = [
            ("1", "p", "d", "o", "i", datetime(2026,1,1), datetime(2026,1,3), "inpatient"),
            ("2", "p", "d", "o", "i", datetime(2026,1,5), datetime(2026,1,5), "outpatient"),
            ("3", "p", "d", "o", "i", datetime(2026,1,20), datetime(2026,1,21), "inpatient"),
            ("4", "p", "d", "o", "i", datetime(2026,3,1), datetime(2026,3,2), "inpatient"),
        ]
        df = self.spark.createDataFrame(rows, "id STRING, patient STRING, provider STRING, organization STRING, payer STRING, start TIMESTAMP, stop TIMESTAMP, encounterclass STRING")
        from pyspark.sql import functions as F
        for c in ("code","reasoncode"):
            df = df.withColumn(c, F.lit("x"))
        for c in ("base_encounter_cost","total_claim_cost","payer_coverage"):
            df = df.withColumn(c, F.lit(10))
        result = {r.event_date.isoformat(): r.readmission_30d_candidate
                  for r in fact_encounter(df).select("event_date","readmission_30d_candidate").collect()}
        self.assertEqual(result, {"2026-01-01":False, "2026-01-05":False,
                                  "2026-01-20":True, "2026-03-01":False})

if __name__ == "__main__":
    unittest.main()
