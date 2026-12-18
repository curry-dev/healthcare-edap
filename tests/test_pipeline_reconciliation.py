"""Pure checks plus optional Spark tests. No real healthcare data is used."""
import importlib.util
import unittest
from decimal import Decimal
from modules.testing.checks import copy_count_checks, same_total


class ReconciliationChecksTest(unittest.TestCase):
    def test_decimal_equivalence(self):
        self.assertTrue(same_total(Decimal("12.30"), Decimal("12.300")))
        self.assertFalse(same_total(Decimal("0"), None))
        self.assertTrue(same_total(None, None))
        self.assertFalse(same_total(Decimal("12.30"), Decimal("12.31")))

    def test_adf_copy_counts(self):
        counts = {"claims": {"rowsRead": 10, "rowsCopied": 9, "rowsSkipped": 1}}
        self.assertEqual(copy_count_checks(counts, ["claims"]),
                         [("claims", "adf_rows_copied", 9, 10),
                          ("claims", "adf_rows_skipped", 1, 0)])

    def test_reject_missing_or_untrusted_counters(self):
        for counts in ({}, {"claims": {"rowsRead": "10", "rowsCopied": 10}},
                       {"claims": {"rowsRead": True, "rowsCopied": 1}},
                       {"claims": {"rowsRead": 1, "rowsCopied": -1}}):
            with self.subTest(counts=counts), self.assertRaises(ValueError):
                copy_count_checks(counts, ["claims"])


@unittest.skipUnless(importlib.util.find_spec("pyspark") and importlib.util.find_spec("delta"),
                     "requires PySpark and delta-spark")
class SparkReconciliationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = SparkSession.builder.master("local[2]").appName("gold-reconciliation-tests").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_detect_same_count_changed_value(self):
        from modules.testing.reconciliation import compare_rows
        a = self.spark.createDataFrame([("a", 1), ("b", 2)], "id STRING, amount INT")
        b = self.spark.createDataFrame([("a", 1), ("b", 3)], "id STRING, amount INT")
        self.assertEqual(compare_rows(a, b), (1, 1))

    def test_detect_duplicate_and_null(self):
        from modules.testing.reconciliation import compare_rows
        a = self.spark.createDataFrame([("a", None)], "id STRING, amount INT")
        b = self.spark.createDataFrame([("a", None), ("a", None)], "id STRING, amount INT")
        self.assertEqual(compare_rows(a, b), (0, 1))
        self.assertEqual(compare_rows(a, a), (0, 0))

    def test_totals_distinguish_null_and_zero(self):
        from modules.testing.reconciliation import totals
        a = self.spark.createDataFrame([(None,), (Decimal("0.00"),)], "amount DECIMAL(18,2)")
        self.assertEqual(totals(a, ["amount"]), {"amount_sum": Decimal("0.00"), "amount_non_null": 1})


if __name__ == "__main__":
    unittest.main()
