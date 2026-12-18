"""Local Spark tests for canonical FHIR projection from both Bronze formats."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest



class AdfContractTests(unittest.TestCase):
    def test_json_branch_preserves_entry_as_string(self):
        root = Path(__file__).resolve().parents[1]
        pipeline = json.loads((root / "pipeline/PL_landing_to_bronze.json").read_text())
        cases = pipeline["properties"]["activities"][0]["typeProperties"]["activities"][0]["typeProperties"]["cases"]
        json_copy = next(c for c in cases if c["value"] == "json")["activities"][0]
        self.assertEqual(json_copy["inputs"][0]["referenceName"], "DS_Landing_JSON")
        self.assertEqual(json_copy["outputs"][0]["referenceName"], "DS_Bronze_Parquet")
        translator = json_copy["typeProperties"]["translator"]
        self.assertTrue(translator["mapComplexValuesToString"])
        self.assertIn({"source": {"path": "$['entry']"}, "sink": {"name": "entry", "type": "String"}},
                      translator["mappings"])


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "PySpark not installed")
class FhirReaderTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("fhir-reader-test")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_json_and_parquet_same_projection(self):
        from modules.silver.fhir import read_fhir_bundles, transform_fhir_resources
        entries = [
            {"resource": {"resourceType": "Patient", "id": "p1", "gender": "female"}},
            {"resource": {"resourceType": "Observation", "id": "o1",
                          "subject": {"reference": "urn:uuid:p1"},
                          "code": {"coding": [{"system": "http://loinc.org", "code": "123"}]},
                          "valueQuantity": {"value": 12.5, "unit": "mg"}}}
        ]
        bundle = {"resourceType": "Bundle", "type": "transaction", "entry": entries}
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "json"
            raw.mkdir()
            (raw / "bundle.json").write_text(json.dumps(bundle))
            pq = str(Path(tmp) / "parquet")
            self.spark.createDataFrame(
                [("Bundle", "transaction", json.dumps(entries))],
                "resourceType STRING, type STRING, entry STRING"
            ).write.mode("overwrite").parquet(pq)
            a = transform_fhir_resources(read_fhir_bundles(self.spark, str(raw))).orderBy("resource_id")
            b = transform_fhir_resources(read_fhir_bundles(self.spark, pq)).orderBy("resource_id")
            self.assertEqual(a.schema, b.schema)
            self.assertEqual(a.collect(), b.collect())

    def test_nested_encounter_links_and_timestamp_fallbacks(self):
        from modules.silver.fhir import read_fhir_bundles, transform_fhir_resources
        entries = [
            {"resource": {"resourceType": "Claim", "id": "cl1",
                          "item": [{"encounter": [{"reference": "urn:uuid:e1"}]},
                                   {"encounter": [{"reference": "urn:uuid:e1"}]}, {}]}},
            {"resource": {"resourceType": "ExplanationOfBenefit", "id": "eob1",
                          "item": [{"encounter": [{"reference": "urn:uuid:e1"}]}]}},
            {"resource": {"resourceType": "DocumentReference", "id": "doc1",
                          "context": {"encounter": [{"reference": "urn:uuid:e1"}]},
                          "date": "2026-12-17T01:02:03Z"}},
            {"resource": {"resourceType": "Claim", "id": "multi",
                          "item": [{"encounter": [{"reference": "urn:uuid:e1"},
                                                   {"reference": "urn:uuid:e2"}]}]}},
            {"resource": {"resourceType": "Provenance", "id": "prov",
                          "recorded": "2026-12-17T04:05:06Z"}},
        ]
        bundle = {"resourceType": "Bundle", "type": "transaction", "entry": entries}
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "json"
            raw.mkdir()
            (raw / "bundle.json").write_text(json.dumps(bundle))
            pq = str(Path(tmp) / "parquet")
            self.spark.createDataFrame(
                [("Bundle", "transaction", json.dumps(entries))],
                "resourceType STRING, type STRING, entry STRING"
            ).write.mode("overwrite").parquet(pq)
            a = transform_fhir_resources(read_fhir_bundles(self.spark, str(raw))).orderBy("resource_id")
            b = transform_fhir_resources(read_fhir_bundles(self.spark, pq)).orderBy("resource_id")
            self.assertEqual(a.schema, b.schema)
            self.assertEqual(a.collect(), b.collect())
            rows = {r.resource_id: r for r in a.collect()}
            self.assertEqual(len(rows), 5)
            for key in ("cl1", "eob1", "doc1"):
                self.assertEqual(rows[key].encounter_reference, "urn:uuid:e1")
            self.assertIsNone(rows["multi"].encounter_reference)
            self.assertEqual(rows["doc1"].start_at, "2026-12-17T01:02:03Z")
            self.assertEqual(rows["prov"].start_at, "2026-12-17T04:05:06Z")

    def test_lost_entry_rejected(self):
        from modules.silver.fhir import read_fhir_bundles
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "data")
            self.spark.createDataFrame([("Bundle",)], "resourceType STRING").write.parquet(path)
            with self.assertRaises(ValueError):
                read_fhir_bundles(self.spark, path)


if __name__ == "__main__":
    unittest.main()
