"""Read Synthea R4 bundles and retain an analytics-friendly resource projection.

Raw nested JSON remains in Bronze. This intentionally is not a lossless FHIR model.
"""
from pyspark.sql import functions as F

CODINGS = "ARRAY<STRUCT<system:STRING,code:STRING>>"
CONCEPT = f"STRUCT<coding:{CODINGS}>"
REFERENCE = "STRUCT<reference:STRING>"
PERIOD = "STRUCT<start:STRING,end:STRING>"
QUANTITY = "STRUCT<value:DOUBLE,unit:STRING,system:STRING,code:STRING>"
RESOURCE = f"""STRUCT<
 resourceType:STRING,id:STRING,meta:STRUCT<lastUpdated:STRING>,
 status:STRING,clinicalStatus:{CONCEPT},gender:STRING,birthDate:STRING,
 subject:{REFERENCE},patient:{REFERENCE},encounter:{REFERENCE},context:{REFERENCE},
 medicationReference:{REFERENCE},serviceProvider:{REFERENCE},provider:{REFERENCE},
 code:{CONCEPT},medicationCodeableConcept:{CONCEPT},vaccineCode:{CONCEPT},
 class:STRUCT<system:STRING,code:STRING>,
 period:{PERIOD},performedPeriod:{PERIOD},effectivePeriod:{PERIOD},billablePeriod:{PERIOD},
 effectiveDateTime:STRING,performedDateTime:STRING,onsetDateTime:STRING,
 abatementDateTime:STRING,recordedDate:STRING,authoredOn:STRING,created:STRING,
 occurrenceDateTime:STRING,started:STRING,valueQuantity:{QUANTITY},
 valueCodeableConcept:{CONCEPT},
 component:ARRAY<STRUCT<code:{CONCEPT},valueQuantity:{QUANTITY},valueCodeableConcept:{CONCEPT}>>,
 claim:{REFERENCE},insurer:{REFERENCE},outcome:STRING>"""
BUNDLE_SCHEMA = f"resourceType STRING, type STRING, entry ARRAY<STRUCT<resource:{RESOURCE}>>"


def read_fhir_bundles(spark, path):
    bundles = (spark.read.option("multiLine", True).option("mode", "FAILFAST")
               .option("recursiveFileLookup", True).option("pathGlobFilter", "*.json")
               .schema(BUNDLE_SCHEMA).json(path))
    if bundles.filter((~F.col("resourceType").eqNullSafe("Bundle")) |
                      F.col("entry").isNull() | (F.size("entry") == 0)).limit(1).count():
        raise ValueError("Invalid or empty FHIR bundle")
    return bundles.select(F.explode("entry").alias("entry")).select("entry.resource.*")


def transform_fhir_resources(df):
    """One row per FHIR resource; preserve all codings and observation components."""
    def ref(*paths):
        return F.coalesce(*[F.col(p) for p in paths])

    def ts(*paths):
        return F.to_timestamp(F.coalesce(*[F.col(p) for p in paths]))

    # Some resource types use context as a non-reference object (e.g. DocumentReference).
    # The typed projection intentionally only extracts context.reference if present.
    return df.select(
        F.col("resourceType").alias("resource_type"),
        F.col("id").alias("resource_id"),
        F.to_timestamp("meta.lastUpdated").alias("source_last_updated"),
        "status", "gender", F.col("birthDate").alias("birth_date"),
        ref("subject.reference", "patient.reference").alias("patient_reference"),
        ref("encounter.reference", "context.reference").alias("encounter_reference"),
        F.col("medicationReference.reference").alias("medication_reference"),
        F.col("serviceProvider.reference").alias("service_provider_reference"),
        F.col("provider.reference").alias("provider_reference"),
        F.col("claim.reference").alias("claim_reference"),
        F.col("insurer.reference").alias("insurer_reference"),
        F.coalesce("code.coding", "medicationCodeableConcept.coding", "vaccineCode.coding").alias("codings"),
        F.col("clinicalStatus.coding").alias("clinical_status_codes"),
        F.col("class").alias("encounter_class"),
        ts("effectiveDateTime", "performedDateTime", "onsetDateTime", "occurrenceDateTime",
           "period.start", "performedPeriod.start", "effectivePeriod.start",
           "billablePeriod.start", "authoredOn", "created", "started", "recordedDate").alias("start_at"),
        ts("abatementDateTime", "period.end", "performedPeriod.end",
           "effectivePeriod.end", "billablePeriod.end").alias("end_at"),
        F.col("valueQuantity").alias("value_quantity"),
        F.col("valueCodeableConcept.coding").alias("value_codes"),
        F.col("component").alias("observation_components"),
        "outcome"
    )
