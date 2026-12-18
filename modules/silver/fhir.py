"""Read Synthea R4 bundles and retain an analytics-friendly resource projection.

Bronze may contain raw JSON or Parquet bundles with serialized JSON entries.
This intentionally is not a lossless Silver FHIR model.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, BinaryType, StringType

CODINGS = "ARRAY<STRUCT<system:STRING,code:STRING>>"
CONCEPT = f"STRUCT<coding:{CODINGS}>"
REFERENCE = "STRUCT<reference:STRING>"
PERIOD = "STRUCT<start:STRING,end:STRING>"
QUANTITY = "STRUCT<value:DOUBLE,unit:STRING,system:STRING,code:STRING>"
RESOURCE = f"""STRUCT<
 resourceType:STRING,id:STRING,meta:STRUCT<lastUpdated:STRING>,
 status:STRING,clinicalStatus:{CONCEPT},gender:STRING,birthDate:STRING,
 subject:{REFERENCE},patient:{REFERENCE},encounter:{REFERENCE},
 context:STRUCT<reference:STRING,encounter:ARRAY<{REFERENCE}>,period:{PERIOD}>,
 item:ARRAY<STRUCT<encounter:ARRAY<{REFERENCE}>>>,
 medicationReference:{REFERENCE},serviceProvider:{REFERENCE},provider:{REFERENCE},
 code:{CONCEPT},medicationCodeableConcept:{CONCEPT},vaccineCode:{CONCEPT},
 class:STRUCT<system:STRING,code:STRING>,
 period:{PERIOD},performedPeriod:{PERIOD},effectivePeriod:{PERIOD},billablePeriod:{PERIOD},
 effectiveDateTime:STRING,performedDateTime:STRING,onsetDateTime:STRING,
 abatementDateTime:STRING,recordedDate:STRING,authoredOn:STRING,created:STRING,
 occurrenceDateTime:STRING,started:STRING,date:STRING,issued:STRING,recorded:STRING,
 valueQuantity:{QUANTITY},
 valueCodeableConcept:{CONCEPT},
 component:ARRAY<STRUCT<code:{CONCEPT},valueQuantity:{QUANTITY},valueCodeableConcept:{CONCEPT}>>,
 claim:{REFERENCE},insurer:{REFERENCE},outcome:STRING>"""
BUNDLE_SCHEMA = f"resourceType STRING, type STRING, entry ARRAY<STRUCT<resource:{RESOURCE}>>"


def _file_groups(paths):
    """Recognize ordinary ADF Parquet extensions and legacy JSON filenames."""
    parquet = sorted(p for p in paths if p.lower().endswith(".parquet"))
    json_named = sorted(p for p in paths if p.lower().endswith(".json"))
    return parquet, json_named


def _detect_bundle_files(spark, path):
    # Read file metadata only; do not collect bundle contents or clinical fields.
    listing = (spark.read.format("binaryFile").option("recursiveFileLookup", True)
               .load(path).select("path").collect())
    parquet, json_named = _file_groups([r["path"] for r in listing])
    if json_named:
        # ADF PreserveHierarchy can retain the source filename. Check a representative
        # JSON-named file for the Parquet magic header (PAR1).
        signature = (spark.read.format("binaryFile").load(json_named[0])
                     .select(F.substring("content", 1, 4).cast("string").alias("magic"))
                     .first()["magic"])
        if signature == "PAR1":
            parquet.extend(json_named)
            json_named = []
    if parquet and json_named:
        raise ValueError("Mixed JSON and Parquet FHIR partition; use one complete Bronze format")
    if not parquet and not json_named:
        raise ValueError("No JSON or Parquet FHIR bundles found in Bronze partition")
    return ("parquet", parquet) if parquet else ("json", json_named)


def _read_parquet_bundles(spark, files):
    df = spark.read.parquet(*files)
    missing = {"resourceType", "entry"} - set(df.columns)
    if missing:
        raise ValueError("FHIR Parquet must preserve the bundle resourceType and complete entry array")
    entry_type = df.schema["entry"].dataType
    if isinstance(entry_type, StringType):
        entry_json = F.col("entry")
    elif isinstance(entry_type, BinaryType):
        entry_json = F.decode("entry", "UTF-8")
    elif isinstance(entry_type, ArrayType):
        # Also accept native nested Parquet created by Spark/Data Flow.
        entry_json = F.to_json("entry", {"ignoreNullFields": "false"})
    else:
        raise ValueError("FHIR Parquet entry must be a JSON string, UTF-8 binary, or nested array")
    return df.select(
        F.col("resourceType").cast("string").alias("resourceType"),
        F.from_json(entry_json, f"ARRAY<STRUCT<resource:{RESOURCE}>>",
                    {"mode": "FAILFAST"}).alias("entry"))


def read_fhir_bundles(spark, path):
    """Read a complete, homogeneous Bronze partition in JSON or Parquet format."""
    file_format, files = _detect_bundle_files(spark, path)
    if file_format == "parquet":
        bundles = _read_parquet_bundles(spark, files)
    else:
        bundles = (spark.read.option("multiLine", True).option("mode", "FAILFAST")
                   .schema(BUNDLE_SCHEMA).json(files))
    if bundles.filter((~F.col("resourceType").eqNullSafe("Bundle")) |
                      F.col("entry").isNull() | (F.size("entry") == 0)).limit(1).count():
        raise ValueError("Invalid or empty FHIR bundle")
    resources = bundles.select(F.explode("entry").alias("entry")).select("entry.resource.*")
    if resources.filter(F.col("resourceType").isNull() | F.col("id").isNull()).limit(1).count():
        raise ValueError("FHIR bundle contains an entry without a resource type or ID")
    if file_format == "parquet":
        # All these resources in the supplied Synthea pack have patient references;
        # these three clinical types also have code.coding. Reject lossy legacy
        # Parquet projections rather than report successful but incomplete Silver.
        patient_types = ("Encounter", "Condition", "Observation", "Procedure", "MedicationRequest")
        code_types = ("Condition", "Observation", "Procedure")
        missing_patient = (F.col("resourceType").isin(*patient_types) &
                           F.coalesce("subject.reference", "patient.reference").isNull())
        missing_code = (F.col("resourceType").isin(*code_types) &
                        (F.col("code.coding").isNull() | (F.size("code.coding") == 0)))
        if resources.filter(missing_patient | missing_code).limit(1).count():
            raise ValueError("FHIR Parquet lost clinical references or codings; reingest complete entry JSON from Landing")
    return resources


def transform_fhir_resources(df):
    """One row per FHIR resource; preserve all codings and observation components."""
    def ref(*paths):
        return F.coalesce(*[F.col(p) for p in paths])

    def ts(*paths):
        return F.coalesce(*[F.col(p) for p in paths])

    # DocumentReference.context.encounter and Claim/EOB.item.encounter are
    # arrays. Preserve an unambiguous encounter reference without multiplying
    # the resource grain or arbitrarily selecting one of several encounters.
    empty_refs = F.array().cast(f"ARRAY<{REFERENCE}>")
    empty_items = F.array().cast(f"ARRAY<STRUCT<encounter:ARRAY<{REFERENCE}>>>")
    item_refs = F.flatten(F.transform(F.coalesce("item", empty_items),
                                     lambda item: F.coalesce(item["encounter"], empty_refs)))
    nested_refs = F.concat(F.coalesce("context.encounter", empty_refs), item_refs)
    reference_values = F.array_distinct(F.filter(
        F.transform(nested_refs, lambda r: r["reference"]),
        lambda r: r.isNotNull() & (F.trim(r) != "")))
    single_nested = F.when(F.size(reference_values) == 1, F.get(reference_values, 0))

    return df.select(
        F.col("resourceType").alias("resource_type"),
        F.col("id").alias("resource_id"),
        F.col("meta.lastUpdated").alias("source_last_updated"),
        "status", "gender", F.col("birthDate").alias("birth_date"),
        ref("subject.reference", "patient.reference").alias("patient_reference"),
        F.coalesce(ref("encounter.reference", "context.reference"), single_nested).alias("encounter_reference"),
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
           "billablePeriod.start", "context.period.start", "authoredOn", "created",
           "started", "recordedDate", "date", "issued", "recorded").alias("start_at"),
        ts("abatementDateTime", "period.end", "performedPeriod.end",
           "effectivePeriod.end", "billablePeriod.end", "context.period.end").alias("end_at"),
        F.col("valueQuantity").alias("value_quantity"),
        F.col("valueCodeableConcept.coding").alias("value_codes"),
        F.col("component").alias("observation_components"),
        "outcome"
    )
