"""Persist aggregate-only reconciliation results and fail the job on mismatches."""
import json
from datetime import date
from uuid import uuid4

from pyspark.sql import functions as F

from modules.common.unity_catalog import validate_storage_account
from modules.gold.incremental import MODEL_REVISION, external_table, qualified, version, verify_location
from modules.gold.models import DIMENSIONS, FACTS, dim_date
from modules.testing.checks import same_total


MONEY = {
    "fact_encounter": ("base_encounter_cost", "total_claim_cost", "payer_coverage"),
    "fact_claim": ("outstanding1", "outstanding2", "outstandingp"),
    "fact_medication": ("base_cost", "payer_coverage", "totalcost"),
    "fact_procedure": ("base_cost",),
}

MODELS = {"dim_date": (None, "date_key", dim_date), **DIMENSIONS, **FACTS}
RESULT_SCHEMA = """validation_id STRING, batch_id STRING, ingest_date DATE,
 layer STRING, dataset STRING, check_name STRING, status STRING,
 actual_value STRING, expected_value STRING, detail STRING, validated_at TIMESTAMP"""


def ops_table(spark, catalog, account, name, schema):
    """Create/verify an external operational table, not a business table."""
    root = f"abfss://gold@{validate_storage_account(account)}.dfs.core.windows.net"
    table = qualified(catalog, "ops", name)
    empty = spark.createDataFrame([], schema)
    external_table(spark, table, f"{root}/_ops/{name}", empty)
    return table


class Report:
    def __init__(self, spark, catalog, account, batch_id, ingest_date=""):
        self.spark, self.catalog, self.account = spark, catalog, account
        self.batch_id = batch_id
        self.ingest_date = date.fromisoformat(ingest_date) if ingest_date else None
        self.validation_id = str(uuid4())
        self.rows = []

    def add(self, layer, dataset, check, status, actual=None, expected=None, detail=None):
        self.rows.append((self.validation_id, self.batch_id, self.ingest_date,
                          layer, dataset, check, status,
                          None if actual is None else str(actual),
                          None if expected is None else str(expected), detail))

    def equal(self, layer, dataset, check, actual, expected, detail=None, monetary=False):
        equal = same_total(actual, expected) if monetary else actual == expected
        self.add(layer, dataset, check, "PASS" if equal else "FAIL", actual, expected, detail)

    def persist(self):
        # Never persist row samples, keys, raw exception text, or clinical free text.
        schema = RESULT_SCHEMA.rsplit(", validated_at", 1)[0]
        df = (self.spark.createDataFrame(self.rows, schema)
              .withColumn("validated_at", F.current_timestamp()))
        table = ops_table(self.spark, self.catalog, self.account,
                          "pipeline_reconciliation", RESULT_SCHEMA)
        df.write.format("delta").mode("append").saveAsTable(table)
        print(f"Reconciliation validation_id={self.validation_id}")
        print(f"Checks: {len(self.rows)}; failing: {sum(r[6] in ('FAIL', 'ERROR') for r in self.rows)}")
        return df

    def assert_success(self):
        failed = [f"{r[3]}.{r[4]}:{r[5]}" for r in self.rows if r[6] in ("FAIL", "ERROR")]
        if failed:
            # Names only. No patient identifiers or individual values in logs.
            raise ValueError(f"{len(failed)} reconciliation checks failed: {', '.join(failed[:12])}; "
                             f"see ops.pipeline_reconciliation, validation_id={self.validation_id}")


def snapshot(spark, name, state):
    if version(spark, name)["id"] != state["id"]:
        raise ValueError("Delta table replaced during reconciliation")
    return spark.read.option("versionAsOf", state["version"]).table(name)


def compare_rows(expected, actual):
    """Exact multiset comparison, including duplicates and nullable fields."""
    expected_types = {f.name: f.dataType for f in expected.schema.fields}
    actual_types = {f.name: f.dataType for f in actual.schema.fields}
    if expected_types != actual_types:
        raise ValueError("Reconciliation schema mismatch")
    cols = sorted(expected_types)
    left, right = expected.select(*cols), actual.select(*cols)
    return left.exceptAll(right).count(), right.exceptAll(left).count()


def independent_count(spark, model, source):
    # Independent grain counts; do not derive the expected count from the Gold build.
    if model == "dim_date":
        return (date(2100, 12, 31) - date(1900, 1, 1)).days + 1
    if model == "dim_fhir_patient":
        return source.filter(F.col("resource_type") == "Patient").count()
    if model == "fact_fhir_resource":
        return source.filter(F.col("resource_type") != "Patient").count()
    if model == "bridge_fhir_code":
        return (source.filter(F.col("resource_type") != "Patient")
                .select("resource_type", "resource_id", F.explode("codings").alias("coding"))
                .where(F.col("coding.code").isNotNull())
                .select("resource_type", "resource_id",
                        F.coalesce(F.col("coding.system"), F.lit("")).alias("system"),
                        F.col("coding.code").alias("code")).distinct().count())
    return source.count()


def totals(df, columns):
    return df.agg(*[v for c in columns for v in
                    (F.sum(c).alias(c + "_sum"), F.count(c).alias(c + "_non_null"))]).first().asDict()


def reconcile_relationships(report, states):
    """Persist orphan counts as warnings, retaining the existing late-arrival policy."""
    spark, catalog = report.spark, report.catalog
    relationships = {
        "patient_key": ("dim_patient", "patient_key"),
        "provider_key": ("dim_provider", "provider_key"),
        "organization_key": ("dim_organization", "organization_key"),
        "payer_key": ("dim_payer", "payer_key"),
        "primary_payer_key": ("dim_payer", "payer_key"),
        "secondary_payer_key": ("dim_payer", "payer_key"),
        "encounter_key": ("fact_encounter", "encounter_key"),
        "event_date": ("dim_date", "date_key"),
        "discharge_date": ("dim_date", "date_key"),
        "end_date": ("dim_date", "date_key"),
    }
    for model, (_, key, _) in MODELS.items():
        target = qualified(catalog, "gold", model)
        if target not in states:
            continue
        try:
            df = snapshot(spark, target, states[target])
            refs = dict(relationships)
            if model == "fact_fhir_resource":
                refs["patient_key"] = ("dim_fhir_patient", "patient_key")
                refs["encounter_key"] = ("fact_fhir_resource", "encounter_key")
            elif model == "bridge_fhir_code":
                refs = {"resource_key": ("fact_fhir_resource", "resource_key")}
            for column, (dim, dim_key) in refs.items():
                if column == key or column not in df.columns:
                    continue
                reference = qualified(catalog, "gold", dim)
                if reference not in states:
                    continue
                ref = snapshot(spark, reference, states[reference])
                if model == "fact_fhir_resource" and column == "encounter_key":
                    ref = ref.filter(F.col("resource_type") == "Encounter")
                keys = ref.select(F.col(dim_key).alias(column)).distinct()
                missing = df.filter(F.col(column).isNotNull()).join(keys, column, "left_anti").count()
                report.add("gold", model, f"fk:{column}->{dim}.{dim_key}",
                           "WARN" if missing else "PASS", missing, 0,
                           "Late-arriving references are permitted; investigate persistent orphans.")
        except Exception as error:
            report.add("gold", model, "relationship_reconciliation_error", "ERROR", detail=type(error).__name__)


def reconcile_gold(report):
    """Compare each Gold table to the exact Silver snapshot in its successful checkpoint.

    A changed Silver or Gold version is a hard failure, not silently reconciled against
    the wrong snapshot. Full projected-row comparison detects missing/extra/changed data;
    independent row counts and money totals also check the intended grain and measures.
    """
    spark, catalog = report.spark, report.catalog
    control_name = qualified(catalog, "ops", "gold_processing_control")
    start_versions = {}
    try:
        checkpoints = spark.table(control_name)
        for model, (dataset, key, build) in MODELS.items():
            try:
                cp = checkpoints.filter(F.col("model") == model).take(2)
                report.equal("gold", model, "unique_checkpoint", len(cp), 1)
                if len(cp) != 1:
                    continue
                cp = cp[0].asDict()
                signature = json.loads(cp["source_signature"])
                report.equal("gold", model, "model_revision", signature["revision"], MODEL_REVISION)
                target = qualified(catalog, "gold", model)
                target_state = json.loads(cp["target_signature"])
                current = version(spark, target)
                report.equal("gold", model, "target_checkpoint_current", current == target_state, True)
                if current != target_state:
                    continue
                start_versions[target] = current
                actual = snapshot(spark, target, current)
                src = None
                if dataset:
                    name = qualified(catalog, "silver", dataset)
                    input_state = signature["input"]
                    current_input = version(spark, name)
                    report.equal("gold", model, "silver_checkpoint_current", current_input == input_state, True)
                    if current_input != input_state:
                        continue
                    # Same FHIR source feeds multiple models; require one common snapshot.
                    if name in start_versions and start_versions[name] != current_input:
                        raise ValueError("Silver snapshot changed between models")
                    start_versions[name] = current_input
                    src = snapshot(spark, name, current_input)
                expected = build(src) if dataset else build(spark)
                report.equal("gold", model, "row_count", actual.count(),
                             independent_count(spark, model, src))
                report.equal("gold", model, "null_keys", actual.filter(F.col(key).isNull()).count(), 0)
                report.equal("gold", model, "duplicate_key_groups",
                             actual.groupBy(key).count().filter(F.col("count") > 1).count(), 0)
                missing, extra = compare_rows(expected, actual)
                report.equal("gold", model, "missing_or_modified_expected_rows", missing, 0)
                report.equal("gold", model, "unexpected_or_modified_actual_rows", extra, 0)
                if model in MONEY:
                    exp, act = totals(src, MONEY[model]), totals(actual, MONEY[model])
                    for metric in exp:
                        report.equal("gold", model, metric, act[metric], exp[metric],
                                     monetary=metric.endswith("_sum"))
            except Exception as error:
                report.add("gold", model, "reconciliation_error", "ERROR", detail=type(error).__name__)
        reconcile_relationships(report, start_versions)
        for name, before in start_versions.items():
            report.equal("pipeline", name, "snapshot_still_current", version(spark, name) == before, True)
    except Exception as error:
        report.add("gold", "control", "reconciliation_error", "ERROR", detail=type(error).__name__)
