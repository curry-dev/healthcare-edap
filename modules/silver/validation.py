from pyspark.sql import functions as F


def validate_columns(df, required_columns):
    """
    Checks whether required columns exist.
    """

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    return True


def validate_business_keys(df, business_keys):
    """
    Checks for null or empty business keys.
    """

    invalid_condition = None

    for key in business_keys:

        condition = (
            F.col(key).isNull()
            | (F.trim(F.col(key).cast("string")) == "")
        )

        invalid_condition = (
            condition
            if invalid_condition is None
            else invalid_condition | condition
        )

    invalid_records = df.filter(invalid_condition)

    valid_records = df.filter(~invalid_condition)

    return valid_records, invalid_records


def validate_update_timestamp(df, update_column):
    """
    Checks whether the update timestamp is populated.
    """

    return df.filter(
        F.col(update_column).isNull()
    )


def validate_referential_integrity(
    source_df,
    reference_df,
    source_key,
    reference_key
):
    """
    Identifies records whose foreign keys
    do not exist in the reference dataset.
    """

    reference_keys = (
        reference_df
        .select(F.col(reference_key))
        .distinct()
    )

    return (
        source_df
        .filter(F.col(source_key).isNotNull())
        .join(
            reference_keys,
            source_df[source_key] == reference_keys[reference_key],
            "left_anti"
        )
    )

# Post-MERGE checks use persisted Silver and independently re-read the Bronze snapshot.
from functools import reduce
from uuid import uuid4
from delta.tables import DeltaTable
from modules.config.dataset_config import dataset_config
from modules.config.validation_config import RELATIONSHIPS
from modules.common.standardize_columns import standardize_column_names
from modules.common.datatype_conversions import apply_data_types
from modules.common.privacy import validate_privacy_schema, minimize_sensitive_fields
from modules.common.normalize_values import normalize_values
from modules.silver.dedup import add_event_key
from modules.silver.bronze_reader import resolve_bronze_path, read_bronze
from modules.silver.fhir import transform_fhir_resources


def resolve_datasets(sources):
    known_sources = {c["source_path"].split("/")[0] for c in dataset_config.values()}
    if not isinstance(sources, list) or not sources or any(
        not isinstance(s, str) or s not in known_sources for s in sources
    ):
        raise ValueError("sources must be a nonempty array of known source names")
    return [name for name, cfg in dataset_config.items() if cfg["source_path"].split("/")[0] in sources]


def missing_value(column):
    return F.col(column).isNull() | (F.trim(F.col(column).cast("string")) == "")


def foreign_key_counts(source_df, reference_df, source_key, reference_key, nullable):
    """Return count of missing required values and populated orphan rows."""
    missing = missing_value(source_key)
    missing_required = 0 if nullable else source_df.filter(missing).count()
    reference_keys = (reference_df.filter(~missing_value(reference_key))
                      .select(F.col(reference_key).alias("_ref_key")).distinct())
    orphan = (source_df.filter(~missing).select(F.col(source_key).alias("_ref_key"))
              .join(reference_keys, "_ref_key", "left_anti").count())
    return missing_required, orphan


def get_control(spark, silver, dataset, ingest_date):
    path = f"{silver}/_ops/control/{dataset}"
    if not DeltaTable.isDeltaTable(spark, path):
        return None
    rows = (spark.read.format("delta").load(path)
            .filter((F.col("ingest_date") == F.lit(ingest_date).cast("date")) &
                    (F.col("dataset") == dataset)).limit(2).collect())
    return rows[0].asDict() if len(rows) == 1 else None


def bronze_key_frame(spark, dbutils, bronze, dataset, ingest_date):
    cfg = dataset_config[dataset]
    source = cfg["source_path"].split("/")[0]
    path = resolve_bronze_path(dbutils, bronze, source, ingest_date, dataset, cfg)
    df = read_bronze(spark, path, cfg)
    if cfg.get("format") == "fhir_bundle":
        df = transform_fhir_resources(df)
    df = standardize_column_names(df)
    validate_privacy_schema(df, cfg)
    if cfg.get("identity_strategy") == "record_fingerprint":
        df = add_event_key(df)
    df = minimize_sensitive_fields(df, cfg)
    df = normalize_values(df, cfg)
    return apply_data_types(df, cfg, track_failures=True)


class SilverValidation:
    def __init__(self, spark, dbutils, bronze, silver, ingest_date, batch_id="",
                 strict_references=False, skip_completed=False):
        self.spark, self.dbutils = spark, dbutils
        self.bronze, self.silver = bronze.rstrip("/"), silver.rstrip("/")
        self.ingest_date, self.batch_id = ingest_date, batch_id
        self.strict_references, self.skip_completed = strict_references, skip_completed
        self.validation_id = str(uuid4())
        self.rows = []
        self.controls = {}
        self.targets = {}

    def add(self, dataset, check, status, actual=None, expected=None, detail=None):
        self.rows.append((self.validation_id, self.batch_id, self.ingest_date, dataset, check,
                          status, actual, expected, detail))

    def equal(self, dataset, check, actual, expected, detail=None):
        self.add(dataset, check, "PASS" if actual == expected else "FAIL",
                 actual, expected, detail)

    def control(self, dataset):
        if dataset not in self.controls:
            self.controls[dataset] = get_control(self.spark, self.silver, dataset, self.ingest_date)
        return self.controls[dataset]

    def target(self, dataset):
        if dataset not in self.targets:
            self.targets[dataset] = self.spark.read.format("delta").load(f"{self.silver}/{dataset}/")
        return self.targets[dataset]

    def validate_dataset(self, dataset):
        cfg = dataset_config[dataset]
        keys = cfg["business_key"]
        control = self.control(dataset)
        completed = bool(control and control["status"] == "SUCCEEDED")
        self.equal(dataset, "partition_completed", int(completed), 1)
        if not completed:
            return
        if self.batch_id and not self.skip_completed:
            self.equal(dataset, "batch_matches", int(control["batch_id"] == self.batch_id), 1)

        target = self.target(dataset)
        validate_columns(target, keys + ["_row_hash", "_ingest_date", "_batch_id"])
        invalid_keys = reduce(lambda a, b: a | b, [missing_value(k) for k in keys])
        self.equal(dataset, "null_or_blank_keys", target.filter(invalid_keys).count(), 0)
        duplicate_groups = target.groupBy(*keys).count().filter(F.col("count") > 1).count()
        self.equal(dataset, "duplicate_key_groups", duplicate_groups, 0)
        self.equal(dataset, "null_row_hash_or_ingest_date",
                   target.filter(missing_value("_row_hash") | F.col("_ingest_date").isNull()).count(), 0)

        # Current persisted privacy policy (including previously written rows).
        direct = set(cfg.get("drop_columns", [])) & set(target.columns)
        self.equal(dataset, "prohibited_columns", len(direct), 0)
        sanitized = minimize_sensitive_fields(target, cfg)
        check_columns = list(cfg.get("privacy", {}).get("null_columns", []))
        if dataset == "observations":
            check_columns += ["value"]
        if dataset == "fhir_resources":
            check_columns += ["value_quantity", "value_codes", "observation_components"]
        # Compare the original and independently sanitized projection on stable unique keys.
        check_columns = [c for c in check_columns if c in target.columns]
        if check_columns and duplicate_groups:
            self.add(dataset, "unredacted_values", "SKIPPED", detail="duplicate target keys already failed")
        elif check_columns:
            expected = sanitized.select(*keys, *[F.col(c).alias("_safe_" + c) for c in check_columns])
            changed = reduce(lambda a, b: a | b, [
                ~F.col(c).eqNullSafe(F.col("_safe_" + c)) for c in check_columns])
            self.equal(dataset, "unredacted_values", target.join(expected, keys, "inner").filter(changed).count(), 0)

        metrics = ["input_rows", "valid_rows", "rejected_rows", "deduped_rows",
                   "duplicate_rows", "merge_source_rows"]
        if any(control.get(m) is None for m in metrics):
            self.add(dataset, "audit_metrics_present", "FAIL")
            return
        self.equal(dataset, "audit_input_balance", control["valid_rows"] + control["rejected_rows"], control["input_rows"])
        self.equal(dataset, "audit_rejected_rows", control["rejected_rows"], 0)
        self.equal(dataset, "audit_dedup_balance", control["deduped_rows"] + control["duplicate_rows"], control["valid_rows"])
        self.equal(dataset, "audit_merge_source", control["merge_source_rows"], control["deduped_rows"])

        source = bronze_key_frame(self.spark, self.dbutils, self.bronze, dataset, self.ingest_date)
        self.equal(dataset, "bronze_input_count", source.count(), control["input_rows"])
        expected_keys = source.select(*keys).distinct()
        self.equal(dataset, "bronze_distinct_keys", expected_keys.count(), control["deduped_rows"])
        self.equal(dataset, "missing_bronze_keys_in_silver",
                   expected_keys.join(target.select(*keys).distinct(), keys, "left_anti").count(), 0)

    def validate_relationships(self, dataset, selected):
        control = self.control(dataset)
        if not control or control["status"] != "SUCCEEDED":
            return
        if dataset == "fhir_resources":
            # FHIR URN references in the supplied bundles are internal to this feed.
            # Validate patient/encounter separately from CSV identity spaces.
            df = self.target(dataset)
            for column, resource_type in (("patient_reference", "Patient"),
                                          ("encounter_reference", "Encounter")):
                reference = df.filter(F.col("resource_type") == resource_type)
                populated = df.filter(~missing_value(column))
                ids = F.when(F.col(column).startswith("urn:uuid:"),
                             F.regexp_replace(F.col(column), "^urn:uuid:", "")).when(
                             F.col(column).startswith(resource_type + "/"),
                             F.regexp_replace(F.col(column), "^" + resource_type + "/", ""))
                normalized = populated.select(ids.alias("_internal_reference"))
                invalid_format = normalized.filter(F.col("_internal_reference").isNull()).count()
                _, orphan = foreign_key_counts(normalized, reference, "_internal_reference",
                                               "resource_id", True)
                self.equal(dataset, f"fhir_fk:{column}", invalid_format + orphan, 0,
                           f"unsupported_format={invalid_format}; orphan_rows={orphan}")
        for column, ref, ref_key, nullable in RELATIONSHIPS.get(dataset, []):
            check = f"fk:{column}->{ref}.{ref_key}"
            try:
                ref_control = self.control(ref)
                if not ref_control or ref_control["status"] != "SUCCEEDED":
                    status = "FAIL" if self.strict_references or ref in selected else "SKIPPED"
                    self.add(dataset, check, status, detail="reference not completed for requested date")
                    continue
                missing, orphan = foreign_key_counts(self.target(dataset), self.target(ref),
                                                     column, ref_key, nullable)
                self.equal(dataset, check, missing + orphan, 0,
                           f"missing_required={missing}; orphan_rows={orphan}")
            except Exception as e:
                self.add(dataset, check, "ERROR", detail=type(e).__name__)

    def execute(self, selected):
        for dataset in selected:
            try:
                self.validate_dataset(dataset)
            except Exception as e:
                self.add(dataset, "dataset_validation_error", "ERROR", detail=type(e).__name__)
        for dataset in selected:
            try:
                self.validate_relationships(dataset, selected)
            except Exception as e:
                self.add(dataset, "relationship_validation_error", "ERROR", detail=type(e).__name__)

    def persist(self):
        schema = """validation_id STRING, batch_id STRING, ingest_date STRING, dataset STRING,
                    check_name STRING, status STRING, actual_count LONG, expected_count LONG, detail STRING"""
        df = (self.spark.createDataFrame(self.rows, schema)
              .withColumn("ingest_date", F.col("ingest_date").cast("date"))
              .withColumn("validated_at", F.current_timestamp()))
        path = f"{self.silver}/_ops/validation"
        mode = "append"  # Serverless supports append for initial Delta creation and subsequent events.
        (df.write.format("delta").mode(mode).option("delta.enableDeletionVectors", "false").save(path))
        return df

    def assert_success(self):
        failures = sum(row[5] in ("FAIL", "ERROR") for row in self.rows)
        if failures:
            raise ValueError(f"{failures} Silver validation checks failed; see _ops/validation")
