"""Version-gated, replay-safe Gold synchronization without requiring Silver CDF."""
import json
from datetime import date
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from modules.common.unity_catalog import identifier, validate_storage_account

MODEL_REVISION = 1  # Increment when Gold projections or semantics change.


def qualified(catalog, schema, table):
    return ".".join(identifier(n) for n in (catalog, schema, table))


def version(spark, name):
    detail = spark.sql(f"DESCRIBE DETAIL {name}").first().asDict()
    if detail["format"].lower() != "delta":
        raise ValueError(f"{name} must be Delta")
    latest = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()["version"]
    # Detect replacement of a Silver table even if its version restarts at zero.
    return {"id": detail["id"], "version": int(latest)}


def verify_location(spark, name, path):
    detail = spark.sql(f"DESCRIBE DETAIL {name}").first().asDict()
    if detail["format"].lower() != "delta" or detail["location"].rstrip("/") != path.rstrip("/"):
        raise ValueError(f"Unexpected Delta location for {name}; refusing to write")
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {name}").collect()
    kind = next((r["data_type"] for r in rows if r["col_name"].strip() == "Type"), "")
    if kind.upper() != "EXTERNAL":
        raise ValueError(f"{name} must be an external table")


def external_table(spark, name, path, df):
    columns = ", ".join(f"{identifier(field.name)} {field.dataType.simpleString()}"
                        for field in df.schema.fields)
    # No overwrite, no automatic schema evolution and no deletion of legacy files.
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({columns}) USING DELTA LOCATION '{path}'")
    verify_location(spark, name, path)
    actual = {f.name: f.dataType for f in spark.table(name).schema.fields}
    expected = {f.name: f.dataType for f in df.schema.fields}
    if actual != expected:
        raise ValueError(f"Gold schema mismatch for {name}; explicit migration required")


def assert_unique(df, key):
    if df.filter(F.col(key).isNull()).limit(1).count():
        raise ValueError(f"Null Gold key: {key}")
    if df.groupBy(key).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"Duplicate Gold key: {key}")


class GoldRun:
    def __init__(self, spark, catalog, storage_account, batch_id, ingest_date,
                 dependencies, force_rebuild=False):
        self.spark = spark
        self.catalog = catalog
        self.root = f"abfss://gold@{validate_storage_account(storage_account)}.dfs.core.windows.net"
        self.batch_id = batch_id
        self.ingest_date = date.fromisoformat(ingest_date).isoformat() if ingest_date else None
        self.force = force_rebuild
        for schema in ("gold", "ops"):
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {identifier(catalog)}.{identifier(schema)}")
        self.control = qualified(catalog, "ops", "gold_processing_control")
        self.control_path = f"{self.root}/_ops/processing_control"
        # Pin all inputs at the beginning of the run. No filter on ingest_date:
        # older source partitions may be corrected or rerun.
        self.inputs = {}
        for dataset in sorted(set(dependencies)):
            name = qualified(catalog, "silver", dataset)
            if not spark.catalog.tableExists(name):
                raise ValueError(f"Missing Silver table {name}; complete initial Silver registration first")
            self.inputs[dataset] = version(spark, name)
        empty = spark.createDataFrame([], "model STRING, source_signature STRING, target_signature STRING, "
                                     "batch_id STRING, ingest_date DATE, completed_at TIMESTAMP")
        external_table(spark, self.control, self.control_path, empty)

    def read(self, dataset):
        name = qualified(self.catalog, "silver", dataset)
        snapshot = self.inputs[dataset]
        # Refuse to mix a replacement table with the pinned version.
        if version(self.spark, name)["id"] != snapshot["id"]:
            raise RuntimeError(f"Silver table replaced during Gold run: {dataset}")
        return self.spark.read.option("versionAsOf", snapshot["version"]).table(name)

    def signature(self, dataset):
        return json.dumps({"revision": MODEL_REVISION,
                           "input": self.inputs[dataset] if dataset else None}, sort_keys=True)

    def sync(self, model, dataset, key, build):
        spark = self.spark
        name = qualified(self.catalog, "gold", model)
        path = f"{self.root}/{model}"
        signature = self.signature(dataset)
        prior = spark.table(self.control).filter(F.col("model") == model).take(2)
        if len(prior) > 1:
            raise ValueError(f"Duplicate Gold control entry: {model}")
        if spark.catalog.tableExists(name):
            verify_location(spark, name, path)
            target_signature = json.dumps(version(spark, name), sort_keys=True)
            if (not self.force and prior and prior[0]["source_signature"] == signature
                    and prior[0]["target_signature"] == target_signature):
                print(f"{model}: unchanged; skipped")
                return
        df = build(self.read(dataset)) if dataset else build(spark)
        assert_unique(df, key)
        external_table(spark, name, path, df)
        # Compare the complete projected row, null-safely. A full snapshot of this
        # changed model is necessary without CDF (particularly for readmissions).
        # Only inserts, deleted keys and changed rows are written.
        predicate = " OR ".join(f"NOT (t.{identifier(c)} <=> s.{identifier(c)})"
                                for c in df.columns if c != key)
        merge = (DeltaTable.forName(spark, name).alias("t")
                 .merge(df.alias("s"), f"t.{identifier(key)} = s.{identifier(key)}"))
        if predicate:
            merge = merge.whenMatchedUpdateAll(condition=predicate)
        merge.whenNotMatchedInsertAll().whenNotMatchedBySourceDelete().execute()
        target_signature = json.dumps(version(spark, name), sort_keys=True)
        row = (spark.createDataFrame([(model, signature, target_signature, self.batch_id, self.ingest_date)],
                                     "model STRING, source_signature STRING, target_signature STRING, "
                                     "batch_id STRING, ingest_date STRING")
               .withColumn("ingest_date", F.to_date("ingest_date"))
               .withColumn("completed_at", F.current_timestamp()))
        # Checkpoint only AFTER successful target MERGE. Failed writes can be replayed.
        (DeltaTable.forName(spark, self.control).alias("t").merge(row.alias("s"), "t.model = s.model")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        print(f"{model}: synchronized")
