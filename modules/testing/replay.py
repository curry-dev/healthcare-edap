"""Capture Delta-version baselines; verify no-change reruns without copying data."""
from pyspark.sql import functions as F

from modules.config.dataset_config import dataset_config
from modules.gold.incremental import qualified, version
from modules.silver.dedup import METADATA_COLUMNS
from modules.testing.reconciliation import MODELS, compare_rows, ops_table, snapshot

BASELINE_SCHEMA = """baseline_id STRING, layer STRING, dataset STRING, delta_id STRING,
 delta_version LONG, captured_at TIMESTAMP"""


def table_list():
    return [("silver", d) for d in sorted(dataset_config)] + [("gold", m) for m in sorted(MODELS)]


def baseline_table(report):
    return ops_table(report.spark, report.catalog, report.account,
                     "pipeline_replay_baselines", BASELINE_SCHEMA)


def capture(report, baseline_id):
    spark = report.spark
    table = baseline_table(report)
    if spark.table(table).filter(F.col("baseline_id") == baseline_id).limit(1).count():
        raise ValueError("Baseline ID already exists; choose a new one.")
    rows = []
    for layer, dataset in table_list():
        name = qualified(report.catalog, layer, dataset)
        state = version(spark, name)
        rows.append((baseline_id, layer, dataset, state["id"], state["version"]))
    # Capture is one append transaction; no business data or identifiers are copied.
    df = (spark.createDataFrame(rows, BASELINE_SCHEMA.rsplit(", captured_at", 1)[0])
          .withColumn("captured_at", F.current_timestamp()))
    df.write.format("delta").mode("append").saveAsTable(table)
    print(f"Captured {len(rows)} table versions: {baseline_id}")


def verify(report, baseline_id, gold_only):
    spark = report.spark
    table = baseline_table(report)
    rows = spark.table(table).filter(F.col("baseline_id") == baseline_id).collect()
    expected_tables = set(table_list())
    actual_tables = {(r.layer, r.dataset) for r in rows}
    if len(rows) != len(expected_tables) or actual_tables != expected_tables:
        raise ValueError("Missing, duplicate or incomplete baseline; capture a new baseline")
    for row in rows:
        layer, dataset = row.layer, row.dataset
        try:
            name = qualified(report.catalog, layer, dataset)
            current = version(spark, name)
            before = {"id": row.delta_id, "version": row.delta_version}
            report.equal(layer, dataset, "replay_table_identity", current["id"] == before["id"], True)
            if current["id"] != before["id"]:
                continue
            if gold_only:
                # Gold's no-change run should skip all data tables; Silver is read-only.
                report.equal(layer, dataset, "replay_version_unchanged", current["version"], before["version"])
            old, new = snapshot(spark, name, before), snapshot(spark, name, current)
            if layer == "silver":
                # Ignore only pipeline lineage, NOT the Silver identity or content hash.
                ignore = METADATA_COLUMNS - {"event_key", "_row_hash"}
                old = old.drop(*ignore)
                new = new.drop(*ignore)
            missing, extra = compare_rows(old, new)
            report.equal(layer, dataset, "replay_missing_or_modified_rows", missing, 0)
            report.equal(layer, dataset, "replay_extra_or_modified_rows", extra, 0)
            report.equal(layer, dataset, "replay_snapshot_still_current", version(spark, name) == current, True)
        except Exception as error:
            report.add(layer, dataset, "replay_error", "ERROR", detail=type(error).__name__)
