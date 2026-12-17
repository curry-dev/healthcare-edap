from delta.tables import DeltaTable


def merge_to_silver(spark, df, target_path, keys):
    """Create an external-location Delta dataset, or upsert one deduplicated batch.

    Source must have one row per key, a payload hash and ingest-date metadata.
    Never overwrite a non-Delta destination or delete missing source rows.
    """
    required = set(keys) | {"_row_hash", "_ingest_date"}
    if not keys or not required.issubset(df.columns):
        raise ValueError("Missing MERGE keys or metadata")
    # First-write append is safe only with the existing single-writer job assumption.
    if not DeltaTable.isDeltaTable(spark, target_path):
        (df.write.format("delta").mode("append")
            .option("delta.enableDeletionVectors", "false").save(target_path))
        return "created"

    target = DeltaTable.forPath(spark, target_path)
    target_schema = {f.name: f.dataType for f in target.toDF().schema}
    source_schema = {f.name: f.dataType for f in df.schema}
    if target_schema != source_schema:
        raise ValueError("Silver schema mismatch; review schema migration explicitly")
    match = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    # Later snapshots advance the watermark even if unchanged. A same-date
    # replay only updates changed payloads. Historical backfills cannot regress state.
    freshness = """(s._ingest_date > t._ingest_date OR
        (s._ingest_date = t._ingest_date AND NOT (s._row_hash <=> t._row_hash)))"""
    if "source_last_updated" in df.columns:
        freshness = f"""(({freshness}) AND
            (t.source_last_updated IS NULL OR
             (s.source_last_updated IS NOT NULL AND
              s.source_last_updated >= t.source_last_updated)))"""
    (target.alias("t").merge(df.alias("s"), match)
         .whenMatchedUpdateAll(condition=freshness)
         .whenNotMatchedInsertAll()
         .execute())
    return "merged"
