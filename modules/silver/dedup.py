from functools import reduce
from pyspark.sql import functions as F, Window

# Batch and processing metadata are not part of business identity or change detection.
METADATA_COLUMNS = {
    "updated_at", "silver_processed_at", "_ingest_date", "_batch_id",
    "_source", "_row_hash", "_source_file", "event_key"
}


def payload_hash(df):
    columns = sorted(set(df.columns) - METADATA_COLUMNS)
    if not columns:
        raise ValueError("No business columns available for hashing")
    return F.sha2(F.to_json(F.struct(*[F.col(c) for c in columns]),
                            {"ignoreNullFields": "false"}), 256)


def add_event_key(df):
    """Identity for ID-less event feeds: retain every distinct raw record."""
    return df.withColumn("event_key", payload_hash(df))


def remove_duplicates(df, keys, order_cols=()):
    """Collapse identical business rows; reject ambiguous versions of a key."""
    if not keys or any(c not in df.columns for c in keys):
        raise ValueError(f"Missing configured identity columns: {keys}")
    invalid = reduce(lambda a, b: a | b,
                     [F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")
                      for c in keys])
    if df.filter(invalid).limit(1).count():
        raise ValueError("Null or empty Silver business key")
    df = df.withColumn("_row_hash", payload_hash(df))
    order = [F.col(c).desc_nulls_last() for c in order_cols]
    if order:
        window = Window.partitionBy(*keys).orderBy(*order)
        df = df.withColumn("_version_rank", F.dense_rank().over(window))
        df = df.filter(F.col("_version_rank") == 1).drop("_version_rank")
    ambiguous = (df.groupBy(*keys).agg(F.countDistinct("_row_hash").alias("versions"))
                 .filter(F.col("versions") > 1))
    if ambiguous.limit(1).count():
        raise ValueError("Conflicting records with the same business key and version")
    # Identical payloads can differ in pipeline metadata; choose the newest metadata.
    metadata_order = [F.col(c).desc_nulls_last() for c in ("updated_at", "_source_file")
                      if c in df.columns]
    window = Window.partitionBy(*keys).orderBy(*(metadata_order or [F.col("_row_hash")]))
    return df.withColumn("_dedup_rank", F.row_number().over(window)).filter(
        F.col("_dedup_rank") == 1).drop("_dedup_rank")
