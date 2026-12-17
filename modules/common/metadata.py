from pyspark.sql import functions as F


def add_silver_metadata(df, ingest_date, batch_id, source):
    return (df.withColumn("_ingest_date", F.lit(ingest_date).cast("date"))
              .withColumn("_batch_id", F.lit(batch_id))
              .withColumn("_source", F.lit(source))
              .withColumn("silver_processed_at", F.current_timestamp()))
