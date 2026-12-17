from delta.tables import DeltaTable
from pyspark.sql import functions as F


def completed_partition(spark, path, ingest_date):
    if not DeltaTable.isDeltaTable(spark, path):
        return False
    return (spark.read.format("delta").load(path)
            .filter((F.col("ingest_date") == F.lit(ingest_date).cast("date")) &
                    (F.col("status") == "SUCCEEDED"))
            .limit(1).count() == 1)


def update_control(spark, path, event):
    """Latest attempt status per dataset/partition; never advances on a failed run."""
    # First-write append assumes the job has a single writer per dataset.
    if not DeltaTable.isDeltaTable(spark, path):
        (event.write.format("delta").mode("append")
         .option("delta.enableDeletionVectors", "false").save(path))
        return
    target = DeltaTable.forPath(spark, path)
    (target.alias("t").merge(event.alias("s"),
                            "t.ingest_date = s.ingest_date AND t.dataset = s.dataset AND t.source = s.source")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
