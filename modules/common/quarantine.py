from delta.tables import DeltaTable
from pyspark.sql import functions as F


def write_quarantine(spark, rejected, path, run, source_path):
    """Append rejected rows with rule labels and lineage; never write raw FHIR JSON."""
    records = (rejected.withColumn("_quarantine_attempt_id", F.lit(run.attempt_id))
               .withColumn("_quarantine_batch_id", F.lit(run.batch_id))
               .withColumn("_quarantine_ingest_date", F.lit(run.ingest_date).cast("date"))
               .withColumn("_quarantine_dataset", F.lit(run.dataset))
               .withColumn("_quarantine_source", F.lit(run.source))
               .withColumn("_quarantine_bronze_path", F.lit(source_path))
               .withColumn("_quarantined_at", F.current_timestamp()))
    # One dataset per path; writes are serialized by the job's max_concurrent_runs=1.
    mode = "append" if DeltaTable.isDeltaTable(spark, path) else "errorifexists"
    (records.write.format("delta").mode(mode)
     .option("delta.enableDeletionVectors", "false").save(path))
