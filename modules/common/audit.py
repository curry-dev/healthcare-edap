"""Dataset-scoped operational Delta tables; no exception messages/PHI in audit."""
from contextlib import contextmanager
import json
from uuid import uuid4
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from modules.common.processing_control import completed_partition, update_control


EVENT_SCHEMA = """attempt_id STRING, batch_id STRING, source STRING, dataset STRING,
 ingest_date STRING, status STRING, stage STRING, error_type STRING,
 input_rows LONG, valid_rows LONG, rejected_rows LONG, warning_rows LONG,
 deduped_rows LONG, duplicate_rows LONG, merge_source_rows LONG,
 merge_result STRING, rule_counts STRING"""


class QualityFailure(ValueError):
    """Quarantined data quality errors or an empty batch."""


class SilverRun:
    def __init__(self, spark, silver_path, source, dataset, ingest_date, batch_id):
        self.spark = spark
        self.source, self.dataset, self.ingest_date = source, dataset, ingest_date
        self.attempt_id = str(uuid4())
        self.batch_id = batch_id or self.attempt_id
        self.root = silver_path.rstrip("/") + "/_ops/"
        self.audit_path = self.root + "audit/" + dataset
        self.control_path = self.root + "control/" + dataset
        self.quarantine_path = self.root + "quarantine/" + dataset
        self.metrics = {}
        self.merge_result = None

    def _event(self, status, stage, error_type=None):
        names = ("input_rows", "valid_rows", "rejected_rows", "warning_rows",
                 "deduped_rows", "duplicate_rows", "merge_source_rows")
        values = (self.attempt_id, self.batch_id, self.source, self.dataset,
                  self.ingest_date, status, stage, error_type,
                  *(self.metrics.get(n) for n in names), self.merge_result,
                  json.dumps(self.metrics.get("rule_counts", {}), sort_keys=True))
        return (self.spark.createDataFrame([values], EVENT_SCHEMA)
                .withColumn("ingest_date", F.col("ingest_date").cast("date"))
                .withColumn("event_at", F.current_timestamp()))

    def _append(self, event):
        mode = "append" if DeltaTable.isDeltaTable(self.spark, self.audit_path) else "errorifexists"
        (event.write.format("delta").mode(mode)
         .option("delta.enableDeletionVectors", "false").save(self.audit_path))

    def begin(self, skip_completed=False):
        if skip_completed and completed_partition(self.spark, self.control_path, self.ingest_date):
            self._append(self._event("SKIPPED", "initialize"))
            return False
        event = self._event("RUNNING", "initialize")
        self._append(event)
        update_control(self.spark, self.control_path, event)
        return True

    def succeed(self):
        event = self._event("SUCCEEDED", "complete")
        # Control marks completion only after the MERGE and terminal audit write.
        self._append(event)
        update_control(self.spark, self.control_path, event)

    def _fail(self, stage, error):
        status = "DQ_FAILED" if isinstance(error, QualityFailure) else "FAILED"
        event = self._event(status, stage, type(error).__name__)
        # Preserve the original processing exception if operational storage fails.
        for operation in (lambda: self._append(event),
                          lambda: update_control(self.spark, self.control_path, event)):
            try:
                operation()
            except Exception as log_error:
                print("Operational logging failed:", type(log_error).__name__)

    @contextmanager
    def stage(self, name):
        try:
            yield
        except Exception as error:
            try:
                self._fail(name, error)
            except Exception as log_error:
                print("Operational logging failed:", type(log_error).__name__)
            raise
