# Silver operations and recovery

The existing ADF master, Lakeflow job, and per-dataset transformation notebook are
unchanged in topology. Each notebook iteration now performs operational tracking,
schema/type/row checks, quarantine, deduplication, and MERGE. The configured
storage account is used, with no new linked service or container.

## Data quality policy

All business key fields and explicitly configured required columns must be present
and nonblank. Invalid nonblank scalar casts are rejected, rather than losing the
invalid values silently; missing optional values are allowed. Rules are configured
under `quality_config` in `modules/config/dataset_config.py`. A SQL predicate must
be true to pass; false or null is a rule failure. Conflicting latest payloads for
the same business key are also rejected. Exact repeats are deduplicated normally.
A dataset with any rejected rows or no input rows fails before Silver MERGE.
Other dataset iterations are independent. There is no partial Silver write for
the rejected dataset. A known medication chronology anomaly (36 rows in the
provided CSV) is deliberately configured as a warning rather than a rejection.
Warnings are counted in the audit event, not quarantined.

Quarantine retains the projected, typed row plus rule labels, attempt/batch/date
and Bronze lineage. Raw malformed scalar values can be recovered from Bronze;
the quarantine contains the typed null and rule label, not the original invalid
value. Direct patient identifiers are dropped before quarantine; this does not
make the records de-identified. Quarantine must be restricted to authorized
operators. A file-level parse failure (including invalid FHIR bundles), missing
columns, or inaccessible Bronze path cannot be row-quarantined; it is logged as
a failed attempt. Foreign-key reconciliation across datasets is intentionally
deferred because datasets run independently and may not share a snapshot.

## Operational Delta paths

All paths are under the existing Silver container:

- `_ops/audit/<dataset>`: append-only events, one start and one terminal event per
  attempt (or a SKIPPED event). Fields include attempt ID, ADF batch ID, source,
  dataset, ingestion date, event timestamp, status, stage, exception class,
  input/valid/rejected/warning/deduped/duplicate/merge-source counts, result and JSON
  rule counts. Counts not reached are null. Merge-source count is the number of
  rows submitted, not the number of actual inserts or updates.
- `_ops/control/<dataset>`: latest attempt status per source/dataset/ingestion
  date. RUNNING, SUCCEEDED, DQ_FAILED, FAILED. Only SUCCEEDED is completed.
- `_ops/quarantine/<dataset>`: rejected rows, appended by processing attempt.
  Repeated bad batches can create multiple quarantine attempts intentionally.

Dataset-scoped physical Delta tables avoid concurrent first-create/merge conflicts
among the ForEach iterations. This assumes max_concurrent_runs=1, and no manual
concurrent writes to the same dataset. No Unity Catalog table names are created;
paths require the same external-location access as Silver, including write access.
They may later be registered as external tables and unioned into shared UC views.
No raw exception text or row values are written to audit/control.

Example (replace the account if needed):

```python
root = "abfss://silver@adlsdevankshihdp.dfs.core.windows.net/_ops"
display(spark.read.format("delta").load(f"{root}/audit/claims").orderBy("event_at"))
display(spark.read.format("delta").load(f"{root}/control/claims").orderBy("ingest_date"))
# Quarantine table exists only after the first rejected-row write.
# display(spark.read.format("delta").load(f"{root}/quarantine/claims"))
```

## Replay and failure recovery

ADF currently copies a requested ingestion date again on a rerun. That date may
contain corrected files, so the notebook defaults `skip_completed=false` and
reprocesses it safely using the current MERGE logic. For an immutable Bronze
partition only, set notebook/job parameter `skip_completed=true` to skip a
partition already marked SUCCEEDED. For a live job, add that optional parameter
in its job settings before supplying it. The existing ADF invocation needs no
changes. The control records track dataset-level completion, not file-level CDC
or automatic discovery of dates; ADF still supplies ingest_date.

If a run has DQ_FAILED, inspect quarantine, correct the source and rerun the
same date. If FAILED, inspect stage and Databricks task output, then rerun.
The Silver MERGE and operational tables are separate Delta transactions: a
crash after MERGE can leave a RUNNING/FAILED control row despite a committed
Silver write. Retrying is safe under existing MERGE semantics. Terminated
compute can leave a stale RUNNING row; compare the audit attempt with job
history and rerun. The code never treats RUNNING or FAILED as completed.
Do not delete Bronze or reset the control date as part of a retry.

## Test checklist

1. Run claims on an existing Bronze partition and verify SUCCEEDED and row counts.
2. Rerun same date (default false) and verify no duplicate Silver keys.
3. Add skip_completed=true only for a known unchanged Bronze partition; confirm
   SKIPPED audit event and unchanged successful control state.
4. In a test environment, introduce a missing key or malformed configured scalar;
   confirm quarantine rows and DQ_FAILED, with no Silver MERGE for the dataset.
5. Correct input and rerun the same date, confirm SUCCEEDED.
6. Run medications and inspect warning/rule counts; then run remaining datasets.
7. For FHIR, use the previously published binary landing-to-bronze change.

Tests: `python -m unittest discover -s tests -p test_silver_quality.py`.
Spark tests require a local Spark runtime. Operational Delta writes and ADF/Databricks
runtime tests must be checked in Azure; local static checks alone do not validate
permissions, Spark Connect/Delta behavior, or production performance.

## Privacy replay note

See [Silver privacy review](silver_privacy.md) for identifier minimization,
schema review rules and required replay after the privacy change. Do not use
skip_completed=true for a partition processed before that change.

## Post-MERGE validation and catalog registration

See [Silver validation and Unity Catalog](silver_validation_and_catalog.md)
for the new final job tasks, permissions, independent Bronze key reconciliation,
foreign-key checks, aggregate validation results and external table registration.

## FHIR Bronze: JSON dataset to Parquet

`PL_landing_to_bronze` uses the original `DS_Landing_JSON` and
`DS_Bronze_Parquet` Copy branch again. ADF Copy Activity does not support
native complex Parquet types, so the branch explicitly maps the full bundle
`entry` array to a JSON string column using `mapComplexValuesToString`.
`resourceType`, `type` and `updated_at` are scalar columns. The stale
Patient-only imported Landing schema is removed; this is not an intentional
flattening or filtering of the heterogeneous resource array.

Databricks detects raw JSON or Parquet Bronze partitions and reconstructs the
canonical resource schema from the complete serialized entry string (also
accepts native array Parquet from Spark/Data Flow). A new run uses one format
per partition. Do not mix raw JSON and Parquet files in the same date folder;
back up obsolete files or use a fresh date. ADF may retain a .json filename
for Parquet content; the reader checks the header for such names. Mixed
content under identical extensions fails during parsing rather than skipping
corrupt files. Legacy flattened/lossy Parquet must be reingested from Landing;
the reader rejects missing bundle entries, resource IDs and known essential
Synthea patient references/codings. Existing Bronze raw files are not deleted.

Publish ADF Git changes, run landing-to-bronze for `["ehr_fhir"]` with the
desired date, then run the Silver job with the same ingestion date. In a
complete copy of this supplied data pack, expect 100 bundles and 162315
top-level resources. Check actual FHIR row count and internal references
before claiming a successful full-load reconciliation. Live ADF conversion
and Serverless parsing still need runtime testing.

### FHIR projection refinements

The canonical resource reader now also retains only the relevant nested
encounter references in DocumentReference.context.encounter and
Claim/ExplanationOfBenefit.item.encounter, plus selected resource date fields.
The existing encounter_reference column uses a nested fallback only when
there is exactly one distinct populated encounter; direct references take
precedence. Multiple encounters are not arbitrarily collapsed. A separate
resource-to-encounter bridge may be useful in a future FHIR analytical model.

Profiling the supplied pack found 8010 DocumentReference, 14397 Claim and
14397 ExplanationOfBenefit resources with these nested encounter links, all
resolving to FHIR Encounter IDs in the pack. DocumentReference date,
Provenance recorded and report/observation issued timestamps provide fallback
start_at values where earlier clinical date fields are absent.

The Silver schema, business keys, privacy policy and row grain are unchanged.
The same projection is used for JSON and Parquet. After deploying, rerun the
existing FHIR partition with skip_completed=false to backfill the new values
through MERGE. This does not introduce raw narratives/attachments or expose
claim items as new Silver columns. Full FHIR claim-line/cost modeling is a
separate future enhancement.
