# Silver validation and Unity Catalog registration

## Storage and Unity Catalog

An external location is a cloud path plus a Unity Catalog storage credential.
An external Delta table is a catalog/schema/table name mapped to existing Delta
files beneath that location. They are not the same thing. Both Silver and Gold
need external locations if we keep their Delta files in the respective ADLS
containers. Example names (use existing locations if already configured):

| Location | URL |
| --- | --- |
| hdp_bronze | abfss://bronze@adlsdevankshihdp.dfs.core.windows.net/ |
| hdp_silver | abfss://silver@adlsdevankshihdp.dfs.core.windows.net/ |
| hdp_gold | abfss://gold@adlsdevankshihdp.dfs.core.windows.net/ |

The credential should use the existing Azure Databricks access connector managed
identity with appropriate ADLS data permissions, not account keys. In Catalog
Explorer, confirm the location and test the connection. Do not create overlapping
external locations if an existing one already covers the container. The Gold
location is a prerequisite for future Gold external tables; no Gold data is
created here.

The default catalog name is `hdp` (from the course kit); set the job `catalog`
parameter to your actual catalog if different. If absent, an authorized UC admin
must create it once (use the configured metastore managed storage or an approved
dedicated managed location). Do not automatically choose a managed root on top of
existing Delta tables. The registration notebook makes `silver` and `ops` schemas
if absent. The job run-as principal needs USE CATALOG, USE SCHEMA, CREATE TABLE
on the schemas, CREATE EXTERNAL TABLE on the Silver external location; creating
schemas also requires CREATE SCHEMA. Existing path-based reads/writes require
appropriate READ FILES / WRITE FILES and underlying Azure access. Restrict
Silver and operational data to permitted users; no public/all-workspace grant
is added by this code.

Example:
```sql
-- Only if hdp is not already provisioned and managed storage is configured:
-- CREATE CATALOG IF NOT EXISTS hdp;
CREATE SCHEMA IF NOT EXISTS hdp.silver;
CREATE SCHEMA IF NOT EXISTS hdp.ops;
```

External table registration is idempotent. It verifies existing table format,
external type and exact location. It does not create data, copy files, drop,
overwrite or repoint an existing table.

## New job tasks

The repository job definition now has:
`Resolve_Datasets -> ForEach_Dataset -> Validate_Silver -> Register_Silver_Tables`.
Both new tasks have ALL_SUCCESS dependencies and use the Git-backed notebooks.
Git commits update notebook source, **not** the live Lakeflow job definition.

In the existing Databricks job 788810607058202, add:
1. Task `Validate_Silver`, Notebook, Git source,
   `notebook/NB_Validate_Silver.ipynb`, Serverless, depends on the **parent**
   For each task (your live task may be called foreach_source).
2. Task `Register_Silver_Tables`, Notebook, Git source,
   `notebook/NB_Register_Silver_Tables.ipynb`, Serverless, depends on Validate_Silver.
3. Add job parameters `catalog=hdp`, `strict_references=false`,
   `skip_completed=false`. Existing sources, storage_account, ingest_date and
   batch_id are inherited automatically as notebook job parameters.
4. Both tasks should run only when all dependencies succeed. Save the job.

Alternatively, run each notebook manually from a refreshed Git folder (attach
Serverless and set the widgets). Validate first, then register. No ADF pipeline
change is required; the ADF job activity waits for the full Databricks job.

## Validation

For each requested dataset, the validation notebook checks:
- Successful control state for ingestion date, matching ADF batch ID when provided
  unless explicitly skipping completed immutable partitions.
- Unique, nonblank Silver business keys and populated row hash/date.
- Previously written Silver data conforms to the configured privacy policy.
- Audit count balances, zero rejects, and deduped count equals MERGE input.
- Independently re-read the Bronze partition using the same source path and
  transformations, reconcile row counts and distinct keys with the audit, and
  verify every expected business key exists in Silver (left anti-join).
- Cross-dataset foreign-key checks on current persisted Silver tables. Nulls are
  allowed for optional references only. An absent/not-SUCCEEDED reference
  partition is SKIPPED if not selected and strict_references=false, otherwise FAIL.
- FHIR internal populated patient and encounter URN/relative references must
  resolve to the expected resource type; no assumption that FHIR IDs match CSV IDs.

The provided synthetic CSVs have zero unmatched populated references among the
configured relationships; observations have 32,049 optional missing encounter
references. Claims' primary/secondary/referring/supervising references may be
empty. All populated FHIR patient/encounter references profiled in the input
bundles resolved internally. New orphaned references fail validation.

The independent reconciliation validates key coverage, not exact historical
payloads or insert/update operation counts. Silver stores current state across
partitions, so foreign-key checks are not an as-of historical snapshot guarantee.
Bronze should be stable while validating; changes to input may cause failure.
This additional task uses compute to reread the partition.

Results are persisted before an assertion to Delta at
`silver/_ops/validation`. Each row has validation_id, batch_id, ingest_date,
dataset, check_name, status (PASS/FAIL/ERROR/SKIPPED), actual_count,
expected_count, detail and validated_at. No patient values or raw exception
messages are written. Any FAIL/ERROR blocks registration and fails the job.
A validation failure does not roll back previous Silver MERGE commits; fix and
rerun the affected snapshot.

## Tests / first execution

Before Gold, replay the privacy-updated sources if old Silver exists.
For comprehensive validation set sources to
`["ehr_csv","claims","reference","ehr_fhir"]` (FHIR optional for CSV-only Gold),
ingest_date to the actual Bronze date, and strict_references=true.
For a manual notebook test set batch_id empty to validate an existing completed
snapshot regardless of its original batch ID.

After successful registration use (if catalog hdp):
```sql
SHOW TABLES IN hdp.silver;
SHOW TABLES IN hdp.ops;
SELECT * FROM hdp.ops.silver_validation_results ORDER BY validated_at DESC;
```
Each selected dataset becomes `hdp.silver.<dataset>`. Operational tables are
`hdp.ops.silver_audit_<dataset>`, `silver_control_<dataset>` and
`silver_quarantine_<dataset>` when their Delta paths exist. Quarantine may not
exist on a clean batch. Validation is `hdp.ops.silver_validation_results`.

Run local tests with `python -m unittest discover -s tests -p test_silver_validation.py`.
Runtime Spark, storage permissions, UC registration and live job execution must
be validated in Azure. No Gold tables, DDL or extra external credentials created.
