# Testing and reconciliation

## Automatic quality gate

The existing `JOB_silver_to_gold` final task, `Validate_Gold`, now performs
full reconciliation. Because the job reads Git master, no job or ADF pipeline
configuration needs to change. All checks run on serverless notebook compute.

The existing Bronze-to-Silver validation already checks input, deduplicated
and audit counts, Bronze keys present in Silver, privacy, and referential checks.
The new Gold gate adds:

- One successful processing checkpoint per model, correct revision and current
  input/target Delta table ID and version.
- Independent expected row counts (including FHIR resource/coding grain and calendar).
- Null/duplicate Gold primary key checks.
- Exact bidirectional multiset comparison of the expected Gold projection
  and persisted Gold rows, detecting changes even if total counts agree.
  This reuses the model projection: it tests persistence and transformation
  consistency, not independent correctness of every clinical business rule.
- Exact decimal financial control totals and non-null counts for encounter costs,
  payer coverage, medication costs, procedure costs and claim outstanding amounts.
  Outstanding balances are not paid amounts; no cross-grain summations.
- Foreign-key orphan counts as warnings, preserving the late-arriving dimension policy.
- Checks that captured versions remain current until reconciliation completes.
  Run serially; concurrent source/target changes can fail the check.

Every result is appended to the external table
`dbw_devankshi_hdp_7405611436900304.ops.pipeline_reconciliation` at
`gold/_ops/pipeline_reconciliation`. Only aggregate counts/totals, identifiers of
runs/tables/checks and exception class names are stored; no patient-level data.
Restrict access to this ops table. FAIL/ERROR fails the job after persisting
the report. WARN and SKIPPED are not failures. A report persistence failure
also fails the job. A successful report does not prove Landing completeness if
no ADF copy evidence was supplied. The gate scans full Gold/Silver snapshots
and can increase job run time/cost, particularly for observations.

```sql
SELECT validated_at, batch_id, layer, dataset, check_name, status,
       actual_value, expected_value, detail
FROM dbw_devankshi_hdp_7405611436900304.ops.pipeline_reconciliation
WHERE status IN ('FAIL', 'ERROR', 'WARN', 'SKIPPED')
ORDER BY validated_at DESC;
```

## Manual full-pipeline reconciliation

1. Run PL_master (all sources or a selected subset). Record the actual master run
   ID and effective ingestDate. Keep Landing and Bronze stable during checks.
2. Pull the Git folder to master. Open `NB_Reconcile_Pipeline`.
3. Set `batch_id` to the master run ID, `ingest_date` to the effective date,
   and `sources` to the JSON array used by the master. Use the default catalog
   and storage account. This checks the current Silver control for the selected
   date/batch; run immediately after the master before another attempt overwrites
   its control record.
4. Optional: from the corresponding Landing-to-Bronze child activity runs in ADF
   Monitor, copy the successful Copy output counters per source into
   `adf_copy_counts`, for example:
   `{"claims":{"rowsRead":100,"rowsCopied":100,"rowsSkipped":0}}`
   (example counts only; supply all selected sources, use actual ADF output).
   This verifies reported read/write/skip metrics; FHIR copy counts are bundle
   rows, whereas Silver counts exploded resources. If counters are unavailable,
   leave blank and review ADF monitoring manually. No ADF API is called and
   no independent Landing source inventory is implied.
5. Run all cells. Review the aggregate reconciliation result table using the
   notebook's printed validation_id. The notebook reuses the existing independently
   read Bronze-key validation and reconciles all Gold model snapshots.

Do not use a Gold-only test batch ID for full-pipeline reconciliation; the Silver
controls have the original Silver/master batch ID.

## No-change replay test (non-destructive)

Open `NB_Test_Incremental_Replay` in the Git folder.
- Set action=capture, baseline_id=gold-replay-001 (unique ID), gold_only=true.
- Run all cells to record Silver and Gold Delta versions in
  `ops.pipeline_replay_baselines` (external path `gold/_ops/pipeline_replay_baselines`).
- Run PL_silver_to_gold with a fresh test batch ID, same source data,
  and force_rebuild=false (job default). Expect unchanged models to skip.
- Return to the replay notebook; set action=verify with the same baseline_id
  and gold_only=true. Run all cells. All 25 data table versions and exact row
  multisets should remain unchanged. The reconciliation results/ops tables
  themselves are excluded; they legitimately receive new report entries.
- To test a complete PL_master replay, capture a new baseline and set
  gold_only=false when verifying. Use the same ingestDate and immutable Landing
  snapshot. Silver may legitimately update ingestion metadata, and Delta versions
  may advance on no-op transactions; compare business rows, identity and content
  hashes rather than metadata. Gold data must match. No new duplicates or
  missing keys should appear.

Run capture and verification within Delta time-travel retention; do not VACUUM
away baseline versions. A replaced table or unavailable historical version fails
the test. Do not run concurrent jobs. No records are inserted/updated/deleted
in Silver or Gold by the replay notebook itself.

## Changed-data and failure-recovery scenarios (isolated test environment)

These require test inputs and a disposable catalog/storage account; do NOT
modify the current successful dev dataset to simulate errors.

| Scenario | Expected result |
|---|---|
| Insert new business key | Silver inserts once; Gold affected model count rises; financial control totals match |
| Correct existing key on same or later ingest date | Silver updates one record; Gold changes existing row without duplication |
| Repeat identical batch | Same business rows and totals; no duplicate keys |
| Replay older date after a newer version | Newer Silver payload retained; no regression in Gold |
| Invalid required key or malformed required data | Silver DQ fails and quarantines; Gold/master downstream blocked |
| Correct rejected input and retry | Silver control succeeds, Gold reconciles, no duplicate keys |
| Gold failure after partial model completion | Retry skips completed unchanged models; resynchronizes failed models |

For changed-data tests, record exact expected counts, keys and financial deltas
from synthetic input before running. Reconciliation must PASS, then repeat the
same batch using the replay test. For failure recovery verify ADF activity status,
Silver audit/control and quarantine, and Gold control; no production data should
be deliberately corrupted to prove recovery.

## Automated local tests

```bash
python -m unittest discover -s tests -p 'test_pipeline_*.py'
```

Pure tests verify financial decimal comparison and ADF counters. Spark tests
check exact row differences including duplicate/null rows and null-vs-zero totals.
The optional isolated temporary-path Delta MERGE integration test checks insert,
same-date replay, later updates, historical replay, and same-date corrections:
```bash
RUN_DELTA_TESTS=1 python -m unittest discover -s tests -p test_pipeline_delta_replay.py
```
Requires compatible PySpark, delta-spark, Java and Delta JARs. Also run the existing
Silver quality/privacy and Gold model tests. Local tests cannot certify live Azure
permissions or serverless behavior. Record observed outcomes instead of treating
untested scenarios as passed.
