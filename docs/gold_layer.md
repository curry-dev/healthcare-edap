# Gold: healthcare analytical model

Gold is built in Databricks on serverless notebook compute, with external Delta tables under
`abfss://gold@adlsdevankshihdp.dfs.core.windows.net/<table>` and registered in
`dbw_devankshi_hdp_7405611436900304.gold`. Synapse and SQL Warehouse are not required to run this job.

## Model and grain

| Table | Grain | Principal joins |
|---|---|---|
| dim_date | Calendar day, 1900–2100 | event_date, end_date, discharge_date |
| dim_patient | CSV patient | patient_key |
| dim_provider | CSV provider | provider_key, organization_key |
| dim_organization | CSV facility | organization_key |
| dim_payer | CSV insurer | payer_key (primary/secondary roles in claims) |
| fact_encounter | CSV encounter | patient, provider, organization, payer, date |
| fact_claim | Claim header | patient, provider, encounter, primary/secondary payer, date |
| fact_condition | Condition occurrence (Silver composite key) | patient, encounter, date |
| fact_procedure | Procedure occurrence (Silver composite key) | patient, encounter, date |
| fact_medication | Medication event (Silver event_key) | patient, encounter, payer, date |
| fact_observation | Observation event (Silver event_key) | patient, encounter, date |
| dim_fhir_patient | FHIR Patient resource | patient_key, FHIR only |
| fact_fhir_resource | One non-Patient FHIR resource | FHIR patient, encounter grouping, date |
| bridge_fhir_code | Distinct coding per FHIR resource, system, code | resource_key |

The CSV star uses deterministic SHA-256 keys on source-scoped natural identifiers.
FHIR is a separate mini-star: no assumption that FHIR resource IDs identify the same CSV event.
Do not union the two streams for clinical event counts without a verified crosswalk.
The bridge preserves multiple top-level FHIR codings without multiplying the resource fact.
Raw identifiers, patient DOB, names, addresses and free-text observation values are not promoted.
Keys are pseudonymous, not anonymous; clinical Gold still requires restricted access.
Patient and reference dimensions use Type 1 (current attributes); no SCD2 history is implied.

## Measures and caveats

- Encounter cost, payer coverage and duration live at encounter grain.
- Claims hold outstanding balances by payer role and claim status; these are not paid amounts.
  Do not sum encounter costs after joining to multiple claim headers.
- The 30-day readmission flag is an exploratory **candidate**, not a formal clinical/CMS metric:
  an inpatient encounter starting after (or at) the immediately preceding inpatient discharge
  and within 30 elapsed days. Overlapping encounters and missing discharges are excluded;
  no transfer, planned admission, mortality or eligibility exclusions are implemented.
- The calendar is fixed 1900–2100; date joins outside this range produce validation warnings.
- Orphan keys are counted as warnings (late arrivals are allowed); null and duplicate primary
  keys fail the job. Power BI should model role-playing date and payer relationships explicitly.

## Incremental behavior and restart

Gold reads the registered Silver tables (all 11 must exist on initial deployment).
It captures table IDs and Delta versions before processing. Each model checks its own
Silver version plus a model revision and the last successful Gold target version in
`ops.gold_processing_control` (external Delta at `gold/_ops/processing_control`).
Unchanged models are skipped. Changed models read a pinned full Silver snapshot and
synchronize only inserted, modified, or removed Gold rows by key with Delta MERGE.
This is version-gated incremental **writing**, not CDF incremental reading: changed
datasets are scanned in full. That is intentional to avoid changing Silver and to compute
readmission history correctly. For larger workloads, enable CDF in a separately reviewed
Silver migration and use affected-patient recomputation.

Checkpoints advance only after a successful model MERGE. A failed job can be rerun:
completed unaffected models skip, and failed models replay idempotently. No global
multi-table atomic publish is provided; use reports only after the job succeeds.
`force_rebuild=true` re-evaluates all models using MERGE (does not drop tables).
Increment MODEL_REVISION when model logic changes. Schema changes may require a migration.

## Deploy and run

1. Ensure the Gold ADLS container has a Unity Catalog external location covering its root,
   and the job's run-as identity has USE CATALOG, USE SCHEMA, CREATE TABLE, SELECT/MODIFY
   as appropriate, CREATE SCHEMA if necessary, and CREATE EXTERNAL TABLE on the location.
   All Silver tables must be registered in the configured catalog; no Gold credential is embedded.
2. Create the Git-backed serverless job using `databricks/jobs/JOB_silver_to_gold.json`
   (Jobs API create payload). For example, from a configured Databricks CLI profile:
   `databricks jobs create --json @databricks/jobs/JOB_silver_to_gold.json`.
   If using the UI, create two serverless notebook tasks in the order shown in the JSON,
   using Git source master. Keep concurrent runs at 1.
3. The dev job is deployed as JOB_silver_to_gold, numeric ID 1083297474836589. Verify that the ADF linked-service identity has CAN MANAGE RUN on this job.
4. In ADF Git mode, publish the new PL_silver_to_gold and updated PL_master. Supply
   the numeric job ID in master parameter `goldDatabricksJobId` if deploying to another workspace; dev defaults to 1083297474836589.
   PL_master waits for successful Bronze-to-Silver before passing its effective ingest date
   and batch ID to Gold. Gold processes all changed Silver models rather than filtering to
   the ADF sources or ingest date; this also picks up recovered historical partitions.
5. Run the new job manually first, with `batch_id` set to a test identifier and optional
   `ingest_date` as YYYY-MM-DD, then rerun to verify unchanged models skip. Verify Gold
   tables, relationships, costs, readmission candidates, and control entries before
   publishing reports. Next execute PL_master with the new job ID.

No preexisting Silver job/notebook/module, ingestion pipeline, linked service, or generated
ADF ARM export is changed. Publish from ADF to regenerate deployment artifacts.
