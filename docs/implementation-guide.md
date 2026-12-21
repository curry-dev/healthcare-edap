# Healthcare Enterprise Data & Analytics Platform — implementation and operations guide

**Project:** Healthcare EDAP | **Environment:** Azure development | **Data:** synthetic healthcare records | **Repository:** [curry-dev/healthcare-edap](https://github.com/curry-dev/healthcare-edap)

## Contents

- [Business purpose and architecture](#1-business-purpose-and-architecture)
- [Prerequisites and repository layout](#2-prerequisites-and-repository-layout)
- [Azure infrastructure and Bicep](#3-azure-infrastructure-and-bicep)
- [Security and permissions](#4-security-and-permissions)
- [ADLS and source ingestion](#5-adls-and-source-ingestion)
- [Azure Data Factory](#6-azure-data-factory)
- [Databricks and Silver processing](#7-databricks-and-silver-processing)
- [Unity Catalog and Gold processing](#8-unity-catalog-and-gold-processing)
- [End-to-end execution and recovery](#9-end-to-end-execution-and-recovery)
- [Testing and reconciliation](#10-testing-and-reconciliation)
- [Power BI reporting](#11-power-bi-reporting)
- [Operational limits and security checklist](#12-operational-limits-and-security-checklist)
- [Complete file reference](#13-complete-file-reference)

## 1. Business purpose and architecture

I built a healthcare analytics platform to consolidate synthetic clinical, billing and reference records and deliver a consistent analytical model for hospital utilization, patient demographics, healthcare costs, FHIR resource analysis and 30-day inpatient readmissions.

The platform separates ingestion, cleaning, analytical modeling and BI consumption. It uses Azure Data Factory for orchestration, ADLS Gen2 as persistent storage, Azure Databricks serverless notebooks for PySpark and Delta Lake transformations, Unity Catalog for external table registration and Power BI Desktop for stakeholder reporting.

![Implemented healthcare EDAP architecture](architecture.svg)

**Implementation decisions:**

- ADF owns the three-stage workflow and passes a shared ingestion date and batch ID; Databricks owns the per-dataset transformation loop.
- Landing retains original CSV/JSON files; Bronze stores Parquet in date-specific folders. Silver and Gold are external Delta tables, not merely directories of Parquet files.
- Silver uses business-key MERGE and dataset-specific data quality rules. Gold uses Delta version-based change detection, not a Change Data Feed.
- The Power BI report imports a local Gold snapshot rather than querying a live SQL service. A separate, reconciled readmission aggregate is calculated locally from the original synthetic pack.
- The original Bicep design includes Synapse, but the final implementation excludes Synapse from the runtime data flow. No SQL warehouse is required for the delivered report.

## 2. Prerequisites and repository layout

### Software and access

- Windows PowerShell (commands below are written for this shell), Git and Python 3.
- Azure CLI, Bicep CLI extension and the Azure Data Factory CLI extension.
- Appropriate Contributor-level or equivalent deployment access to the **target** resource group; additional role-assignment rights if assigning RBAC.
- Azure Entra sign-in with ADLS data-plane permissions, ADF authoring access, and authorized Databricks workspace/Unity Catalog access.
- Databricks CLI for creating jobs from JSON (optional; the live jobs can also be configured through the UI).
- Power BI Desktop, Nunito font and the certified AppSource Deneb visual for reproducing the current report styling.
- An original synthetic source pack if you need to rebuild Landing or regenerate the independent readmission cohort.

From PowerShell:

```powershell
winget install -e --id Microsoft.AzureCLI
# Open a new terminal after installation.
az --version
az bicep install
az bicep version
az extension add --name datafactory
git clone https://github.com/curry-dev/healthcare-edap.git
Set-Location healthcare-edap
git checkout master
git pull --ff-only
```

All subsequent relative paths assume the terminal is at the repository root. For an existing clone, use only the relevant Git commands; close Power BI Desktop before pulling to avoid conflicting PBIP changes.

```text
healthcare-edap/
├── infra/                     Bicep and compiled infrastructure template
├── factory/                   ADF factory Git artifact
├── linkedService/             ADF connection definitions
├── dataset/                   ADF input/output datasets
├── pipeline/                  ADF orchestration and copy activities
├── adf-devankshi-hdp/          ADF-generated ARM deployment artifacts
├── jobs/                      Databricks Jobs API JSON and exported YAML
├── notebook/                  Git-backed .ipynb entry points
├── modules/                   Reusable Python/PySpark implementation
├── SQL/                       Legacy SQL ingestion-control experiment
├── tests/                     Local unit and opt-in integration tests
├── reporting/                 Snapshot conversion, readmission and PBIP assets
├── docs/                      Documentation and screenshots
├── BRD/                       Original business-requirement material
└── notes/                     Historical setup notes
```

The `docs/HDP-Course-Kit/healthcare-data-platform/` subtree is reference material, **not** the deployed root project. Its deployment scripts, notebook paths and Synapse reporting workflow are different from this implementation.

## 3. Azure infrastructure and Bicep

### Environment inventory

| Resource | Development name | Purpose |
|---|---|---|
| Resource group | `NewBench` | Shared Azure resource group; do not delete it |
| ADLS Gen2 | `adlsdevankshihdp` | Landing, Bronze, Silver, Gold and originally provisioned synapse filesystem |
| ADF | `adf-devankshi-hdp` | Git-backed pipelines and managed identity |
| Databricks | `dbw-devankshi-hdp` | Premium workspace, serverless notebook jobs |
| Key Vault | `kv-devankshi-hdp` | RBAC-enabled secret management resource |
| Log Analytics | `law-devankshi-hdp` | Provisioned monitoring workspace |
| Synapse (original design) | `syn-devankshi-hdp` | Optional SQL-serving resource; not used by final report |

Names are the development configuration, not a requirement for another environment. The Bicep parameter file sets location to `westus2`, project to `devankshi-hdp`, environment to `dev` and owner tag to `devankshi`. The resource group is shared, so filter by the project tags and verify ownership before any modification.

![Azure resource group and resources](screenshots/azure/resource-groups-and-resources.png)

### Infrastructure file responsibilities

| File | Role |
|---|---|
| [infra/main.bicep](../infra/main.bicep) | Resource-group-scoped orchestration; common tags; calls six modules and outputs storage, ADF principal, Key Vault, Databricks, monitoring and Synapse information |
| [infra/main.bicepparam](../infra/main.bicepparam) | Environment-specific names, region, owner and secure password environment-variable reference |
| [infra/main.json](../infra/main.json) | Compiled ARM representation; generated from Bicep, not the source of truth |
| [storage.bicep](../infra/modules/storage.bicep) | StorageV2, HNS, Standard LRS, Cold tier and five non-public containers; HTTPS/TLS 1.2 and shared-key access disabled |
| [datafactory.bicep](../infra/modules/datafactory.bicep) | Creates ADF with a system-assigned managed identity |
| [databricks.bicep](../infra/modules/databricks.bicep) | Premium Databricks workspace, managed resource group, no-public-IP setting |
| [keyvault.bicep](../infra/modules/keyvault.bicep) | Standard vault with Azure RBAC and seven-day soft-delete retention |
| [monitoring.bicep](../infra/modules/monitoring.bicep) | Log Analytics workspace, PerGB2018 SKU and 30-day retention |
| [synapse.bicep](../infra/modules/synapse.bicep) | Original Synapse workspace definition, system identity and serverless endpoint output |

![Bicep workspace and resource definitions](screenshots/bicep/bicep-workspaces.png)

### Deployment runbook — original infrastructure template

**Important:** the committed `main.bicep` unconditionally provisions Synapse. It was used for infrastructure setup, but should not be redeployed unchanged merely to reproduce the finished Power BI report. The original subscription hit a Synapse workspace quota. For a new no-Synapse environment, review a separate IaC change that makes the Synapse module and its required parameters/outputs optional, or deploy the required individual modules. No such IaC change is implied by this guide. Provisioning and using Azure services can incur cost; preview and approve resource changes before creation.

1. Authenticate, select the intended subscription and verify the shared group:

```powershell
az login
az account list --output table
az account set --subscription "<your-subscription-id>"
az account show --output table
az group show --name NewBench --output table
```

If creating an entirely separate development group, use `az group create --name "<your-new-rg>" --location westus2` and substitute that group throughout.

2. Check provider readiness:

```powershell
$providers = @("Microsoft.Storage","Microsoft.DataFactory","Microsoft.Databricks","Microsoft.KeyVault","Microsoft.OperationalInsights","Microsoft.Synapse")
foreach ($provider in $providers) {
    az provider show --namespace $provider --query registrationState -o tsv
}
# Only if authorized and a required provider is not registered:
# az provider register --namespace Microsoft.Databricks --wait
```

3. Edit `infra/main.bicepparam` for the target and supply the Synapse password only for the original full-stack deployment. Do not place it in source control or on the command line:

```powershell
$securePassword = Read-Host "Synapse SQL admin password" -AsSecureString
$env:HDP_SQL_PASSWORD = [System.Net.NetworkCredential]::new("", $securePassword).Password
```

4. Compile, validate and preview:

```powershell
az bicep build --file infra/main.bicep
az deployment group validate --resource-group NewBench --parameters infra/main.bicepparam
az deployment group what-if --resource-group NewBench --parameters infra/main.bicepparam --mode Incremental
```

5. **Only after reviewing the preview and confirming quota and cost**, deploy the original template:

```powershell
az deployment group create --name devankshi-hdp-infrastructure --resource-group NewBench --parameters infra/main.bicepparam --mode Incremental
Remove-Item Env:HDP_SQL_PASSWORD
Remove-Variable securePassword
```

Clear the password variable even if validation or deployment fails. Use Incremental mode, never Complete mode in a shared resource group. Bicep creates the Azure resources, not the live ADF pipelines, Databricks jobs, Unity Catalog external locations, or all service role assignments.

6. Verify infrastructure and historical deployments without making changes:

```powershell
az resource list -g NewBench --query "[?tags.owner=='devankshi'].{Name:name,Type:type,Location:location}" -o table
az deployment group list -g NewBench --query "reverse(sort_by(@,&properties.timestamp))[].{Name:name,Status:properties.provisioningState,Time:properties.timestamp}" -o table
az deployment operation group list -g NewBench -n devankshi-hdp-infrastructure -o table
```

For official CLI details see [Bicep deployment](https://learn.microsoft.com/azure/azure-resource-manager/bicep/deploy-cli).

## 4. Security and permissions

The Bicep infrastructure is only one part of setting up authorization. Management-plane roles (e.g. Contributor) do **not** by themselves grant storage data access or permission to run a Databricks job.

| Principal | Minimum intended purpose |
|---|---|
| ADF system-assigned managed identity | Read Landing and write Bronze using ADLS data access; authenticate to Databricks via MSI |
| Databricks access connector managed identity / UC storage credential | Access approved Bronze, Silver and Gold paths using scoped ADLS data roles |
| ADF job-calling principal inside Databricks | Workspace access and permission to trigger/manage runs of the two jobs (e.g. CAN MANAGE RUN) |
| Databricks job run-as principal | READ FILES/WRITE FILES and external-table privileges as required, plus catalog/schema/table rights |
| Developer / BI snapshot downloader | Read authorized Gold data; author report and administer only approved resources |

Inspect the ADF principal and current storage role assignments:

```powershell
$adfPrincipal = az datafactory show -g NewBench --factory-name adf-devankshi-hdp --query identity.principalId -o tsv
$storageId = az storage account show -g NewBench -n adlsdevankshihdp --query id -o tsv
az role assignment list --assignee $adfPrincipal --scope $storageId --include-inherited -o table
```

For a new environment, an authorized administrator can scope assignments to the specific containers. Example commands (only if permissions are missing and approved):

```powershell
$landingScope = "$storageId/blobServices/default/containers/landing"
$bronzeScope = "$storageId/blobServices/default/containers/bronze"
az role assignment create --assignee-object-id $adfPrincipal --assignee-principal-type ServicePrincipal --role "Storage Blob Data Reader" --scope $landingScope
az role assignment create --assignee-object-id $adfPrincipal --assignee-principal-type ServicePrincipal --role "Storage Blob Data Contributor" --scope $bronzeScope
```

Check ACL traversal and RBAC propagation where applicable. In Databricks, add/assign the correct identity by its application/client identifier rather than relying on its display name, and grant the two jobs the necessary run permissions. ADF's Databricks linked service uses the workspace URL and resource ID with MSI authentication. The Azure role on the workspace and Databricks workspace/job permissions are separate checks.

![Storage access permissions](screenshots/data-lake-storage/storage-access-permissions.png)

Key Vault is available in the architecture, but these runtime ADLS/Databricks connections use identity-based access; I do not claim a secret retrieval workflow or that Key Vault is required for every job. The legacy SQL script contains a plaintext sample login password: **do not reuse it**. If that credential was ever deployed, rotate it and remove it securely from the repository/history. Also review historical notes and screenshots for credentials and unnecessary organizational identifiers; synthetic data does not make credentials safe to publish.

## 5. ADLS and source ingestion

| Source directory | Files / logical datasets | Purpose |
|---|---|---|
| ehr_csv | patients, encounters, conditions, observations, medications, procedures (CSV) | Patient and clinical events |
| ehr_fhir | FHIR JSON bundles | Separate resource-based healthcare model |
| claims | claims.csv | Claim-header financial data |
| reference | organizations.csv, providers.csv, payers.csv | Facility, provider and insurance dimensions |

There are **11 Silver datasets**: ten CSV datasets plus the projected FHIR resource dataset. Source rows and clinical-resource rows have different grains; a FHIR bundle may contain multiple resources. The CSV and FHIR patient identifiers are not assumed to match.

### Physical storage structure

```text
landing/
  ehr_csv/*.csv
  ehr_fhir/*.json
  claims/*.csv
  reference/*.csv
bronze/
  <source>/ingest_date=YYYY-MM-DD/<file>.parquet
silver/
  <dataset>/_delta_log/...
  _ops/audit/<dataset>/
  _ops/control/<dataset>/
  _ops/quarantine/<dataset>/
gold/
  dim_*/_delta_log/...
  fact_*/_delta_log/...
  bridge_fhir_code/_delta_log/...
  _ops/processing_control/
  _ops/pipeline_reconciliation/
  _ops/pipeline_replay_baselines/
  _powerbi/<export_id>/...    # optional notebook export
```

![ADLS containers](screenshots/data-lake-storage/data-lake-storage-containers.png)

![Landing and source folder structure](screenshots/data-lake-storage/source-folder-structure.png)

![Ingestion date partitioning](screenshots/data-lake-storage/ingest-date-partitioning.png)

![Delta transaction log and data files](screenshots/data-lake-storage/delta-lake.png)

### Upload original synthetic data

Use the extracted original source pack (not the Parquet reporting snapshot). Set the path to the folder that directly contains the four source directories.

```powershell
$sourceRoot = "C:\path\to\extracted\landing"
$account = "adlsdevankshihdp"
foreach ($source in @("ehr_csv","ehr_fhir","claims","reference")) {
    $local = Join-Path $sourceRoot $source
    if (!(Test-Path $local)) { throw "Missing source directory: $local" }
    az storage blob upload-batch --account-name $account --source $local --destination landing --destination-path $source --auth-mode login --overwrite false
    if ($LASTEXITCODE -ne 0) { throw "Upload failed: $source" }
}
az storage fs file list --account-name $account --auth-mode login -f landing --recursive false -o table
```

The above is an example for populating a new Landing area; do not overwrite an existing snapshot unintentionally. Azure role/ACL authorization is required because shared keys are disabled. List Bronze paths to confirm a specific date exists:

```powershell
az storage fs file list --account-name $account --auth-mode login -f bronze --path "ehr_csv/ingest_date=2026-12-17" -o table
```

An explicit ingestion date identifies the partition; it is not necessarily the local calendar date. When left blank, ADF uses UTC.

## 6. Azure Data Factory

### Deployment and Git integration

In ADF Studio, configure Git integration with `curry-dev/healthcare-edap`, collaboration branch `master` and root folder `/`. Confirm the factory configuration, linked services, datasets and pipelines are present; test linked services and publish. A Git commit alone does not deploy changes into the live factory. Use **Validate all** and **Publish** to regenerate the ARM artifacts for the current config. Existing exports under `adf-devankshi-hdp/` are deployment artifacts and may lag the collaboration branch. Do not deploy a stale export over a working factory.

![ADF linked services](screenshots/data-factory/linked-services.png)

| Git file | Responsibility |
|---|---|
| [factory/adf-devankshi-hdp.json](../factory/adf-devankshi-hdp.json) | Factory Git artifact |
| [LS_ADLS_Healthcare.json](../linkedService/LS_ADLS_Healthcare.json) | Azure Blob FS endpoint for Landing/Bronze |
| [LS_DBX_Healthcare.json](../linkedService/LS_DBX_Healthcare.json) | Databricks MSI connection with workspace resource ID |
| [LS_SQL_Healthcare.json](../linkedService/LS_SQL_Healthcare.json) | Legacy SQL Server connection; not used by the active master workflow |
| [DS_Landing_CSV.json](../dataset/DS_Landing_CSV.json) | Parameterized delimited-text source |
| [DS_Landing_JSON.json](../dataset/DS_Landing_JSON.json) | Parameterized FHIR JSON source |
| [DS_Bronze_Parquet.json](../dataset/DS_Bronze_Parquet.json) | Parameterized Parquet sink |
| [DS_Landing_FHIR_Binary.json](../dataset/DS_Landing_FHIR_Binary.json), [DS_Bronze_FHIR_Binary.json](../dataset/DS_Bronze_FHIR_Binary.json) | Earlier binary-copy experiment; not referenced by current Copy activities |

The optional ARM deployment route is useful for a separate environment once the factory has been published and the parameter file updated. Do not use the following commands against a shared or working factory without reviewing the preview and actual exported contents:

```powershell
az deployment group what-if -g NewBench --template-file adf-devankshi-hdp/ARMTemplateForFactory.json --parameters "@adf-devankshi-hdp/ARMTemplateParametersForFactory.json" --mode Incremental
# After review and approval of the target configuration:
# az deployment group create -g NewBench --template-file adf-devankshi-hdp/ARMTemplateForFactory.json --parameters "@adf-devankshi-hdp/ARMTemplateParametersForFactory.json" --mode Incremental
```

The `linkedTemplates/` folder provides the generated split-template alternative. It requires accessible linked-template artifacts and corresponding parameters; the single-template route is shown here instead.

### Orchestration

[PL_master.json](../pipeline/PL_master.json) calculates `effectiveIngestDate` once, then calls three child pipelines with `waitOnCompletion=true` and success dependencies. It uses its own ADF run ID as the shared batch ID for both Databricks stages.

![Master ADF pipeline](screenshots/data-factory/pipelines/pl_master.png)

| Master parameter | Type | Example / default |
|---|---|---|
| sources | Array | `["ehr_csv","claims","reference","ehr_fhir"]` |
| ingestDate | String | `2026-12-17` or empty for UTC current date |
| goldDatabricksJobId | String | `1083297474836589` in development; replace for a new workspace |

#### Landing → Bronze

[PL_landing_to_bronze.json](../pipeline/PL_landing_to_bronze.json) loops over the supplied source folders (batchCount 4). Within the loop a Switch distinguishes CSV and JSON; unknown sources fail explicitly. Copy retries twice with a 30-second interval and preserves file hierarchy. Both cases write Parquet; FHIR mapping serializes the complex `entry` array to a string so the Silver reader can reconstruct the bundle. The pipeline adds `updated_at` ingestion metadata.

![ForEach input configuration](screenshots/data-factory/pipelines/pl-landing-to-bronze-foreach.png)

![File format switch](screenshots/data-factory/pipelines/pl-landing-to-bronze-switch.png)

![Copy source configuration](screenshots/data-factory/pipelines/pl-landing-to-bronze-copy-source.png)

![Copy sink configuration](screenshots/data-factory/pipelines/pl-landing-to-bronze-copy-sink.png)

#### Bronze → Silver

[PL_bronze_to_silver.json](../pipeline/PL_bronze_to_silver.json) invokes existing Databricks job `788810607058202` through `LS_DBX_Healthcare`. ADF serializes `sources` to a JSON string, maps `ingestDate → ingest_date`, and `batchId → batch_id`. For a different workspace, edit the hard-coded Bronze-to-Silver job ID in this child pipeline before publishing.

![Bronze-to-Silver pipeline activity](screenshots/data-factory/pipelines/pl-bronze-to-silver.png)

![Bronze-to-Silver parameters](screenshots/data-factory/pipelines/pl-bronze-to-silver-parameters.png)

#### Silver → Gold

[PL_silver_to_gold.json](../pipeline/PL_silver_to_gold.json) runs the second Databricks job. It receives `databricksJobId`, `batchId`, and `ingestDate`. Gold discovers changed Silver models from registered Delta versions; the date is for audit lineage rather than a source filter.

![Silver-to-Gold pipeline activity](screenshots/data-factory/pipelines/pl-silver-to-gold.png)

![Silver-to-Gold parameters](screenshots/data-factory/pipelines/pl-silver-to-gold-parameters.png)

## 7. Databricks and Silver processing

### Job setup and deployment

The two live Git-backed jobs execute from the repository's `master` branch. The exported YAML under `jobs/exported/` captures the workspace job settings; the JSON under `jobs/` is a Jobs API create-payload reference. The YAML is not a standalone deployable Databricks Asset Bundle; no root `databricks.yml` is present.

![Databricks job list](screenshots/databricks/jobs/jobs-list.png)

In the Databricks workspace, connect GitHub and authorize the repository. Use Git source on each job, serverless notebook compute, and a run-as identity with appropriate data privileges. Ensure notebooks are opened as notebooks and `modules/` remains an ordinary Python package in the Git checkout. The notebooks find the repository root and add it to `sys.path`; no hard-coded user workspace path is needed.

**For a new workspace only:** configure the current Databricks CLI, authenticate with the target workspace, and first review the job payloads. The development jobs already exist, so creating them again would duplicate them.

```powershell
databricks auth login --host "https://<your-workspace-host>" --profile healthcare-dev
databricks jobs list --profile healthcare-dev
```

The [Silver Jobs API JSON](../jobs/JOB_Bronze_To_Silver.json) has the older `hdp` catalog default while the [actual Silver export](../jobs/exported/JOB_bronze_to_silver.yaml) has the deployed workspace catalog, lower-case task keys and serverless environment settings. Prefer recreating from the exported settings in the UI, or create a local corrected JSON copy with the actual catalog/compute parameters. Do **not** blindly submit the older reference JSON to another workspace.

The [Gold Jobs API JSON](../jobs/JOB_silver_to_gold.json) includes Git source, Gold tasks, job parameters and success dependency. [The actual Gold export](../jobs/exported/JOB_silver_to_gold.yaml) documents the workspace definition.

```powershell
# New workspace only, after reviewing/editing the target parameters and compute:
# databricks jobs create --json "@jobs/JOB_silver_to_gold.json" --profile healthcare-dev
# databricks jobs create --json "@<reviewed-silver-create-payload>.json" --profile healthcare-dev
```

Record the numeric job IDs returned by Databricks and set them in ADF before publishing. An ID is assigned by the Databricks workspace to a job; it is not an arbitrary number generated by ADF. Replace the IDs when migrating workspaces.

### Silver task graph

```mermaid
flowchart LR
    R["resolve_datasets"] --> E["foreach_source"]
    E --> V["validate_silver"]
    V --> U["register_silver_tables"]
    E -.- T["Nested task: invoke_transformations<br/>one configured dataset per iteration"]
```

![Silver task dependency graph](screenshots/databricks/jobs/job-bronze-to-silver/job-bronze-to-silver-task-dependency-graph.png)

[NB_Resolve_Datasets.ipynb](../notebook/NB_Resolve_Datasets.ipynb) converts the source-folder array into dataset-level dictionaries using the dataset configuration and publishes them as the task value `datasets`. The deployed For each task uses `{{tasks.resolve_datasets.values.datasets}}`.

Its nested task invokes [NB_silver_transformations.ipynb](../notebook/NB_silver_transformations.ipynb) with `source={{input.source}}` and `dataset_name={{input.dataset_name}}`. All other job-level parameters reach the notebook widgets. This is why ADF does not need a separate loop over individual datasets for Bronze-to-Silver.

![Silver job-level parameters](screenshots/databricks/jobs/job-bronze-to-silver/job-bronze-to-silver-job-level-parameters.png)

![For each task settings](screenshots/databricks/jobs/job-bronze-to-silver/job-bronze-to-silver-foreach.png)

![Nested notebook parameters](screenshots/databricks/jobs/job-bronze-to-silver/job-bronze-to-silver-invoke-notebook.png)

### Silver job parameters

| Key | Example | Purpose |
|---|---|---|
| sources | `["ehr_csv","claims","reference","ehr_fhir"]` | JSON array of folder names |
| ingest_date | `2026-12-17` | Existing Bronze folder date |
| batch_id | ADF master run ID | Correlates attempts and validation |
| storage_account | `adlsdevankshihdp` | ADLS account name |
| catalog | `dbw_devankshi_hdp_7405611436900304` | Unity Catalog namespace |
| strict_references | `false` | Allow relationship warnings for late arrivals |
| skip_completed | `false` | Process again; use true only for an unchanged immutable Bronze partition |

For a **manual notebook test**, use a single source and matching dataset, e.g. `source=claims`, `dataset_name=claims`, an actual Bronze date, `storage_account=adlsdevankshihdp`, `batch_id=manual-test-001`, `skip_completed=false`. Run from the Git checkout and use an isolated environment for destructive or invalid-input tests.

### Transformation sequence

The reusable notebook executes the following stages in separate cells:

1. Locate the Bronze date partition and exactly one configured CSV-derived Parquet file (or the full FHIR partition).
2. Read Parquet; for FHIR, reconstruct the bundles, explode entries and project clinically useful resource fields.
3. Standardize column names, reject unreviewed source columns and derive stable event fingerprints for ID-less records where configured.
4. Drop or mask sensitive fields, normalize categorical values and cast date, timestamp and numeric columns. No raw FHIR text, identifier arrays, addresses or attachments are promoted.
5. Apply dataset-specific quality predicates and required business keys. Append rejected rows to quarantine and fail the dataset before MERGE if hard errors exist. Known medication chronology anomalies are warnings rather than silent corrections.
6. Deduplicate by configured identity (not by ingestion timestamp).
7. Add source, date, batch and processing metadata, then MERGE to the Silver Delta table.
8. Record the run result and partition control state. After all datasets succeed, run Silver validation and register verified external tables.

| Dataset type | Business key |
|---|---|
| claims, patients, encounters, providers, organizations, payers | id |
| conditions, procedures | patient + encounter + system + code + start |
| medications, observations | deterministic event_key |
| fhir_resources | resource_type + resource_id |

The reusable MERGE updates matching business keys and inserts new keys while preserving replay safety; unchanged/older records are handled according to the merge's version rules. A repeated batch does not automatically mean a new business record. A partition with `SUCCEEDED` status can be skipped on an explicitly immutable replay; a failed/DQ-failed partition can be corrected and rerun. This is **partition-driven ingestion**, not an automatic modified-time watermark scheduler.

![Silver job execution graph](screenshots/databricks/jobs/job-bronze-to-silver/job-bronze-to-silver-run-task-graph.png)

![Per-dataset execution results](screenshots/databricks/jobs/job-bronze-to-silver/job-bronze-to-silver-run-foreach.png)

![Silver job history](screenshots/databricks/jobs/job-bronze-to-silver/job-bronze-to-silver-run-history.png)

![Silver validation output](screenshots/databricks/jobs/job-bronze-to-silver/job-bronze-to-silver-validation-output.png)

The operational paths in [silver_operations.md](silver_operations.md) retain attempt IDs and counts:

- Audit: start/terminal events, status, stages, input/valid/rejected/deduplicated rows.
- Processing control: latest attempt per source, dataset and ingestion date.
- Quarantine: typed, privacy-minimized rejected rows plus rule and attempt metadata; restrict it as clinical data.

See [silver_privacy.md](silver_privacy.md) and [silver_validation_and_catalog.md](silver_validation_and_catalog.md) for the detailed rules and registration contract. Privacy minimization and SHA-256 pseudonymous identifiers are not formal anonymization or a HIPAA compliance guarantee.

## 8. Unity Catalog and Gold processing

The current development catalog is `dbw_devankshi_hdp_7405611436900304`. It has `silver`, `gold` and `ops` schemas. A Unity Catalog external location associates an approved ADLS path with a storage credential; an external table maps a catalog/schema/table name to a specific physical Delta table. The data remains in ADLS rather than being copied into catalog-managed storage.

Configure a storage credential backed by the Azure Databricks access connector's managed identity; cover the Bronze, Silver and Gold container roots with authorized external locations. Reuse existing locations if they already cover those paths.

![Workspace catalog](screenshots/databricks/catalog/catalog.png)

![Unity Catalog external locations](screenshots/databricks/catalog/external-locations.png)

[NB_Register_Silver_Tables.ipynb](../notebook/NB_Register_Silver_Tables.ipynb) creates the `silver` and `ops` schemas if missing and verifies/registers existing Delta data. It does not provision storage credentials, move data, overwrite tables or silently repoint an existing table. The Gold notebook creates its required external analytical tables.

Example inspection commands, in a Databricks SQL notebook with serverless compute:

```sql
SHOW SCHEMAS IN dbw_devankshi_hdp_7405611436900304;
SHOW TABLES IN dbw_devankshi_hdp_7405611436900304.silver;
SHOW TABLES IN dbw_devankshi_hdp_7405611436900304.gold;
SHOW TABLES IN dbw_devankshi_hdp_7405611436900304.ops;
DESCRIBE DETAIL dbw_devankshi_hdp_7405611436900304.gold.fact_encounter;
DESCRIBE HISTORY dbw_devankshi_hdp_7405611436900304.gold.fact_encounter LIMIT 5;
```

![Registered Silver tables](screenshots/databricks/catalog/schema-silver.png)

![Registered Gold tables](screenshots/databricks/catalog/schema-gold.png)

![Operations schema](screenshots/databricks/catalog/schema-ops.png)

### Gold star schema

The model uses deterministic source-scoped keys, Type-1 dimensions and date-role joins. FHIR has a separate mini-star with a code bridge; do not union FHIR and CSV events without a validated crosswalk.

| Gold table | Grain | Report use |
|---|---|---|
| dim_date | One calendar date (1900–2100) | Date filtering |
| dim_patient | One CSV patient | Demographics |
| dim_provider | One CSV provider | Practitioner analysis |
| dim_organization | One healthcare facility | Hospital analysis |
| dim_payer | One insurer | Payer and cost analysis |
| dim_fhir_patient | One FHIR Patient resource | FHIR demographics |
| fact_encounter | One clinical encounter | Utilization, cost, exploratory readmission candidate |
| fact_claim | One claim header | Claim status and outstanding balances |
| fact_condition | One condition occurrence | Clinical diagnoses |
| fact_procedure | One procedure occurrence | Performed procedures and costs |
| fact_medication | One recorded medication event | Prescribing and costs |
| fact_observation | One observation event | Clinical measures |
| fact_fhir_resource | One non-Patient FHIR resource | Resource mix and volume |
| bridge_fhir_code | One resource/system/code combination | Multiple codings without multiplying resource grain |

The [Gold design](gold_layer.md) describes principal joins and the distinction between the exploratory readmission flag in `fact_encounter` and the separate eligible-stay quality rate in the final report.

### Gold job execution

```mermaid
flowchart LR
    G["NB_gold_transformations<br/>capture Silver versions, build changed models"] --> V["NB_Validate_Gold<br/>reconcile pinned snapshot and output"]
```

![Gold job parameters](screenshots/databricks/jobs/job-silver-to-gold/job-silver-to-gold-job-level-parameters.png)

![Gold task dependency graph](screenshots/databricks/jobs/job-silver-to-gold/job-silver-to-gold-task-dependency-graph.png)

[NB_gold_transformations.ipynb](../notebook/NB_gold_transformations.ipynb) reads the registered Silver snapshots and builds the calendar, six dimensions in total, seven facts and code bridge. [NB_Validate_Gold.ipynb](../notebook/NB_Validate_Gold.ipynb) verifies the output and saves reconciliation results.

Gold captures the Delta table ID and version for each Silver dependency. A model rebuilds only when its dependencies, model revision or target checkpoint have changed, or when `force_rebuild=true`. A changed model re-reads its pinned complete input snapshot and applies key-based Delta synchronization; the checkpoint advances only after MERGE completes. This reduces unnecessary writes but is not row-level CDF processing. It handles new historical data and cross-partition encounter history without filtering by the current ingest date.

| Gold job parameter | Example / default |
|---|---|
| catalog | dbw_devankshi_hdp_7405611436900304 |
| storage_account | adlsdevankshihdp |
| batch_id | Master ADF run ID or manual test ID |
| ingest_date | Explicit lineage date or empty |
| force_rebuild | false |

![Gold job run graph](screenshots/databricks/jobs/job-silver-to-gold/job-silver-to-gold-run-task-graph.png)

![Gold job history](screenshots/databricks/jobs/job-silver-to-gold/job-silver-to-gold-run-history.png)

## 9. End-to-end execution and recovery

Run the **published** ADF `PL_master` after confirming all selected Landing sources exist and both Databricks jobs are available. In ADF Studio, use Add trigger → Trigger now, enter the source array, set the ingestion date (or explicitly leave it blank), and supply the Gold job ID. Monitor the master, its three children, and Databricks job runs. On initial build, include all four sources; all 11 Silver datasets must exist for the complete Gold model.

An equivalent CLI trigger uses a temporary parameter file to avoid PowerShell JSON-escaping issues:

```powershell
$paramsFile = Join-Path $env:TEMP "healthcare-master-params.json"
@{
    sources = @("ehr_csv","claims","reference","ehr_fhir")
    ingestDate = "2026-12-17"  # Replace with the intended ingestion date.
    goldDatabricksJobId = "1083297474836589"
} | ConvertTo-Json | Set-Content -Path $paramsFile -Encoding ascii
$runId = az datafactory pipeline create-run --factory-name adf-devankshi-hdp --resource-group NewBench --name PL_master --parameters "@$paramsFile" --query runId -o tsv
az datafactory pipeline-run show --factory-name adf-devankshi-hdp --resource-group NewBench --run-id $runId -o table
Remove-Item $paramsFile
```

This starts an actual run and can incur Azure and Databricks costs. Review the date and selected sources before execution. See [ADF CLI pipeline commands](https://learn.microsoft.com/cli/azure/datafactory/pipeline).

When triggering the individual stages in ADF Studio, use these parameters:

| Pipeline | Parameters |
|---|---|
| PL_landing_to_bronze | sources, ingestDate |
| PL_bronze_to_silver | sources, ingestDate, batchId |
| PL_silver_to_gold | ingestDate, batchId, databricksJobId |

Use the same actual Bronze date for Silver. For a full-run reconciliation, use the real master batch ID—not the Databricks task run ID. For a Gold-only manual test, a distinct test batch ID is appropriate.

### Troubleshooting and restart

| Symptom | Check / corrective action |
|---|---|
| ADF linked-service failure (3200, unauthorized) | Validate MSI identity, workspace URL/resource ID, workspace membership and job access separately from Azure IAM |
| Databricks job not visible | Inspect ADF output and numeric job ID; locate runs under the target job |
| Queued or blocked ForEach | Inspect previous active runs, retries, job concurrency/queue and serverless availability |
| Required widget error | Confirm source and dataset_name are mapped from the loop and ingest_date/storage_account are supplied |
| Bronze PATH_NOT_FOUND | Locate actual source/date in ADLS; use the exact UTC-derived date; check FHIR Copy output |
| Delta transaction log missing | Verify the target is a valid Delta table before MERGE; do not treat an arbitrary Parquet folder as Delta |
| Silver DQ failure | Inspect aggregate audit and restricted quarantine, correct the source, rerun selected dates; do not bypass DQ |
| Gold validation failure | Inspect reconciliation/checkpoints; rerun once inputs are stable |
| Databricks trial or credits exhausted | Do not repeatedly trigger unavailable compute; use previously exported local BI data; resume cloud processing only when compute access is restored |
| Synapse workspace quota exhausted | No runtime dependency in final project; avoid redeploying original full template until quota is resolved or optional module is reviewed |

If the master fails after a successful Bronze stage, rerun the failed child with the same intended date and batch context, then run the dependent stage after success. Alternatively rerun the master with a new batch ID and the same date, understanding that Landing-to-Bronze may re-copy files. Avoid running overlapping Silver/Gold jobs against the same data. Never delete a working Delta path to resolve a generic read error.

## 10. Testing and reconciliation

### Automated quality gates

Silver checks source keys, quality, counts, duplicates, privacy and relationship conditions. Gold checks primary keys, expected row counts, checkpoint/table consistency, exact multiset equality of expected projection and persisted data, and decimal financial control totals. Foreign-key orphan counts are warnings by default; independent source correctness or complete Landing inventory is not proven solely by matching the Gold projection.

Inspect the reconciliation table from a Databricks notebook:

```sql
SELECT validated_at, batch_id, layer, dataset, check_name, status,
       actual_value, expected_value, detail
FROM dbw_devankshi_hdp_7405611436900304.ops.pipeline_reconciliation
WHERE status IN ('FAIL', 'ERROR', 'WARN', 'SKIPPED')
ORDER BY validated_at DESC;
```

For a manual full-pipeline reconciliation, open [NB_Reconcile_Pipeline.ipynb](../notebook/NB_Reconcile_Pipeline.ipynb) immediately after the successful master, set `batch_id` to the master run ID, `ingest_date` to its effective date, `sources` to the same JSON array, and set the current storage account/catalog. Optionally fill `adf_copy_counts` using the actual ADF Copy output counters per selected source. Run all cells; do not invent counts. If counters are absent, Landing-to-Bronze checks are not fully measured.

### No-change incremental replay

1. Open [NB_Test_Incremental_Replay.ipynb](../notebook/NB_Test_Incremental_Replay.ipynb) with `action=capture`, `baseline_id=gold-replay-001` (unique), `gold_only=true`.
2. Run `PL_silver_to_gold` with a new test batch ID and default `force_rebuild=false`, without changing any Silver input.
3. Return to the replay notebook, set `action=verify`, retain the baseline ID, and run all cells.
4. Expect unchanged Gold models to skip and data versions/business-row multisets to remain unchanged. Operation logs are allowed to change. Complete verification before historical Delta versions are expired.

For full-master replay, capture a new baseline and use `gold_only=false` as described in [testing_and_reconciliation.md](testing_and_reconciliation.md). Same-date ingestion metadata can change without changing business rows.

### Local tests

Run from repository root. Python unittest runs pure/configuration tests; Spark-dependent tests require a compatible local Java/PySpark runtime, and Delta integration additionally requires compatible delta-spark and Delta JARs.

```powershell
python -m unittest discover -s tests -p "test_*.py"
# Opt-in local Delta integration; writes only to temporary test directories.
$env:RUN_DELTA_TESTS = "1"
python -m unittest discover -s tests -p "test_pipeline_delta_replay.py"
Remove-Item Env:RUN_DELTA_TESTS
```

One existing test, `tests/test_silver_validation.py`, still refers to the previous `databricks/jobs/` directory; the present job JSON is in `jobs/`. That path needs updating in a separate code change before treating the full suite as a passing regression suite. The guide documents existing tests; it does not claim a fresh run of the cloud or local test suite.

### Verified reporting snapshot counts

The committed [export manifest](../reporting/powerbi-data/manifest.csv) records the same row counts for the source Delta snapshots and exported Parquet files:

| Model | Delta rows | Parquet rows |
|---|---:|---:|
| dim_date | 73,414 | 73,414 |
| dim_patient | 1,125 | 1,125 |
| dim_provider | 815 | 815 |
| dim_organization | 815 | 815 |
| dim_payer | 10 | 10 |
| dim_fhir_patient | 100 | 100 |
| fact_encounter | 65,946 | 65,946 |
| fact_claim | 117,775 | 117,775 |
| fact_condition | 39,585 | 39,585 |
| fact_procedure | 179,100 | 179,100 |
| fact_medication | 51,829 | 51,829 |
| fact_observation | 816,125 | 816,125 |
| fact_fhir_resource | 162,215 | 162,215 |
| bridge_fhir_code | 117,795 | 117,795 |

These are recorded export results for the supplied synthetic snapshot, not live Azure counts. The screenshot run histories are historical execution evidence.

## 11. Power BI reporting

### Reproduce the committed report (no cloud compute required)

The repository includes the PBIP project, report definitions, semantic model, 14 exported Parquet tables and a readmission aggregate CSV. For the existing synthetic snapshot, simply use the committed files; no new Databricks run or Azure Synapse/SQL warehouse is needed.

```powershell
git pull --ff-only
Get-ChildItem .\reporting\powerbi-data\ -File
Start-Process .\reporting\powerbi\report.pbip
```

In Power BI Desktop, use Transform data → Manage parameters and update `ExportFolder` to the absolute path of your local `reporting\powerbi-data` folder. The TMDL parameter currently contains the original developer's machine-specific path. Apply the changes and refresh. Never update all 15 query paths by hand; they share the parameter. Confirm the files exist and the imported counts match the manifest.

The project uses the custom `healthcare-theme.json`, Nunito typography and rounded-bar Deneb visuals. Install Nunito from [Google Fonts](https://fonts.google.com/specimen/Nunito) on Windows and restart Desktop. If a chart says CustomVisualNotFound, add the **certified** Deneb AppSource visual via Insert → More visuals → From AppSource → Deneb; see [Deneb installation](https://deneb.guide/docs/getting-started). Save and reopen if required. The project already contains chart definitions and measures; no rebinding is ordinarily needed.

### Regenerate the Gold snapshot, if necessary

**Option A — existing Delta data and no Databricks compute:** the repository also contains the earlier synthetic Delta snapshot under `reporting/gold-delta/gold/`. If that snapshot is suitable, skip the Azure download and run the conversion directly. For a new snapshot, download a complete, stable Delta snapshot for each of the 14 tables (including `_delta_log` and active Parquet files). Do not download selected `part-*.parquet` files alone or concatenate physical data files, because Delta transaction history determines the active snapshot. Avoid writing into existing folders for another snapshot.

The following example creates parent directories before each download, avoiding the missing-directory errors observed with batch downloads on Windows. It excludes operational paths by listing each named table individually, and leaves the source unchanged. Storage reads/downloads can incur Azure costs.

```powershell
$account = "adlsdevankshihdp"
$root = Join-Path (Get-Location) "reporting\gold-delta"
if (Test-Path $root) { throw "Use a fresh gold-delta folder; archive the existing folder first." }
$tables = @("dim_date","dim_patient","dim_provider","dim_organization","dim_payer","dim_fhir_patient","fact_encounter","fact_claim","fact_condition","fact_procedure","fact_medication","fact_observation","fact_fhir_resource","bridge_fhir_code")
foreach ($table in $tables) {
    $names = az storage fs file list --account-name $account -f gold --path $table --recursive true --exclude-dir --auth-mode login --num-results 5000 --query "[].name" -o json
    if ($LASTEXITCODE -ne 0) { throw "Cannot list $table" }
    $files = @(($names -join "`n") | ConvertFrom-Json)
    if ($files.Count -eq 0 -or $files.Count -ge 5000) { throw "Empty or possibly paginated listing for $table; verify complete inventory." }
    foreach ($name in $files) {
        if ($name -like "*/") { continue }
        $destination = Join-Path $root $name
        New-Item -ItemType Directory -Path (Split-Path $destination -Parent) -Force | Out-Null
        az storage blob download --account-name $account --container-name gold --name $name --file $destination --auth-mode login --only-show-errors
        if ($LASTEXITCODE -ne 0) { throw "Download failed: $name" }
    }
}
```

Keep Gold stable during download. The DFS listing excludes directories and the example stops on a potentially paginated result; for larger tables, use [continuation markers](https://learn.microsoft.com/cli/azure/storage/fs/file) or directory-aware Storage Explorer to capture the entire inventory. Test access and one table before downloading all data.

Despite the historical filename, [reporting/delta-to-csv.py](../reporting/delta-to-csv.py) writes **Parquet** files and a CSV row-count manifest. It locates `reporting/gold-delta/` (also supports a nested `gold/` folder), verifies each Delta log, uses DuckDB's Delta extension to read the snapshot, writes `reporting/powerbi-data/<table>.parquet`, and compares row counts.

```powershell
python -m pip install duckdb
python .\reporting\delta-to-csv.py
```

The script will write to the reporting snapshot directory, so make a backup before regenerating. DuckDB extension installation requires network access; some Windows DuckDB/Delta versions mis-handle absolute drive paths (e.g. duplicate drive letters). If that occurs, use a compatible Linux/WSL Python environment with the repository mounted on a Linux path, or the committed snapshot. No export rerun is required merely to reproduce the report.

**Option B — when serverless compute is available:** run [NB_Export_Gold_PowerBI.ipynb](../notebook/NB_Export_Gold_PowerBI.ipynb) after successful Gold validation with `catalog` and `storage_account` set to the current environment. It verifies current checkpoints, materializes one Parquet per table and writes a completion manifest under `gold/_powerbi/<export_id>/`. Copy the printed completed export ID and execute:

```powershell
.\reporting\powerbi\download_snapshot.ps1 -ExportId "<successful-export-id>"
```

[download_snapshot.ps1](../reporting/powerbi/download_snapshot.ps1) checks the manifest and downloads named data files to `$HOME\healthcare-powerbi-data\<export_id>\data`. Point `ExportFolder` at that data folder and include the matching readmission CSV if using page six. This alternative uses a Databricks notebook run and ADLS reads/writes, so it is not necessarily free.

### Separate 30-day readmission calculation

The sixth page is intentionally sourced from a separate aggregate, not from the exploratory prior-discharge flag in `fact_encounter`. The original Gold fact lacked certain source-level fields needed to reproduce the eligible index cohort exactly.

[build_readmissions.py](../reporting/build_readmissions.py) reads the synthetic source ZIP or extracted folder, deduplicates encounter IDs, identifies completed inpatient stays, excludes index discharges on or after the patient's death date, finds the next inpatient admission in 0–30 calendar days, maps diagnosis families, and aggregates by discharge month, hospital, payer and condition family.

```powershell
python .\reporting\build_readmissions.py "C:\path\to\HDP-Data-Pack.zip" --verify-handbook
```

The verification option checks the known synthetic fixture; omit it for other synthetic datasets. This command writes:

- `reporting/readmissions/fact_inpatient_stay.csv`: intermediate stay-level cohort.
- `reporting/powerbi-data/agg_readmission_monthly.csv`: reporting aggregate.
- `reporting/readmissions/reconciliation.json`: independent fact-to-aggregate checks.

This is an offline reporting transformation; it does not modify the cloud Gold tables or ADF pipelines. The [reconciliation result](../reporting/readmissions/reconciliation.json) records:

| Quality metric | Result |
|---|---:|
| Completed inpatient stays | 866 |
| Excluded index stays | 13 |
| Eligible index stays | 853 |
| Readmissions within 30 days | 108 |
| Readmission rate | 12.7% (108 ÷ 853) |
| Total index-stay cost | $15,969,493.62 |
| Highest-rate diagnosis group | Coronary disease: 33/119 (27.7%) |

The reported quality measure is a simplified, unadjusted definition, not a formal CMS measure. Dividing aggregated counts rather than averaging per-row rates prevents incorrectly weighting cohorts of unequal sizes.

```dax
Index Stays = SUM ( agg_readmission_monthly[index_stays] )
Readmissions = SUM ( agg_readmission_monthly[readmissions_30d] )
Readmission Rate = DIVIDE ( [Readmissions], [Index Stays] )
Total Cost = SUM ( agg_readmission_monthly[total_cost] )
```

### Report and semantic model architecture

- `reporting/powerbi/report.pbip`: entry point.
- `report.Report/definition/`: PBIR pages, visual specifications, filters and interactions.
- `report.SemanticModel/definition/`: TMDL tables, measures, relationships, expressions and model settings.
- `reporting/healthcare-model.tmdl`: original model setup/reference script.
- `reporting/powerbi/measures.dax`: measure definitions/reference.
- `reporting/powerbi/healthcare-theme.json`: visual theme.
- `reporting/powerbi-data/`: portable synthetic snapshot and validation manifest.

The model uses shared dimensions, single-direction one-to-many relationships and separate FHIR identity space. The readmission aggregate is independent and all page-six visuals use that aggregate's payer, hospital, month and diagnosis fields. Monetary facts retain their correct business grain: encounter total cost and claim outstanding balances are distinct metrics and must not be added indiscriminately.

![Power BI semantic model and relationships](screenshots/powerbi-report/semantic-model-and-relationships.png)

### Stakeholder reporting pages

#### Executive Overview

Healthcare utilization, encounter and claim volumes, cost, care settings, payer distribution and geographic coverage.

![Executive Overview](screenshots/powerbi-report/1-executive-overview.png)

#### Clinical Analytics

Clinical utilization, inpatient activity, condition and procedure patterns and exploratory readmission candidates.

![Clinical Analytics](screenshots/powerbi-report/2-clinical-analysis.png)

#### Claims & Financial Analytics

Encounter spending, payer coverage, claims and outstanding balance analysis. Outstanding amounts are not paid claims.

![Claims and Financial Analytics](screenshots/powerbi-report/3-claims-and-financial-analytics.png)

#### Patient Demographics

Population and demographic distribution using the CSV patient dimension and encounter-aware measures where applicable.

![Patient Demographics](screenshots/powerbi-report/4-patient-demographics.png)

#### FHIR Analytics

FHIR patient and resource counts, resource types, coding and other resource-level distributions without double-counting CSV clinical events.

![FHIR Analytics](screenshots/powerbi-report/5-fhir-analytics.png)

#### Readmissions & Quality

The eligible inpatient cohort, 30-day rate by month and hospital, diagnosis-family rankings, index-stay cost and payer filtering.

![Readmissions and Quality](screenshots/powerbi-report/6-readmissions-and-quality.png)

Validate unfiltered cards against the reconciliation JSON, change the payer slicer, check every visual responds, and clear it to recover 853 index stays, 108 readmissions and 12.7%. Keep this separate from the exploratory candidate measure on clinical analytics. The screenshots show locally captured report pages; the PBIP supports local refresh, not a configured Power BI Service deployment.

## 12. Operational limits and security checklist

- **Compute availability:** the Databricks trial ended; if new runs are disabled, cloud execution cannot continue until authorized compute is available. Previously exported data can still be analyzed locally.
- **Synapse:** IaC includes the original workspace definition; final serving intentionally does not require Synapse or SQL Warehouse.
- **Cost:** local Power BI Desktop authoring does not require Azure compute, but storage retention/transactions, data transfer and cloud jobs may incur cost.
- **Monitoring:** a Log Analytics workspace and operational Delta audit tables exist. There is no demonstrated production alerting, scheduled Power BI refresh, or automated incident-response configuration.
- **Deployment:** Git versions ADF and Databricks source; deployment/publish and identity configuration are manual runbook steps. The course-kit CI workflow is not a root project CI/CD workflow.
- **Recovery:** no distributed multi-table atomic publish; consume Gold after successful validation. Avoid concurrent runs and preserve Delta retention.
- **Data security:** this project uses synthetic data. Real healthcare deployments would require restricted clinical access, credential hygiene, approved retention, formal privacy review, RLS where applicable and security auditing. Do not publish real patient-level data or raw extracts.
- **Public repository:** existing historical SQL sample credential, local machine-specific paths, Azure IDs, and cached PBIP assets should be reviewed before portfolio sharing. This documentation does not change or remove existing code, secrets, or Git history.
- **Legacy SQL control-table experiment:** [SQL/control-table.sql](../SQL/control-table.sql) creates a database, ingestion metadata table and SQL login. It is not used by the active master pipelines. Do not run the script verbatim: it includes a plaintext sample password and requires proper SQL database context and permissions. The actual runtime control mechanism uses Delta tables in ADLS.
- **Document evidence:** snapshots and manifest totals were taken from committed repository artifacts. This documentation was compiled against the source configuration and does not initiate a new deployment, cloud job, or Power BI refresh.

## 13. Complete file reference

### Notebook entry points

| File under notebook/ | How to run and what it does |
|---|---|
| [NB_Resolve_Datasets.ipynb](../notebook/NB_Resolve_Datasets.ipynb) | Silver job first task; expands sources to configured dataset tasks |
| [NB_silver_transformations.ipynb](../notebook/NB_silver_transformations.ipynb) | Nested Silver job task; reads one Bronze dataset, cleans, validates, deduplicates and MERGEs |
| [NB_Validate_Silver.ipynb](../notebook/NB_Validate_Silver.ipynb) | After successful ForEach; verifies processed Silver datasets, keys, relationships and audit counts |
| [NB_Register_Silver_Tables.ipynb](../notebook/NB_Register_Silver_Tables.ipynb) | After Silver validation; creates/validates external table registrations |
| [NB_gold_transformations.ipynb](../notebook/NB_gold_transformations.ipynb) | Gold job first task; build version-gated dimensions/facts/bridge |
| [NB_Validate_Gold.ipynb](../notebook/NB_Validate_Gold.ipynb) | Gold job final task; checkpoint, row, key and financial reconciliation |
| [NB_Reconcile_Pipeline.ipynb](../notebook/NB_Reconcile_Pipeline.ipynb) | Manual post-master notebook with actual date/batch ID and optional copy counts |
| [NB_Test_Incremental_Replay.ipynb](../notebook/NB_Test_Incremental_Replay.ipynb) | Manual capture/verify notebook for repeat-run consistency |
| [NB_Export_Gold_PowerBI.ipynb](../notebook/NB_Export_Gold_PowerBI.ipynb) | Optional manual snapshot exporter after Gold succeeds |

### Reusable transformation modules

These are imported by notebooks; they are **not** independent command-line entry points. All `__init__.py` files mark Python packages.

| File | Responsibility |
|---|---|
| [modules/config/dataset_config.py](../modules/config/dataset_config.py) | Source path, grain, business/dedup keys, types, DQ, privacy and normalization policy for 11 datasets |
| [modules/config/validation_config.py](../modules/config/validation_config.py) | Relationship and validation configuration |
| [modules/common/standardize_columns.py](../modules/common/standardize_columns.py) | Normalize incoming field names |
| [modules/common/datatype_conversions.py](../modules/common/datatype_conversions.py) | Typed casts and invalid-cast tracking |
| [modules/common/normalize_values.py](../modules/common/normalize_values.py) | Normalize configured categories, preserve keys and codes |
| [modules/common/privacy.py](../modules/common/privacy.py) | Reviewed schema checks, drop/mask sensitive fields and protect observational values |
| [modules/common/metadata.py](../modules/common/metadata.py) | Ingestion and processing lineage |
| [modules/common/data_quality.py](../modules/common/data_quality.py) | Annotate validity, quality counts and failed rules |
| [modules/common/quarantine.py](../modules/common/quarantine.py) | Persist rejected typed rows with attempt metadata |
| [modules/common/audit.py](../modules/common/audit.py) | Dataset attempt lifecycle, counts, stages and outcomes |
| [modules/common/processing_control.py](../modules/common/processing_control.py) | Partition status and completed-snapshot detection |
| [modules/common/unity_catalog.py](../modules/common/unity_catalog.py) | Validate identifiers/account, create schemas and register/verify external Delta tables |
| [modules/silver/bronze_reader.py](../modules/silver/bronze_reader.py) | Resolve dataset file(s) in the selected partition and dispatch reader |
| [modules/silver/fhir.py](../modules/silver/fhir.py) | Read JSON or Parquet-wrapped bundles and project resource-level fields |
| [modules/silver/dedup.py](../modules/silver/dedup.py) | Event fingerprints, payload comparison and business-key deduplication |
| [modules/silver/merge.py](../modules/silver/merge.py) | Reusable replay-aware Silver Delta upsert |
| [modules/silver/validation.py](../modules/silver/validation.py) | Resolve datasets and verify Silver quality/relationships |
| [modules/gold/models.py](../modules/gold/models.py) | Gold fact, dimension, bridge, key and candidate readmission projections |
| [modules/gold/incremental.py](../modules/gold/incremental.py) | Track Silver Delta versions, Gold checkpoint and merge synchronization |
| [modules/gold/validation.py](../modules/gold/validation.py) | Gold primary/foreign-key checks |
| [modules/testing/checks.py](../modules/testing/checks.py) | Reusable count and decimal comparisons |
| [modules/testing/reconciliation.py](../modules/testing/reconciliation.py) | End-to-end aggregate reconciliation and persisted test outcomes |
| [modules/testing/replay.py](../modules/testing/replay.py) | Capture/compare replay baselines |

### Test files

Run from repo root with `python -m unittest discover -s tests -p "<filename>"`.

| Test file | Coverage |
|---|---|
| [test_fhir_reader.py](../tests/test_fhir_reader.py) | ADF JSON branch contract and JSON/Parquet resource projection |
| [test_silver_quality.py](../tests/test_silver_quality.py) | Configuration and quality gates |
| [test_silver_privacy.py](../tests/test_silver_privacy.py) | Reviewed schemas and sensitive fields |
| [test_silver_validation.py](../tests/test_silver_validation.py) | Relationship config/gate topology; contains legacy path noted above |
| [test_gold_models.py](../tests/test_gold_models.py) | Keys, grains and model projections |
| [test_pipeline_reconciliation.py](../tests/test_pipeline_reconciliation.py) | Counts and decimal totals |
| [test_pipeline_delta_replay.py](../tests/test_pipeline_delta_replay.py) | Opt-in local temporary Delta replay integration |

### Documentation and additional references

- [Source dataset notes](data.md) and [source relationship diagram](schema.svg)
- [Silver operations](silver_operations.md), [privacy](silver_privacy.md) and [validation/catalog](silver_validation_and_catalog.md)
- [Gold design](gold_layer.md)
- [Testing and reconciliation](testing_and_reconciliation.md)
- [Local BI guide](../reporting/powerbi/README.md)
- [Historical Bicep setup notes](../notes/bicep.md)
- [Databricks CLI job commands](https://learn.microsoft.com/azure/databricks/dev-tools/cli/reference/jobs-commands)
- [Azure Storage Blob CLI](https://learn.microsoft.com/cli/azure/storage/blob)
- [Azure Data Factory pipeline run CLI](https://learn.microsoft.com/cli/azure/datafactory/pipeline-run)

The implementation guide and architecture diagram describe the final project. Some earlier notes and the root README describe intermediate project stages; where they disagree, use the current source files and exported job configuration rather than the historical examples.
