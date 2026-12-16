# Healthcare Enterprise Data & Analytics Platform (EDAP)

![Azure](https://img.shields.io/badge/Microsoft-Azure-0078D4?logo=microsoftazure&logoColor=white) ![Bicep](https://img.shields.io/badge/Infrastructure-Bicep-2563eb) ![ADF](https://img.shields.io/badge/Ingestion-Azure_Data_Factory-0078D4) ![Databricks](https://img.shields.io/badge/Processing-Databricks-FF3621?logo=databricks&logoColor=white) ![Status](https://img.shields.io/badge/Status-In_Progress-informational)

An Azure healthcare data platform project built around synthetic EHR, claims and reference datasets. I am developing the infrastructure and ingestion layers for an analytics use case: **understanding 30-day inpatient readmissions and the associated clinical and financial factors**.

The repository currently contains Azure infrastructure-as-code, data-source documentation, an ingestion control-table script and implementation notes. The complete Databricks transformation and reporting pipeline is **not yet committed** to this repository.

## Business problem

The case study models a fictional healthcare network, **Contoso Health**, operating five hospitals. The goal is to support analysis of:

- The share of eligible inpatient discharges followed by another inpatient admission within 30 days.
- Hospital-level readmission rates.
- Diagnoses and chronic conditions associated with readmissions.
- Claims costs and insurance-payer attribution.
- Risk patterns across patient age groups and condition history.

A starting metric definition is:

\[
\text{30-day readmission rate (\%)} = 100 \times \frac{\text{eligible discharges followed by readmission}}{\text{eligible discharges}}
\]

Eligibility, planned admissions, transfer handling and encounter deduplication require explicit business rules before treating this as a clinical quality measure.

## Architecture

```mermaid
flowchart TD
    S["Synthetic healthcare sources<br/>EHR CSV · FHIR JSON · claims · reference"] --> L["ADLS Gen2 landing"]
    L --> A["Azure Data Factory ingestion"]
    A --> B["ADLS Gen2 Bronze"]
    B -. "transformation design / ongoing" .-> D["Azure Databricks · PySpark / Delta"]
    D -.-> SI["Silver standardized datasets"]
    SI -.-> G["Gold readmission analytics"]
    G -.-> Q["Synapse SQL / reporting"]
    KV["Azure Key Vault"] -. "secrets and access" .-> A
    IaC["Azure Bicep modules"] --> L
    IaC --> A
    IaC --> KV
    IaC --> D
    IaC --> Q
```

**Solid arrows** represent the ingestion path documented in the project; **dashed arrows** represent the transformation and analytics layers under development. The diagram is an architecture view, not a claim of a fully validated end-to-end deployment.

## Data sources

| Domain | Data | Purpose |
| --- | --- | --- |
| EHR (CSV) | Patients, encounters, conditions, observations, medications, procedures | Demographics, admissions, conditions and care history |
| EHR (FHIR) | JSON bundles | Structured healthcare resource records |
| Claims | Claims | Financial and billing context linked to encounters |
| Reference | Organizations, providers, payers | Hospital, practitioner and insurer dimensions |

The key analysis grain is an **inpatient discharge**. A patient can have many encounters, and encounters may relate to multiple claims. See [`docs/data.md`](docs/data.md) for the source-level interpretation and relationships.

Patient data requires special treatment even in a synthetic-data environment. I intend to minimize direct identifiers in analytics layers and enforce access according to the purpose of each dataset.

## What is in the repository

| Component | Current files | Scope |
| --- | --- | --- |
| Azure provisioning | `infra/main.bicep`, `infra/modules/*.bicep`, `infra/main.bicepparam` | Modular Bicep definitions for storage, ADF, Databricks, Synapse, Key Vault and monitoring |
| Ingestion metadata | `SQL/control-table.sql` | Source folders and last-successful-modified timestamps |
| Data documentation | `docs/data.md`, `docs/schema.svg` | Domain interpretation and data relationships |
| Transformation design | `docs/databricks.md` | Planned common modules and Bronze-to-Silver / Silver-to-Gold notebook layout |
| Setup and progress | `notes/bicep.md`, `notes/labs.md`, `notes/resources.png` | Azure deployment and service-configuration notes |
| Business requirements | `BRD/` | Readmission problem definition and supporting diagrams |

## Infrastructure as code

The Bicep entry point is [`infra/main.bicep`](infra/main.bicep), organized into modules for:

- ADLS Gen2 storage
- Azure Data Factory
- Azure Key Vault
- Azure Databricks workspace
- Azure Synapse workspace
- Log Analytics monitoring

Parameters separate the environment and Azure resource names from the shared resource definitions. The Synapse SQL administrator password is declared as a secure parameter and supplied through an environment-variable reference in the `.bicepparam` file.

### Deployment outline

```powershell
az login
az account set --subscription "<subscription-id>"
az bicep build --file infra/main.bicep
az deployment group validate --resource-group "<resource-group>" --parameters infra/main.bicepparam
az deployment group what-if --resource-group "<resource-group>" --parameters infra/main.bicepparam
az deployment group create --resource-group "<resource-group>" --parameters infra/main.bicepparam
```

Update the environment-specific values first. This is an outline; resource providers, role assignments, existing resource names and Azure permissions must be checked in the target subscription.

## Data engineering design

My target data flow uses a medallion structure:

1. **Landing / Bronze:** retain source files for replayability and source traceability; record ingestion metadata.
2. **Silver:** standardize column names and data types, validate keys and required values, deduplicate, minimize sensitive fields and apply incremental merges where suitable.
3. **Gold:** join eligible encounter, diagnosis, patient, organization, payer and claims records to derive readmission and financial metrics.

The modular Databricks code layout in [`docs/databricks.md`](docs/databricks.md) is **a design outline**, not a committed implementation of those modules. The control-table SQL exists, but production-grade watermark advancement, recovery and validation are still work to complete and verify.

## Repository structure

```text
healthcare-edap/
├── README.md
├── BRD/
├── SQL/
│   └── control-table.sql
├── docs/
│   ├── data.md
│   ├── databricks.md
│   ├── resources.md
│   └── schema.svg
├── infra/
│   ├── main.bicep
│   ├── main.bicepparam
│   └── modules/
│       ├── storage.bicep
│       ├── datafactory.bicep
│       ├── databricks.bicep
│       ├── synapse.bicep
│       ├── keyvault.bicep
│       └── monitoring.bicep
└── notes/
    ├── bicep.md
    └── labs.md
```

## Current status and next steps

The repository demonstrates Azure resource provisioning and the early data-ingestion design. My next milestones are to commit parameterized ADF pipelines, reusable Databricks transformation modules, DQ and reconciliation checks, and a validated SQL analytics layer for readmission KPIs.

> **Security before publishing:** `SQL/control-table.sql` currently contains a hardcoded SQL login password, and `notes/labs.md` contains an Azure resource ID and account-specific setup details. Replace the password with a secure provisioning mechanism and review the repository history, screenshots and resource configuration before switching this repository from private to public. A README change alone does not remove previously committed secrets.

## Skills demonstrated

**Azure · Bicep · ADLS Gen2 · Azure Data Factory · Azure Databricks · Azure Synapse · Key Vault · IaC · healthcare data modeling · incremental ingestion design · data governance**
