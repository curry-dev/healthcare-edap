# Healthcare EDAP documentation

This directory documents the completed Azure healthcare analytics platform and the local Power BI serving layer.

![Architecture overview](architecture.svg)

## Start here

**[Implementation and operations guide](implementation-guide.md)** — end-to-end architecture, Azure/Bicep deployment, ADLS, ADF, Databricks, Unity Catalog, Silver/Gold transformation logic, incremental processing, testing, recovery, Power BI, command examples and a file-by-file reference. All 42 committed screenshots are embedded in context.

## Detailed technical references

| Reference | Scope |
|---|---|
| [Source data](data.md) | Historical source domain and relationship notes |
| [Source relationship diagram](schema.svg) | Original data relationships |
| [Silver operations](silver_operations.md) | Audit, quality, quarantine and processing control |
| [Silver privacy](silver_privacy.md) | Sensitive-field and schema policies |
| [Silver validation and catalog](silver_validation_and_catalog.md) | Quality gate and external tables |
| [Gold modeling](gold_layer.md) | Model grains and incremental design |
| [Testing and reconciliation](testing_and_reconciliation.md) | Reconciliation and replay scenarios |
| [Power BI implementation](../reporting/powerbi/README.md) | Export, import model and styling |
| [Screenshot archive](screenshots/) | Azure, Bicep, ADLS, Data Factory, Databricks and BI evidence |

Earlier design notes may refer to the original Synapse plan, old folder paths or incomplete setup. The implementation guide uses the current repository files and actual exported job settings. Synapse is not part of the final reporting runtime.

The documentation contains command examples; no cloud resources are deployed or started by reading it. Use a reviewed target environment and cost/permission checks before execution.
