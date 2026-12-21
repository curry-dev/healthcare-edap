# Local Power BI reporting (no SQL warehouse)

This final reporting step intentionally uses a static, locally imported snapshot.
No Synapse, SQL warehouse, or new scheduled compute is needed for reporting.
A one-time export notebook run may incur Databricks compute and ADLS transaction
costs. ADLS storage/downloads can also incur costs; local report creation itself
requires no Azure compute. Do not schedule refreshes or publish the patient-level
snapshot publicly. This assumes the approved synthetic healthcare demo dataset.

## Export and download

1. Pull master into your Databricks Git folder and open
   `notebook/NB_Export_Gold_PowerBI.ipynb`.
2. Choose serverless notebook compute, confirm your Gold job succeeded and no
   pipeline is running, then Run All once. Keep default widget values:
   - catalog: `dbw_devankshi_hdp_7405611436900304`
   - storage_account: `adlsdevankshihdp`
3. Copy the printed **Export ID** after EXPORT COMPLETE. The notebook writes
   14 standalone Parquet files and a completion manifest under an isolated
   `gold/_powerbi/<export_id>/` prefix; it never changes Gold Delta tables,
   pipelines or control tables. If the export fails, use a new successful export
   ID rather than downloading the partial folder.
4. From the cloned repository in Windows PowerShell (logged into Azure CLI):
   ```powershell
   .\reporting\powerbi\download_snapshot.ps1 -ExportId "YOUR_EXPORT_ID"
   ```
   The script downloads using your organizational identity with no account keys,
   checks the completion manifest, and creates named Parquet files in
   `$HOME\healthcare-powerbi-data\<export_id>\data`. Keep them outside Git.
   Access to Gold still requires organizational authorization and appropriate
   Storage Blob Data Reader or ACL permissions. For a manual download, use
   Storage Explorer, select the matching `gold/_powerbi/<export_id>` folder and
   rename each model's single part Parquet file to its model name.

## Import into Power BI Desktop

Power BI Desktop is free for local authoring. No service subscription is needed
to save the local .pbix. Launch Desktop and select Get Data > Parquet. Choose
the downloaded file for each model. Keep the query/table named exactly like the
file stem (e.g., fact_encounter). Alternatively define a text parameter
`ExportFolder` pointing to the data directory and create a blank query for each
table, using Advanced Editor with:

```powerquery
let
    Source = Parquet.Document(File.Contents(ExportFolder & "\fact_encounter.parquet"))
in
    Source
```

Repeat the query with each of the 14 model names. Check date columns are Date,
keys and codes are Text, monetary columns are Fixed Decimal Number where the
precision permits, and readmission_30d_candidate is True/False.
Compare imported row counts with the manifest before designing visuals.
Disable auto date/time for this file and mark dim_date as the date table using
date_key. Keep historical date range intact.

## Relationships

Turn off automatic relationship creation or review all auto-created relationships.
All relationships below use the dimension's unique key on the one side, fact's
foreign key on the many side, and **single-direction dimension-to-fact** filtering.
Do not join facts directly or join FHIR and CSV identity spaces.

| One-side | Many-side | Active |
|---|---|---|
| dim_patient.patient_key | fact_encounter.patient_key | Yes |
| dim_patient.patient_key | fact_claim.patient_key | Yes |
| dim_patient.patient_key | fact_condition.patient_key | Yes |
| dim_patient.patient_key | fact_procedure.patient_key | Yes |
| dim_patient.patient_key | fact_medication.patient_key | Yes |
| dim_patient.patient_key | fact_observation.patient_key | Yes |
| dim_provider.provider_key | fact_encounter.provider_key | Yes |
| dim_provider.provider_key | fact_claim.provider_key | Yes |
| dim_organization.organization_key | fact_encounter.organization_key | Yes |
| dim_payer.payer_key | fact_encounter.payer_key | Yes |
| dim_payer.payer_key | fact_claim.primary_payer_key | Yes |
| dim_payer.payer_key | fact_claim.secondary_payer_key | No |
| dim_payer.payer_key | fact_medication.payer_key | Yes |
| dim_date.date_key | fact_encounter.event_date | Yes |
| dim_date.date_key | fact_claim.event_date | Yes |
| dim_date.date_key | fact_condition.event_date | Yes |
| dim_date.date_key | fact_procedure.event_date | Yes |
| dim_date.date_key | fact_medication.event_date | Yes |
| dim_date.date_key | fact_observation.event_date | Yes |
| dim_date.date_key | fact_fhir_resource.event_date | Yes |
| dim_fhir_patient.patient_key | fact_fhir_resource.patient_key | Yes |
| fact_fhir_resource.resource_key | bridge_fhir_code.resource_key | Yes |

Ignore encounter_key on clinical facts for model relationships: direct fact-to-fact
joins alongside shared dimensions would create ambiguous filter paths. Do not
activate dim_organization-to-dim_provider while both independently filter
fact_encounter. Secondary payer uses an inactive relationship; use USERELATIONSHIP
for a separately named secondary-payer visual if needed. A separate date role
could be added for discharge; event dates are active.

Hide technical keys from report view after creating relationships. Maintain the
FHIR bridge in the model, but avoid counting resource rows by bridge codes
without a dedicated measure; one resource can have multiple codes.

## DAX and visual layout

Import the theme via View > Browse for themes and select `healthcare-theme.json`.
Create the measures listed in `measures.dax` individually using New measure.
Currency should match source documentation (USD for this demo). Do not sum
encounter claim cost with claim outstanding balances; they represent different
grains and concepts.

Use a consistent 16:9 layout. Date slicers on clinical/financial pages use
dim_date[event year/month]; constrain to actual event years so unused calendar
years do not clutter the report.

### Page 1 — Executive overview
- KPI cards: Patients with Encounters, Total Encounters, Total Claims,
  Encounter Claim Cost, Encounter Coverage Share.
- Monthly encounters and claims trend: dim_date.year_month vs separate measures.
- Encounter class mix: bar chart by fact_encounter.encounterclass.
- Total claim cost by payer: dim_payer.name vs Encounter Claim Cost.
- Slicers: date, gender, state (patient dimension), payer where appropriate.
  A payer slicer won't filter the standalone patient dimension; patient KPI uses
  the encounter fact so it reflects current filters.

### Page 2 — Clinical & readmissions
- KPI cards: Inpatient Encounters, Readmission Candidates, Readmission Candidate
  Share, Average Encounter Duration Hours.
- Monthly readmission candidates and inpatient volume (separate series).
- Condition code frequencies and procedure code frequencies (top 10, by records).
- Encounters by provider speciality.
- Label the readmission candidate metric clearly: prior inpatient discharge
  within 30 days; exploratory, not a formal risk-adjusted readmission rate.

### Page 3 — Financial
- Cards: Encounter Claim Cost, Encounter Payer Coverage, Encounter Uncovered Cost,
  Primary Outstanding and Secondary Outstanding.
- Monthly encounter costs and coverage.
- Encounter cost by organization.
- Claim status breakdown by status1; outstanding balance by primary payer.
- Medication and procedure cost summaries; report these separately from encounter totals.

### Page 4 — Patient demographics
- Cards: total patients in dim_patient and patients with encounters.
- Bar charts by gender, race, ethnicity and state.
- Birth-year bands as a privacy-conscious demographic breakdown. If age bands are
  needed, choose an explicit reference year and label them approximate age at that
  year (not age at encounter).
- Patient stock totals are not sliced by event date; use Patients with Encounters
  for period-specific demographics. Keep FHIR counts in separately labelled visuals.

## Validate and finish

- Compare each table's imported COUNTROWS with completion manifest.
- Spot check decimal totals against existing Gold reconciliation metrics.
- Verify all dimension keys are unique and filter direction is correct.
- Ensure expected relationship warnings do not become many-to-many joins.
- Save the PBIX locally, e.g. `Healthcare Analytics.pbix`.
- Do not commit Parquet, cached Power BI model files, PBIX, or sensitive report
  extracts to a public Git repository. Use aggregate-only screenshots and a
  description of the data source for the portfolio.
- Static snapshot: no automatic refresh. Re-export and point the Power Query
  parameter at a new snapshot to refresh when necessary.

## Readmissions & Quality (page 6)

The sixth PBIP report page uses the handbook's separate quality cohort, not
`fact_encounter.readmission_30d_candidate`. The five existing pages retain the
original exploratory metrics. The imported aggregate is
`reporting/powerbi-data/agg_readmission_monthly.csv`; if ExportFolder points
elsewhere, copy this CSV there alongside the 14 existing Parquet exports.
No new relationship is required: all page visuals and the payer slicer use
this single aggregate table. The original Parquet completion manifest is unchanged.

To rebuild from the supplied **synthetic** landing pack, run from repo root:

```powershell
python .\reporting\build_readmissions.py "PATH_TO_HDP-Data-Pack.zip" --verify-handbook
````

This creates a local Gold-style `fact_inpatient_stay.csv` under
`reporting/readmissions/` and the de-identified monthly CSV used by Power BI.
The source is the landing pack, not reconstructed Gold fields: the original
Gold fact does not retain the full timestamp, death-date and diagnosis-description
inputs needed for the handbook calculation. The script does not change cloud
Gold tables, ADF pipelines, or Databricks jobs. No cloud compute is required.
Only use the committed patient-key/encounter-level fixture for synthetic data;
production BI should expose the aggregate and not publish the stay-level extract.

Expected unfiltered results (see `reporting/readmissions/reconciliation.json`):
866 completed inpatient stays, 13 excluded from the index cohort, 853 index
stays, 108 readmissions, 12.7% displayed rate, and $15,969,493.62 total index-stay
cost. Coronary disease ranks highest (33 / 119 = 27.7%). The rate is computed
from summed counts, never by averaging the per-row rate. The rule uses calendar
days 0–30 to the next inpatient admission and excludes index stays with a death
date on or before discharge, matching the handbook's simplified methodology.
It is not a formal CMS quality measure.

Close Desktop before pulling, reopen `reporting/powerbi/report.pbip`, and refresh
in Desktop. Check the new page's headline cards and select a payer to verify all
charts, table, and cards filter. Clear the slicer to return to the reconciled totals.

## Stakeholder report design: Midnight & Amber

The PBIP uses a custom navy/slate theme with turquoise, amber and tangerine
accents. It uses Nunito where available; install the Nunito font on Windows
if Power BI falls back to its default font. Report pages deliberately omit
training/assignment footnotes; metric definitions and data provenance remain
in this documentation and the Gold-layer docs. The source dataset is synthetic.

The report registers the certified AppSource edition of Deneb using its public
visual GUID. Thirteen compact category charts use Vega-Lite rounded-end bars.
Deneb is obtained by Power BI from AppSource; if blocked by tenant policy or
unavailable, enable the certified visual through **Get more visuals** in Desktop
and reopen the project. See https://deneb.guide/docs/pbir-guide for the integration.
The high-cardinality diagnosis code, procedure code, organization and coding
system charts, as well as the birth-year column chart, remain native to retain
scrolling and avoid truncating categories. Visual interactions into Deneb are
explicit data filters; selections are enabled with a dimming cue for unmatched
rows. No model calculations or source files are changed by this theme.

After opening the PBIP in Desktop, validate that each Deneb chart renders and that
payer selection on Readmissions & Quality updates all page visuals (clear it to
recover 853 index stays and 12.7% readmission rate). Click a rounded bar to test
cross-filtering, and check that the Nunito font is available. The Vega-Lite and
PBIR definitions have been checked statically, not rendered inside Desktop.
