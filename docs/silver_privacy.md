# Silver privacy and final transformation review

Based on the provided synthetic HDP CSVs, FHIR bundles and course guide. The
guide treats Bronze and Silver as restricted clinical data, not anonymized
datasets. Silver retains patient/encounter IDs, exact clinical event dates,
birth/death dates, county/state, clinical and financial measures needed for
readmission and utilization analytics. Gold should expose curated aggregates
and appropriately designed patient keys, not claim formal de-identification.

## Implemented

- Existing direct patient identifier drops: names, SSN, driving/passport IDs,
  street address, ZIP, coordinates, birthplace.
- Mask patient city, FIPS, marital status and household income by writing
  typed NULLs; mask provider street address, ZIP and coordinates. Keeping
  these nullable columns preserves the existing Delta schema. Provider and
  organization names and corporate reference data remain for legitimate joins.
- 10,582 Observation rows have the address code 56799-0. Redact the value for
  this code, procedure narrative, medication management note, symptom narrative
  and household income codes. Keep numeric measurements and reviewed synthetic
  categorical code responses; mask unreviewed textual values and invalid
  numeric text. This is code-based minimization, not a general free-text DLP
  classifier, and reviewed categories can still contain sensitive information.
- FHIR projection already excludes raw resource text, names, identifier arrays,
  addresses and attachments; redact coded and quantity values (including
  components) for the protected Observation codes.
- Reject an unreviewed source column before Silver or quarantine writes. New
  schema columns need a privacy review/configuration change.
- Normalize gender labels across CSV and FHIR, encounter class, observation
  category/type and FHIR status. Clinical codes and identifiers are unchanged.
- Separate notebook cells for privacy, categorical standardization and casting.
  Redaction precedes DQ, quarantine, change-detection hash and writes. Existing
  ID-less event fingerprints are calculated on the original reviewed source
  payload solely for stable replay compatibility; these unkeyed hashes are not
  anonymization and should be restricted. The DQ lineage fingerprint is based
  on the redacted payload.

## Existing data

This commit is code only. Previously committed Silver and quarantine rows, Delta
history and Bronze remain unchanged until you take operational action. Run
the impacted sources (ehr_csv, reference, ehr_fhir) with skip_completed=false
for their ingested dates, especially the latest snapshot for each existing key.
Existing table schemas and keys should be maintained; no automatic destructive
migration. Older rows not covered by incoming snapshots may require a separate
controlled remediation. Prior quarantine attempts and Delta historical versions
also require review, access restriction and retention-aware cleanup; do not
disable safety retention or blindly delete tables. Future Gold must not expose
old unredacted data.

## Check after a replay

For current Silver observations, check only counts (do not display raw values):

```python
silver = "abfss://silver@adlsdevankshihdp.dfs.core.windows.net"
from modules.config.dataset_config import protected_observation_codes
from pyspark.sql import functions as F
o = spark.read.format("delta").load(f"{silver}/observations")
assert o.filter(F.col("code").isin(*protected_observation_codes) &
                F.col("value").isNotNull()).count() == 0
p = spark.read.format("delta").load(f"{silver}/patients")
assert not set(["ssn", "drivers", "passport", "first", "last", "address"]) & set(p.columns)
assert p.filter("city IS NOT NULL OR fips IS NOT NULL OR income IS NOT NULL OR marital IS NOT NULL").count() == 0
```

## Remaining work before Gold/production

- Execute runtime integration tests and reconcile source/valid/rejected/duplicate
  counts and Delta outputs; test rerun and repair semantics.
- Run cross-dataset foreign-key validation after all Silver iterations finish
  against consistent snapshots (not inside independent concurrent tasks).
- Register external Silver tables or use explicit Delta paths in Gold. Configure
  Unity Catalog and storage RBAC, restrictive access to Bronze/Silver/quarantine,
  appropriate audit retention and monitoring. Any real PHI needs a separate
  approved privacy/security design, DLP checks and formal de-identification review.
- Configure alerts, retention, workload performance and schema-change process.
- Gold: readmission facts/dimensions, pseudonymous patient keys with approved
  governance, aggregate reporting and small-cell privacy considerations.
