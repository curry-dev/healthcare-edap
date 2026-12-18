
from pathlib import Path
import csv
import duckdb

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "gold-delta"
TARGET = ROOT / "powerbi-data"

TABLES = [
    "dim_date",
    "dim_patient",
    "dim_provider",
    "dim_organization",
    "dim_payer",
    "dim_fhir_patient",
    "fact_encounter",
    "fact_claim",
    "fact_condition",
    "fact_procedure",
    "fact_medication",
    "fact_observation",
    "fact_fhir_resource",
    "bridge_fhir_code",
]

# Accommodate a nested container folder.
if (SOURCE / "gold" / "dim_patient").is_dir():
    SOURCE = SOURCE / "gold"

for table in TABLES:
    if not (SOURCE / table / "_delta_log").is_dir():
        raise FileNotFoundError(
            f"Missing Delta transaction log: {SOURCE / table}"
        )

TARGET.mkdir(exist_ok=False)

con = duckdb.connect()
con.execute("INSTALL delta")
con.execute("LOAD delta")

results = []

for table in TABLES:
    source_path = (SOURCE / table).resolve().as_uri()
    output_path = TARGET / f"{table}.parquet"

    relation = con.sql(
        "SELECT * FROM delta_scan(?)",
        params=[source_path]
    )

    expected = relation.count("*").fetchone()[0]
    relation.write_parquet(str(output_path))

    actual = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)",
        [str(output_path)]
    ).fetchone()[0]

    if expected != actual:
        raise ValueError(f"Row count mismatch: {table}")

    results.append([table, expected, actual])
    print(f"Exported {table}: {actual:,} rows")

with (TARGET / "manifest.csv").open(
    "w", newline="", encoding="utf-8"
) as file:
    writer = csv.writer(file)
    writer.writerow(["table", "delta_rows", "parquet_rows"])
    writer.writerows(results)

con.close()

print("\nEXPORT COMPLETE")
print(f"Output folder: {TARGET}")
