"""Shared path resolution for the transform and independent key reconciliation."""
from pathlib import Path
from modules.silver.fhir import read_fhir_bundles


def resolve_bronze_path(dbutils, bronze_base, source, ingest_date, dataset_name, config):
    partition = f"{bronze_base.rstrip('/')}/{source}/ingest_date={ingest_date}/"
    if config.get("format") == "fhir_bundle":
        return partition
    original = Path(config["source_path"]).name
    stem = Path(original).stem
    expected = {original, f"{stem}.parquet", f"{stem}.snappy.parquet",
                f"{original}.parquet", f"{original}.snappy.parquet"}
    matches = [f.path for f in dbutils.fs.ls(partition) if not f.isDir() and f.name in expected]
    if len(matches) != 1:
        raise ValueError(f"Expected exactly one Bronze file for {dataset_name}; found {len(matches)}")
    return matches[0]


def read_bronze(spark, path, config):
    if config.get("format") == "fhir_bundle":
        return read_fhir_bundles(spark, path)
    return spark.read.format("parquet").load(path)
