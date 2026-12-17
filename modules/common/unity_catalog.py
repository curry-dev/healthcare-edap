"""Register existing Delta data without replacing or relocating tables."""
import re
from delta.tables import DeltaTable


def identifier(name):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError("Catalog/schema/table names must be simple SQL identifiers")
    return "`" + name + "`"


def validate_storage_account(name):
    if not re.fullmatch(r"[a-z0-9]{3,24}", name):
        raise ValueError("Invalid ADLS storage account name")
    return name


def create_schemas(spark, catalog):
    catalog = identifier(catalog)
    # Catalog is provisioned by an administrator; do not choose a managed root automatically.
    for name in ("silver", "ops"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{identifier(name)}")


def register_delta(spark, catalog, schema, table, path):
    name = ".".join(identifier(n) for n in (catalog, schema, table))
    if not DeltaTable.isDeltaTable(spark, path):
        raise ValueError(f"Existing Delta data required for {name}")
    escaped = path.replace("'", "''")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA LOCATION '{escaped}'")
    detail = spark.sql(f"DESCRIBE DETAIL {name}").first().asDict()
    if (detail["format"].lower() != "delta" or
            detail["location"].rstrip("/") != path.rstrip("/")):
        raise ValueError(f"Existing table {name} has an unexpected format or location")
    extended = spark.sql(f"DESCRIBE TABLE EXTENDED {name}").collect()
    table_type = next((r["data_type"] for r in extended if r["col_name"].strip() == "Type"), "")
    if table_type.upper() != "EXTERNAL":
        raise ValueError(f"{name} is not an external table")
    return name
