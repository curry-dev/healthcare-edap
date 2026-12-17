"""Minimize identifiers in restricted Silver and quarantine (not de-identification)."""
from pyspark.sql import functions as F

INGESTION_COLUMNS = {"updated_at", "_source_file", "ingest_date"}


def validate_privacy_schema(df, config):
    """Fail closed before event fingerprints or downstream writes on schema drift."""
    allowed = set(config["privacy"]["reviewed_columns"]) | INGESTION_COLUMNS
    unexpected = sorted(set(df.columns) - allowed)
    if unexpected:
        # Metadata can itself be sensitive, so do not print unexpected column names.
        raise ValueError(f"{len(unexpected)} unreviewed source columns; review privacy configuration")


def _null_value(df, name):
    return F.lit(None).cast(df.schema[name].dataType)


def minimize_sensitive_fields(df, config):
    """Drop identifiers and redact values before validation, quarantine and writes."""
    policy = config["privacy"]
    if config.get("drop_columns"):
        df = df.drop(*config["drop_columns"])
    for name in policy.get("null_columns", []):
        if name in df.columns:
            df = df.withColumn(name, _null_value(df, name))

    protected = policy.get("protected_observation_codes", [])
    if "reviewed_text_observation_codes" in policy:
        # Keep numeric measurements and reviewed Synthea categorical codes only.
        code = F.trim(F.col("code").cast("string"))
        kind = F.lower(F.trim(F.col("type")))
        numeric = F.coalesce((kind == "numeric") &
                             F.expr("try_cast(value AS DOUBLE) IS NOT NULL"), F.lit(False))
        approved_text = F.coalesce(
            (kind == "text") & code.isin(*policy["reviewed_text_observation_codes"]),
            F.lit(False))
        blocked = (~(numeric | approved_text)) | F.coalesce(code.isin(*protected), F.lit(False))
        df = df.withColumn("value", F.when(blocked, _null_value(df, "value"))
                           .otherwise(F.col("value")))
    elif protected and "resource_type" in df.columns:
        # FHIR projection excludes valueString, names, identifiers, raw narrative and
        # attachments. Also redact coded/quantity values for protected Observation
        # codes, including matching component codes.
        def protected_coding(codings):
            return F.coalesce(F.exists(codings, lambda c: c["code"].isin(*protected)), F.lit(False))
        top = protected_coding(F.col("codings"))
        components = F.coalesce(F.exists(F.col("observation_components"),
                           lambda c: protected_coding(c["code"]["coding"])), F.lit(False))
        blocked = (F.col("resource_type") == "Observation") & (top | components)
        for name in ("value_quantity", "value_codes", "observation_components"):
            df = df.withColumn(name, F.when(blocked, _null_value(df, name)).otherwise(F.col(name)))
    return df
