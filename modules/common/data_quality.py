from pyspark.sql import functions as F


def check_empty_dataframe(df):
    """
    Checks whether the DataFrame contains records.
    """
    if df.limit(1).count() == 0:
        raise ValueError("DataFrame is empty")

    return True


def check_nulls(df, columns):
    """
    Returns null counts for specified columns.
    """

    expressions = [
        F.count(
            F.when(
                F.col(column).isNull(),
                1
            )
        ).alias(column)
        for column in columns
        if column in df.columns
    ]

    return df.select(expressions)


def check_duplicates(df, columns):
    """
    Identifies duplicate records based on specified columns.
    """

    return (
        df.groupBy(columns)
          .count()
          .filter(F.col("count") > 1)
    )


def check_conversion_failures(
    df,
    original_column,
    converted_column
):
    """
    Identifies values that failed type conversion.
    Assumes the original column was preserved.
    """

    return df.filter(
        F.col(original_column).isNotNull()
        & F.col(converted_column).isNull()
    )


def data_quality_summary(df):
    """
    Returns basic dataset statistics.
    """

    return df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct(*df.columns).alias("distinct_rows")
    )

# Operational validation: annotate failed rows before deduplication or MERGE.
from pyspark.sql import Window
from modules.silver.dedup import payload_hash


DQ_COLUMNS = ["_dq_cast_errors", "_dq_failed_rules", "_dq_warning_rules",
              "_dq_source_hash"]


def _empty_rules():
    return F.array().cast("array<string>")


def _rule_array(rules):
    if not rules:
        return _empty_rules()
    return F.filter(F.array(*[
        F.when(~F.coalesce(predicate, F.lit(False)), F.lit(name))
        for name, predicate in rules
    ]), lambda x: x.isNotNull())


def annotate_quality(df, config, order_cols=()):
    """Attach row-level errors/warnings and flag ambiguous duplicate keys.

    Identical repeats are not DQ errors; the existing dedup module removes them.
    Conflicting latest versions quarantine the entire affected key.
    """
    quality = config.get("quality", {})
    keys = config["business_key"]
    required = list(dict.fromkeys(keys + quality.get("required", [])))
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise ValueError(f"Required columns missing: {missing}")
    rules = [(f"required:{c}", F.col(c).isNotNull() &
              (F.trim(F.col(c).cast("string")) != "")) for c in required]
    rules += [(f"rule:{name}", F.expr(expr)) for name, expr in quality.get("rules", {}).items()]
    warnings = [(f"warning:{name}", F.expr(expr)) for name, expr in quality.get("warnings", {}).items()]
    cast_errors = F.col("_dq_cast_errors") if "_dq_cast_errors" in df.columns else _empty_rules()
    tagged = (df.withColumn("_dq_failed_rules", F.concat(cast_errors, _rule_array(rules)))
                .withColumn("_dq_warning_rules", _rule_array(warnings)))
    invalid = tagged.filter(F.size("_dq_failed_rules") > 0)
    clean = tagged.filter(F.size("_dq_failed_rules") == 0)
    candidates = clean.withColumn("_candidate_hash", payload_hash(clean.drop(*DQ_COLUMNS)))
    if order_cols:
        window = Window.partitionBy(*keys).orderBy(
            *[F.col(c).desc_nulls_last() for c in order_cols])
        candidates = (candidates.withColumn("_candidate_rank", F.dense_rank().over(window))
                      .filter(F.col("_candidate_rank") == 1))
    conflicts = (candidates.groupBy(*keys).agg(F.countDistinct("_candidate_hash").alias("_versions"))
                 .filter(F.col("_versions") > 1).select(*keys)
                 .withColumn("_conflict", F.lit(True)))
    clean = (clean.join(conflicts, keys, "left")
             .withColumn("_dq_failed_rules", F.when(F.col("_conflict"),
                         F.array(F.lit("conflicting_business_key"))).otherwise(F.col("_dq_failed_rules")))
             .drop("_conflict"))
    return invalid.unionByName(clean)


def quality_metrics(tagged):
    failed = F.size("_dq_failed_rules") > 0
    warned = F.size("_dq_warning_rules") > 0
    row = tagged.agg(F.count("*").alias("input_rows"),
                     F.count(F.when(failed, 1)).alias("rejected_rows"),
                     F.count(F.when(warned, 1)).alias("warning_rows")).first()
    counts = row.asDict()
    counts["valid_rows"] = counts["input_rows"] - counts["rejected_rows"]
    rule_counts = (tagged.select(F.explode(F.concat("_dq_failed_rules", "_dq_warning_rules")).alias("rule"))
                   .groupBy("rule").count().collect())
    counts["rule_counts"] = {r["rule"]: r["count"] for r in rule_counts}
    return counts


def valid_records(tagged):
    return tagged.filter(F.size("_dq_failed_rules") == 0).drop(*DQ_COLUMNS)


def rejected_records(tagged):
    return tagged.filter(F.size("_dq_failed_rules") > 0)
