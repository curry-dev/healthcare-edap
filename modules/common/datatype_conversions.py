from pyspark.sql import functions as F


def apply_data_types(df, config, track_failures=False):
    """Convert configured types; optionally retain rule labels for rejected casts.

    Empty strings represent missing optional values. Required-field rules decide
    whether such values are allowed. Raw failed values stay in Bronze.
    """
    types = {
        "date_columns": "DATE",
        "timestamp_columns": "TIMESTAMP",
        "decimal_columns": "DECIMAL(18,2)",
        "double_columns": "DOUBLE",
        "integer_columns": "BIGINT",
    }
    if track_failures:
        df = df.withColumn("_dq_cast_errors", F.array().cast("array<string>"))
    for group, dtype in types.items():
        for name in config.get(group, []):
            if name not in df.columns:
                continue
            quoted = "`" + name.replace("`", "``") + "`"
            converted = (F.expr(f"try_cast({quoted} AS {dtype})") if track_failures
                         else F.col(name).cast(dtype))
            if track_failures:
                raw = F.col(name)
                invalid = raw.isNotNull() & (F.trim(raw.cast("string")) != "") & converted.isNull()
                df = df.withColumn(
                    "_dq_cast_errors",
                    F.when(invalid, F.concat("_dq_cast_errors", F.array(F.lit(f"cast:{name}"))))
                     .otherwise(F.col("_dq_cast_errors"))
                )
            df = df.withColumn(name, converted)
    return df
