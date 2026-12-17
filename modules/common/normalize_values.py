"""Conservative categorical standardization without changing source identifiers."""
from pyspark.sql import functions as F


def normalize_values(df, config):
    keys = set(config["business_key"])
    for name in config.get("lowercase_columns", []):
        if name in df.columns and name not in keys:
            value = F.lower(F.trim(F.col(name)))
            df = df.withColumn(name, F.when(value != "", value))
    if config.get("normalize_gender") and "gender" in df.columns and "gender" not in keys:
        value = F.lower(F.trim(F.col("gender")))
        df = df.withColumn("gender", F.when(value.isin("m", "male"), "male")
                           .when(value.isin("f", "female"), "female")
                           .when(value != "", value))
    return df
