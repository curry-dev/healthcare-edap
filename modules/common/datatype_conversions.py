from pyspark.sql import functions as F

def apply_data_types(df, config):

    for column_name in config["date_columns"]:
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.to_date(F.col(column_name))
            )

    for column_name in config["timestamp_columns"]:
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.to_timestamp(F.col(column_name))
            )

    for column_name in config["decimal_columns"]:
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.col(column_name).cast("decimal(18,2)")
            )

    for column_name in config["double_columns"]:
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.col(column_name).cast("double")
            )

    for column_name in config["integer_columns"]:
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                F.col(column_name).cast("long")
            )

    return df