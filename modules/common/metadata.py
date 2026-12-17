from pyspark.sql import functions as F

def add_silver_metadata(df):

    return df.withColumn(
        "silver_processed_at",
        F.expr("cast(current_timestamp() as string)")
    )