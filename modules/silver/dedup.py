from pyspark.sql.functions import col, row_number, desc
from pyspark.sql.window import Window

def remove_duplicates(df, bk_id, time_col):
    window_spec = Window.partitionBy(bk_id).orderBy(desc(time_col))

    nodups_df = (
        df
        .withColumn("row_num", row_number().over(window_spec))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )

    return nodups_df