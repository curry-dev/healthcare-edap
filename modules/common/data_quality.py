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