from pyspark.sql import functions as F


def validate_columns(df, required_columns):
    """
    Checks whether required columns exist.
    """

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    return True


def validate_business_keys(df, business_keys):
    """
    Checks for null or empty business keys.
    """

    invalid_condition = None

    for key in business_keys:

        condition = (
            F.col(key).isNull()
            | (F.trim(F.col(key).cast("string")) == "")
        )

        invalid_condition = (
            condition
            if invalid_condition is None
            else invalid_condition | condition
        )

    invalid_records = df.filter(invalid_condition)

    valid_records = df.filter(~invalid_condition)

    return valid_records, invalid_records


def validate_update_timestamp(df, update_column):
    """
    Checks whether the update timestamp is populated.
    """

    return df.filter(
        F.col(update_column).isNull()
    )


def validate_referential_integrity(
    source_df,
    reference_df,
    source_key,
    reference_key
):
    """
    Identifies records whose foreign keys
    do not exist in the reference dataset.
    """

    reference_keys = (
        reference_df
        .select(F.col(reference_key))
        .distinct()
    )

    return (
        source_df
        .filter(F.col(source_key).isNotNull())
        .join(
            reference_keys,
            source_df[source_key] == reference_keys[reference_key],
            "left_anti"
        )
    )