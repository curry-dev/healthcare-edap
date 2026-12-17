from delta.tables import DeltaTable

"""
Incrementally merges source records into a Silver Delta table.

Parameters:
    df: Source DataFrame
    target_path: Silver Delta table path
    business_keys: List of business key columns
    update_column: Optional timestamp column
"""

def merge_to_silver(df, target_path, business_keys, update_column=None):
    
    if not business_keys:
        raise ValueError("At least one business key is required")

    if DeltaTable.isDeltaTable(spark, target_path):

        target = DeltaTable.forPath(spark, target_path)

        # dynamic B)
        merge_condition = " AND ".join( [ f"target.`{key}` = source.`{key}`" for key in business_keys ] )

        merge_builder = (
            target.alias("target")
            .merge(
                df.alias("source"),
                merge_condition
            )
        )

        if update_column:

            update_condition = f"""
                source.`{update_column}` IS NOT NULL
                AND (
                    target.`{update_column}` IS NULL
                    OR source.`{update_column}` > target.`{update_column}`
                )
            """

            merge_builder = (
                merge_builder
                .whenMatchedUpdateAll(
                    condition=update_condition
                )
            )

        else:

            merge_builder = merge_builder.whenMatchedUpdateAll()

        (
            merge_builder.whenNotMatchedInsertAll()
            .execute()
        )

        print("Silver MERGE completed")

    else:

        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .save(target_path)
        )

        print("Initial Silver Delta table created")