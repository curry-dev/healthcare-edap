import re

def standardize_column_names(df):

    new_columns = []

    for name in df.columns:
        new_name = re.sub(
            r"[^a-z0-9]+",
            "_",
            name.strip().lower()
        ).strip("_")

        new_columns.append(new_name)

    if len(new_columns) != len(set(new_columns)):
        raise ValueError("Column name collision detected")

    return df.toDF(*new_columns)