"""Check Gold relationships; late-arriving dimensions are reported, not fabricated."""
from pyspark.sql import functions as F
from modules.gold.incremental import qualified, assert_unique
from modules.gold.models import DIMENSIONS, FACTS

def validate_gold(spark, catalog):
    def table(name):
        return spark.table(qualified(catalog, "gold", name))

    foreign_keys = {
        "patient_key": "dim_patient", "provider_key": "dim_provider",
        "organization_key": "dim_organization", "payer_key": "dim_payer",
        "primary_payer_key": "dim_payer", "secondary_payer_key": "dim_payer",
        "encounter_key": "fact_encounter", "event_date": "dim_date",
        "discharge_date": "dim_date", "end_date": "dim_date",
    }
    assert_unique(table("dim_date"), "date_key")
    for model, (_, key, _) in {**DIMENSIONS, **FACTS}.items():
        df = table(model)
        assert_unique(df, key)
        relationships = dict(foreign_keys)
        if model == "fact_fhir_resource":
            relationships["patient_key"] = "dim_fhir_patient"
            relationships.pop("encounter_key")
        if model == "bridge_fhir_code":
            relationships = {"resource_key": "fact_fhir_resource"}
        for column, dimension in relationships.items():
            if column not in df.columns or column == key:
                continue
            dim_key = ("date_key" if dimension == "dim_date" else
                       "payer_key" if dimension == "dim_payer" else column)
            keys = table(dimension).select(F.col(dim_key).alias(column))
            missing = df.filter(F.col(column).isNotNull()).join(keys, column, "left_anti").count()
            if missing:
                print(f"Gold reference warning: {model}.{column} -> {dimension}: {missing} rows")
    print("Gold key checks passed; see relationship warnings above.")
