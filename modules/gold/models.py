"""Gold star-schema projections. All keys are deterministic, source-scoped hashes."""
from functools import reduce
from operator import and_
from pyspark.sql import functions as F, Window


def key(namespace, *columns):
    values = [F.col(c) if isinstance(c, str) else c for c in columns]
    # JSON encodes tuples without delimiter ambiguity and preserves nulls.
    return F.when(
        reduce(and_, (v.isNotNull() for v in values)),
        F.sha2(F.to_json(F.struct(F.lit(namespace).alias("namespace"),
                                 *[v.cast("string").alias(f"k{i}") for i, v in enumerate(values)]),
                        {"ignoreNullFields": "false"}), 256))


def ref_key(namespace, column):
    # Only accept explicit FHIR resource references or urn:uuid references.
    # These are deliberately not joined to CSV identifiers.
    raw = F.col(column)
    resource_type = namespace.removeprefix("fhir_")
    resource_id = F.regexp_extract(raw, rf"(?:^|/){resource_type}/([A-Za-z0-9.-]+)(?:/_history/[^/]+)?$", 1)
    urn = F.regexp_extract(raw, r"^urn:uuid:([A-Za-z0-9.-]+)$", 1)
    return key(namespace, F.when(resource_id != "", resource_id).when(urn != "", urn))


def date_col(column, name="event_date"):
    return F.to_date(column).alias(name)


def dim_patient(df):
    return df.select(key("csv_patient", "id").alias("patient_key"),
                     F.year("birthdate").alias("birth_year"),
                     F.year("deathdate").alias("death_year"),
                     "gender", "race", "ethnicity", "state")


def dim_provider(df):
    return df.select(key("csv_provider", "id").alias("provider_key"),
                     key("csv_organization", "organization").alias("organization_key"),
                     "speciality", "gender", "state")


def dim_organization(df):
    return df.select(key("csv_organization", "id").alias("organization_key"),
                     "name", "state")


def dim_payer(df):
    return df.select(key("csv_payer", "id").alias("payer_key"),
                     "name", "ownership", "state_headquartered")


def dim_date(spark):
    return (spark.range(1).select(F.explode(F.sequence(F.to_date(F.lit("1900-01-01")),
                                                      F.to_date(F.lit("2100-12-31")))).alias("date_key"))
            .select("date_key", F.year("date_key").alias("year"),
                    F.quarter("date_key").alias("quarter"), F.month("date_key").alias("month"),
                    F.date_format("date_key", "yyyy-MM").alias("year_month"),
                    F.dayofweek("date_key").alias("day_of_week")))


def fact_encounter(df):
    # Readmission candidate: inpatient admission within 30 elapsed days of
    # the immediately preceding inpatient encounter's discharge for that patient.
    # Overlaps and missing discharge are not classified as readmissions.
    inpatient = df.filter(F.lower(F.col("encounterclass")) == "inpatient")
    order = Window.partitionBy("patient").orderBy("start", "id")
    inpatient = (inpatient.withColumn("previous_discharge", F.lag("stop").over(order))
                 .withColumn("readmission_30d_candidate",
                             F.coalesce((F.col("start") >= F.col("previous_discharge")) &
                                        (F.col("start") <= F.col("previous_discharge") + F.expr("INTERVAL 30 DAYS")),
                                        F.lit(False)))
                 .select("id", "readmission_30d_candidate"))
    return (df.join(inpatient, "id", "left")
            .select(key("csv_encounter", "id").alias("encounter_key"),
                    key("csv_patient", "patient").alias("patient_key"),
                    key("csv_provider", "provider").alias("provider_key"),
                    key("csv_organization", "organization").alias("organization_key"),
                    key("csv_payer", "payer").alias("payer_key"),
                    date_col("start"), date_col("stop", "discharge_date"),
                    "encounterclass", "code", "reasoncode", "base_encounter_cost",
                    "total_claim_cost", "payer_coverage",
                    F.when(F.col("stop").isNotNull(),
                           (F.col("stop").cast("long") - F.col("start").cast("long")) / 3600.0
                           ).alias("duration_hours"),
                    F.coalesce("readmission_30d_candidate", F.lit(False)).alias("readmission_30d_candidate")))


def fact_claim(df):
    return df.select(key("csv_claim", "id").alias("claim_key"),
                     key("csv_patient", "patientid").alias("patient_key"),
                     key("csv_provider", "providerid").alias("provider_key"),
                     key("csv_encounter", "appointmentid").alias("encounter_key"),
                     key("csv_payer", "primarypatientinsuranceid").alias("primary_payer_key"),
                     key("csv_payer", "secondarypatientinsuranceid").alias("secondary_payer_key"),
                     date_col("servicedate"), "status1", "status2", "statusp",
                     "outstanding1", "outstanding2", "outstandingp",
                     "diagnosis1", "diagnosis2", "diagnosis3", "diagnosis4",
                     "diagnosis5", "diagnosis6", "diagnosis7", "diagnosis8")


def clinical_keys(namespace, *identity):
    return [key(namespace, *identity).alias("event_key"),
            key("csv_patient", "patient").alias("patient_key"),
            key("csv_encounter", "encounter").alias("encounter_key")]


def fact_condition(df):
    return df.select(*clinical_keys("csv_condition", "patient", "encounter", "system", "code", "start"),
                     date_col("start"), date_col("stop", "end_date"), "system", "code")


def fact_procedure(df):
    return df.select(*clinical_keys("csv_procedure", "patient", "encounter", "system", "code", "start"),
                     date_col("start"), date_col("stop", "end_date"), "system", "code", "base_cost")


def fact_medication(df):
    return df.select(*clinical_keys("csv_medication", "event_key"),
                     key("csv_payer", "payer").alias("payer_key"),
                     date_col("start"), date_col("stop", "end_date"), "code",
                     "base_cost", "payer_coverage", "dispenses", "totalcost")


def fact_observation(df):
    # No free text or categorical values are promoted to Gold.
    return df.select(*clinical_keys("csv_observation", "event_key"),
                     date_col("date"), "category", "code", "units",
                     F.when(F.lower("type") == "numeric",
                            F.expr("try_cast(value AS DOUBLE)")).alias("numeric_value"))


def dim_fhir_patient(df):
    return df.filter(F.col("resource_type") == "Patient").select(
        key("fhir_Patient", "resource_id").alias("patient_key"),
        F.year("birth_date").alias("birth_year"), "gender")


def fact_fhir_resource(df):
    return df.filter(F.col("resource_type") != "Patient").select(
        key("fhir_resource", "resource_type", "resource_id").alias("resource_key"),
        ref_key("fhir_Patient", "patient_reference").alias("patient_key"),
        key("fhir_Encounter", "resource_id").alias("_own_encounter_key"),
        ref_key("fhir_Encounter", "encounter_reference").alias("_linked_encounter_key"),
        "resource_type", "status", date_col("start_at"), date_col("end_at", "end_date"),
        F.col("value_quantity.value").alias("numeric_value"),
        F.col("value_quantity.unit").alias("unit"),
        "outcome").withColumn("encounter_key",
            F.when(F.col("resource_type") == "Encounter", F.col("_own_encounter_key"))
             .otherwise(F.col("_linked_encounter_key"))).drop("_own_encounter_key", "_linked_encounter_key")


def bridge_fhir_code(df):
    # One row per distinct resource/system/code combination; never fan out fact measures.
    codes = (df.filter(F.col("resource_type") != "Patient")
             .select("resource_type", "resource_id", F.explode("codings").alias("coding"))
             .select("resource_type", "resource_id", F.coalesce(F.col("coding.system"), F.lit("")).alias("system"),
                     F.col("coding.code").alias("code")).filter(F.col("code").isNotNull()).distinct())
    return codes.select(key("fhir_resource", "resource_type", "resource_id").alias("resource_key"),
                        key("fhir_coding", "resource_type", "resource_id",
                            F.coalesce("system", F.lit("")), "code").alias("coding_key"),
                        "system", "code")


# Each model declares its own Silver dependencies, key and projection.
DIMENSIONS = {
    "dim_patient": ("patients", "patient_key", dim_patient),
    "dim_provider": ("providers", "provider_key", dim_provider),
    "dim_organization": ("organizations", "organization_key", dim_organization),
    "dim_payer": ("payers", "payer_key", dim_payer),
    "dim_fhir_patient": ("fhir_resources", "patient_key", dim_fhir_patient),
}
FACTS = {
    "fact_encounter": ("encounters", "encounter_key", fact_encounter),
    "fact_claim": ("claims", "claim_key", fact_claim),
    "fact_condition": ("conditions", "event_key", fact_condition),
    "fact_procedure": ("procedures", "event_key", fact_procedure),
    "fact_medication": ("medications", "event_key", fact_medication),
    "fact_observation": ("observations", "event_key", fact_observation),
    "fact_fhir_resource": ("fhir_resources", "resource_key", fact_fhir_resource),
    "bridge_fhir_code": ("fhir_resources", "coding_key", bridge_fhir_code),
}
