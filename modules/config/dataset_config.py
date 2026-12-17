dataset_config = {

    "claims": {
        "source_path": "claims/claims.csv",
        "business_key": ["id"],
        "deduplicate": False,
        "date_columns": [
            "currentillnessdate",
            "servicedate",
            "lastbilleddate1",
            "lastbilleddate2",
            "lastbilleddatep"
        ],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": [
            "outstanding1",
            "outstanding2",
            "outstandingp"
        ],
        "double_columns": [],
        "integer_columns": [],
        "dedup_cols": ["id", "updated_at"]
    },

    "conditions": {
        "source_path": "ehr_csv/conditions.csv",
        "business_key": ["patient", "encounter", "code", "start"],
        "deduplicate": False,
        "date_columns": ["start", "stop"],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": [],
        "double_columns": [],
        "integer_columns": []
    },

    "encounters": {
        "source_path": "ehr_csv/encounters.csv",
        "business_key": ["id"],
        "deduplicate": False,
        "date_columns": ["start", "stop"],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": [
            "base_encounter_cost",
            "total_claim_cost",
            "payer_coverage"
        ],
        "double_columns": [],
        "integer_columns": []
    },

    "medications": {
        "source_path": "ehr_csv/medications.csv",
        "business_key": ["patient", "encounter", "code", "start"],
        "deduplicate": False,
        "date_columns": ["start", "stop"],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": [
            "base_cost",
            "payer_coverage",
            "totalcost"
        ],
        "double_columns": [],
        "integer_columns": ["dispenses"]
    },

    "observations": {
        "source_path": "ehr_csv/observations.csv",
        "business_key": ["patient", "encounter", "code", "date"],
        "deduplicate": False,
        "date_columns": ["date"],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": [],
        "double_columns": [],
        "integer_columns": []
    },

    "patients": {
        "source_path": "ehr_csv/patients.csv",
        "business_key": ["id"],
        "deduplicate": False,
        "date_columns": ["birthdate", "deathdate"],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": [
            "healthcare_expenses",
            "healthcare_coverage",
            "income"
        ],
        "double_columns": ["lat", "lon"],
        "integer_columns": []
    },

    "procedures": {
        "source_path": "ehr_csv/procedures.csv",
        "business_key": ["patient", "encounter", "code", "start"],
        "deduplicate": False,
        "date_columns": ["start", "stop"],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": ["base_cost"],
        "double_columns": [],
        "integer_columns": []
    },

    "organizations": {
        "source_path": "reference/organizations.csv",
        "business_key": ["id"],
        "deduplicate": False,
        "date_columns": [],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": ["revenue", "utilization"],
        "double_columns": ["lat", "lon"],
        "integer_columns": []
    },

    "payers": {
        "source_path": "reference/payers.csv",
        "business_key": ["id"],
        "deduplicate": False,
        "date_columns": [],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": [
            "amount_covered",
            "amount_uncovered",
            "revenue",
            "qols_avg"
        ],
        "double_columns": [],
        "integer_columns": [
            "covered_encounters",
            "uncovered_encounters",
            "covered_medications",
            "uncovered_medications",
            "covered_procedures",
            "uncovered_procedures",
            "covered_immunizations",
            "uncovered_immunizations",
            "unique_customers",
            "member_months"
        ]
    },

    "providers": {
        "source_path": "reference/providers.csv",
        "business_key": ["id"],
        "deduplicate": False,
        "date_columns": [],
        "timestamp_columns": ["updated_at"],
        "decimal_columns": [],
        "double_columns": ["lat", "lon"],
        "integer_columns": ["encounters", "procedures"]
    }
}