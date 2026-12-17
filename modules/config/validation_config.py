"""Cross-dataset relationships profiled against the supplied synthetic CSVs.

Each tuple is (foreign key, reference dataset, reference key, nullable).
No cross-feed FHIR/CSV identity equivalence is assumed.
"""
RELATIONSHIPS = {
    "claims": [
        ("patientid", "patients", "id", False),
        ("providerid", "providers", "id", False),
        ("primarypatientinsuranceid", "payers", "id", True),
        ("secondarypatientinsuranceid", "payers", "id", True),
        ("referringproviderid", "providers", "id", True),
        ("supervisingproviderid", "providers", "id", True),
        ("appointmentid", "encounters", "id", False),
    ],
    "conditions": [("patient", "patients", "id", False), ("encounter", "encounters", "id", False)],
    "encounters": [
        ("patient", "patients", "id", False), ("organization", "organizations", "id", False),
        ("provider", "providers", "id", False), ("payer", "payers", "id", False),
    ],
    "medications": [
        ("patient", "patients", "id", False), ("encounter", "encounters", "id", False),
        ("payer", "payers", "id", False),
    ],
    "observations": [("patient", "patients", "id", False), ("encounter", "encounters", "id", True)],
    "procedures": [("patient", "patients", "id", False), ("encounter", "encounters", "id", False)],
    "providers": [("organization", "organizations", "id", False)],
}
