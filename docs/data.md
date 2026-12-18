# data

> ehr_csv/
patients.csv
encounters.csv
conditions.csv
observations.csv (biggest, ~64% of all data)
medications.csv
procedures.csv

> ehr_fhir/
<100 FHIR JSON bundles>

> claims/
claims.csv

> reference/
organizations.csv
providers.csv
payers.csv



## what the data means?

### EHR - electronic health records
- clinical data
- what happened to the patient?
in the dataset, EHR data is available as csv (ehr_csv) and json bundles (ehr_fhir)

##### patients.csv
granularity: one row represents one patient
usecase:
1. calculate patient age at admission
2. categorize patients into age groups
3. analyze demographic patterns and identify high-risk patient cohorts
NOTE: apply access control on sensitive patient information like `name`, `ssn`, `passport number`, `address` (not necessary for readmission)

##### encounters.csv
granularity: one row represents one encounter
significance: 
1. an encounter is an interaction between a patient and a healthcare provider. it does necessarily mean that patient was admitted though.
2. an encounter can be a routine checkup, ER visit, inpatient hospitalization or outpatient consultation.
3. an encounter would count as readmission iff the previous encounter was class inpatient (admitted) and next encounter was also class inpatient (admitted), in the span of 30 days. class outpatient (not admitted) encounter doesn't count.
usecase:
1. most useful to analyze readmissions

##### conditions.csv
granularity: one row represents one recorded condition occurrence
usecase:
1. determine which diagnoses are associated with readmissions
2. calculate how many chronic conditions a patient has

##### observations.csv
granularity: one row represents one observation
significance: observations are measurements, test results, or clinical assessments recorded about a patient.

##### medications.csv
granularity: one row represents one medication record
significance: this table contains information about medications prescribed or recorded for patients

##### procedures.csv
granularity: one row represents one performed procedure record
significance: a procedure is a medical service, intervention, or examination performed on a patient.



### claims
- financial and billing data
- who was billed and who is responsible for payment?

##### claims.csv
granularity: one row represents one claim record
significance: 
1. when a patient receives medical treatment, the healthcare provider generally submits a claim to the patient's insurance company requesting payment for the services provided.
2. for each encounter there is a claim. 1:M. a single encounter can generate multiple claims.
```sql
claims.APPOINTMENTID = encounters.Id
```



### reference
- master data
- who are the hospitals, doctors, insurance companies?

##### organizations.csv
significance: an organization represents a healthcare facility or institution.
```sql
encounters.ORGANIZATION = organizations.Id
```

##### providers.csv
significance: a provider is a healthcare professional or practitioner who provides medical services.
```sql
encounters.PROVIDER = providers.Id
claims.PROVIDERID = providers.Id
providers.ORGANIZATION = organizations.Id
```

##### payers.csv
significance: a payer is an entity responsible for financing or reimbursing healthcare services.
```sql
encounters.PAYER = payers.Id
claims.PRIMARYPATIENTINSURANCEID = payers.Id
medications.PAYER = payers.Id
```



### FHIR JSON bundles
a single JSON file contains a patient's entire recorded medical history, rather than just one patient record.





## what is medicare
1. federal health insurance program
2. primarily based on age or qualifying disability
3. generally covers people aged 65+ and certain younger individuals
4. relevant for readmission

## what is medicaid
1. joint federal and state program
2. primarily based on income and eligibility criteria
3. covers eligible low income individuals and families
4. relevant to government healthcare analytics

NOTE: a person can qualify for both programs, aka dual eligibility.




End-to-end testing and reconciliation

Security and access control

Power BI reporting

Monitoring and alerting

CI/CD and environment management

Performance optimization

Architecture documentation

sqladminuser-d
syn#pwd1
