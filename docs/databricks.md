# modules

1. standardiza_columns.py
- standardize column names

2. datatype_conversions.py
- convert dates, timestamps, decimals, integers

3. metadata.py
- add processing timestamps and source metadata

4. data_quality.py
- null checks, invalid values, schema checks

5. deduplication.py
dataset-configured deduplication

6. merge.py
- reusable delta MERGE logic

7. validation.py
- business key and relationship validation

8. dataset_config.py
- configuration for each healthcare dataset



# file structure

healthcare/
│
├── notebooks/
│   ├── NB_Bronze_To_Silver
│   └── NB_Silver_To_Gold
│
├── modules/
│   │
│   ├── __init__.py
│   │
│   ├── common/
│   │   ├── __init__.py
│   │   ├── standardize_columns.py
│   │   ├── datatype_conversions.py
│   │   ├── metadata.py
│   │   └── data_quality.py
│   │
│   ├── silver/
│   │   ├── __init__.py
│   │   ├── dedup.py
│   │   ├── merge.py ------------------------
│   │   └── validation.py
│   │
│   └── config/
│       ├── __init__.py
│       └── dataset_config.py
