# Tutorial 2: Clinical Feature Engineering

## Learning Objectives

By the end of this tutorial, you will be able to:

1. Extract and aggregate individual feature types (demographics, lab results, medications)
2. Configure annotation filtering for MedCAT concepts
3. Build temporal feature vectors with customized time windows
4. Apply data type filters to focus on specificclinical concept patterns

**Prerequisites:**
- Complete [Tutorial 1](01-cohort-definition.md) or have a valid patient cohort file
- Understanding of pat2vec configuration structure

---

## Overview: Clinical Features in pat2vec

pat2vec extracts raw clinical records and transforms them into analytical features through:

```
Raw Records → Batch Files → Feature Aggregation → Patient Vectors
```

Each clinical data type has three related method families:
- `get_<data_type>()` - Extract raw clinical records
- `calculate_<data_type>_features()` - Aggregate into statistical features
- `search_<data_type>()` - Query indexed data

---

## Part 1: Demographic Features

### Patient Age Calculation

Age is calculated at each time window based on the patient's birth date.

```python
import pandas as pd

from pat2vec import get_demo

# Get demographic features for a single patient. Returns a single-row
# DataFrame with `client_idcode`, `male`, `age`, `dead` and the five
# `census_*` ethnicity columns.
# With batch_mode=False, records are searched from Elasticsearch; with
# batch_mode=True (the default), pass the patient's pre-loaded batch.
demographics_df = get_demo(
    current_pat_client_id_code="PAT001",
    target_date_range=((2018, 1), (2023, 12)),  # ((start_year, start_month), (end_year, end_month))
    pat_batch=pd.DataFrame(),
    config_obj=config_obj,
)

print("Demographic features:")
print(demographics_df.T)
```

### Ethnicity Mapping to UK Census Categories

pat2vec includes ethnicity abstraction from clinical text:

```python
import pandas as pd

from pat2vec import EthnicityAbstractor

# Map free-text ethnicity entries to UK census categories using
# keyword matching. A new 'census' column is added to the result.
demo_df = pd.DataFrame(
    {"free_text_ethnicity": ["White British", "Indian", "Nigerian"]}
)

ethnicity_df = EthnicityAbstractor.abstractEthnicity(
    dataFrame=demo_df,
    outputNameString="ethnicity_demo",  # Output filename prefix (currently unused)
    ethnicityColumnString="free_text_ethnicity",
)

print("Ethnicity classifications:")
print(ethnicity_df["census"].value_counts())
```

---

## Part 2: Laboratory Results (Bloods)

### Extracting Blood Test Records

```python
import pandas as pd

from pat2vec import get_df_from_db

# Get all blood test records for a patient from the database
bloods_df = get_df_from_db(
    config_obj=config_obj,
    schema="raw_data",
    table="raw_bloods",
    patient_ids=["PAT001"],
)

print(f"Total blood tests: {len(bloods_df)}")
print("\nFirst 3 rows:")
print(
    bloods_df[
        ["basicobs_itemname_analysed", "basicobs_value_numeric", "basicobs_entered"]
    ].head(3)
)
```

### Calculating Statistical Features

```python
from pat2vec import calculate_blood_features

# Calculate aggregate features from blood tests (mean, median, std, min,
# max per blood test type)
bloods_features = calculate_blood_features(blood_sample=bloods_df)

print("Blood test statistics:")
for feature, value in bloods_features.items():
    print(f"  {feature}: {value}")
```

### Filtering by Specific Tests

```python
# Filter to only glucose and HbA1c tests
glucose_hba1c = bloods_df[
    bloods_df["basicobs_itemname_analysed"].str.contains(
        "|".join(["glucose", "hba1c"]), case=False, na=False
    )
]

print(f"Glucose/HbA1c tests: {len(glucose_hba1c)}")
```

---

## Part 3: Medication Features

### Extracting Drug Orders

```python
from pat2vec import get_df_from_db

# Get all drug orders for a patient from the database
drugs_df = get_df_from_db(
    config_obj=config_obj,
    schema="raw_data",
    table="raw_drugs",
    patient_ids=["PAT001"],
)

print(f"Total drug orders: {len(drugs_df)}")
print("\nMost common order names:")
print(drugs_df["order_name"].value_counts().head())
```

### Calculating Medication Features

```python
import pandas as pd

from pat2vec import calculate_drug_features

# calculate_drug_features works on per-medication DataFrames and needs a
# parsed `datetime` column
drugs_df["datetime"] = pd.to_datetime(drugs_df["order_createdwhen"], errors="coerce")

order_name_list = sorted(drugs_df["order_name"].dropna().unique().tolist())
order_name_df_dict = {
    name: drugs_df[drugs_df["order_name"] == name] for name in order_name_list
}

# Feature flags come from the config's feature engineering arguments
drugs_arg_dict = config_obj.feature_engineering_arg_dict.get("drugs", {})

drug_features = calculate_drug_features(
    order_name_df_dict=order_name_df_dict,
    order_name_list=order_name_list,
    drugs_arg_dict=drugs_arg_dict,
)

print("\nMedication features:")
for feature, value in drug_features.items():
    print(f"  {feature}: {value}")
```

### Extracting Specific Drug Classes

```python
# Find all metformin prescriptions
metformin = drugs_df[
    drugs_df["order_name"].str.contains("metformin", case=False, na=False)
]

print(f"Metformin prescriptions: {len(metformin)}")

# Timing features (number of orders, days since last order, span between
# first and last order) are computed per medication by
# `calculate_drug_features` in the snippet above.
```

---

## Part 4: Diagnoses & Clinical Concepts

### Extracting Diagnostic Orders

```python
from pat2vec import get_df_from_db

# Get all diagnostic orders from the database
diagnostics_df = get_df_from_db(
    config_obj=config_obj,
    schema="raw_data",
    table="raw_diagnostics",
    patient_ids=["PAT001"],
)

print("Diagnoses:")
print(diagnostics_df[["order_name", "order_summaryline", "order_createdwhen"]])
```

### Building Diagnostic Feature Matrix

```python
from pat2vec import get_current_pat_diagnostics

# Per-patient diagnostic features: for each order name, pat2vec computes
# <name>_num-diagnostic-order, <name>_days-since-last-diagnostic-order and
# (with two or more dated orders) <name>_days-between-first-last-diagnostic.
# With batch_mode=True (the default), pass the patient's raw orders as the
# batch; with batch_mode=False, orders are searched from Elasticsearch.
diagnostics_features = get_current_pat_diagnostics(
    current_pat_client_id_code="PAT001",
    target_date_range=((2018, 1), (2023, 12)),  # ((start_year, start_month), (end_year, end_month))
    pat_batch=diagnostics_df,
    config_obj=config_obj,
)

print("\nDiagnostic features created:")
print(diagnostics_features.T)
```

---

## Part 5: Clinical Text Annotation (MedCAT)

### Understanding MedCAT Annotations

MedCAT extracts SNOMED CT concepts from clinical text with metadata:

| Field | Description |
|-------|-------------|
| `cui` | UMLS Concept Unique Identifier (CUI) |
| `pretty_name` | Human-readable concept name |
| `acc` | Accuracy score (0-1, MedCAT's confidence) |
| `types` | Semantic types (e.g., "disorder", "substance") |
| `Time_Value` | Temporal context ("Recent", "Past") |
| `Presence_Value` | Negation status ("True", "False") |

### Extracting Annotations

```python
from pat2vec import retrieve_pat_annots_mct_epr

# Retrieve all MedCAT annotations stored for a patient (written by a
# previous pipeline run or annotation batch)
annotations_df = retrieve_pat_annots_mct_epr(
    client_idcode="PAT001",
    config_obj=config_obj,
)

print(f"Total annotations: {len(annotations_df)}")
print("\nTop 5 most common concepts:")
print(annotations_df["pretty_name"].value_counts().head())
```

### Applying Annotation Filters

**Critical for clinical research - always filter!**

```python
from pat2vec import filter_annot_dataframe

# Filter by accuracy (keys are annotation DataFrame column names)
filtered_annots = filter_annot_dataframe(
    annotations_df,
    {"acc": 0.8},  # Only keep concepts with ≥80% accuracy
)

print(f"After filtering: {len(filtered_annots)} annotations")

# Filter by semantic types (only disorders and substances)
filtered_types = filter_annot_dataframe(
    annotations_df,
    {"types": ["disorder", "substance"]},
)

# Combine multiple filters
combined_filter = filter_annot_dataframe(
    annotations_df,
    {
        "acc": 0.85,
        "types": ["disorder"],
        "Presence_Value": ["True"],  # Only positive findings
    },
)

print(f"Combined filter results: {len(combined_filter)}")
```

### Extracting Temporal Context

```python
# Separate recent vs past annotations
recent_annots = filtered_annots[filtered_annots["Time_Value"] == "Recent"]
past_annots = filtered_annots[filtered_annots["Time_Value"] == "Past"]

print(f"Recent findings: {len(recent_annots)}")
print(f"Past findings: {len(past_annots)}")

# Get notes containing specific concepts
from pat2vec import get_docs_for_annotations

diabetes_concepts = filtered_annots[
    filtered_annots["cui"].isin(["19453003", "40935003"])
]
associated_docs_path = get_docs_for_annotations(
    all_pat_list=["PAT001"],
    config_obj=config_obj,
    annotations_df=diabetes_concepts,
)
print(f"Associated documents written to: {associated_docs_path}")
```

---

## Part 6: Building a Complete Feature Vector

### Configuration Example

```python
from pat2vec import config_class

config = config_class(
    proj_name="feature_extraction_demo",
    treatment_doc_filename="my_cohort.csv",
    # Enable specific feature types
    main_options={
        "demo": True,  # Demographics (age, gender)
        "bmi": True,  # Body Mass Index
        "bloods": True,  # Laboratory results
        "drugs": True,  # Medications
        "diagnostics": True,  # Diagnoses/conditions
        "annotations": True,  # MedCAT concepts
    },
    # Annotation filtering parameters
    # (Known issue: annot_filter_options is currently not applied - see the
    #  "Annotation Filtering Options" section of the Configuration Guide)
    annot_filter_options={
        "acc": 0.85,  # Minimum confidence score
        "types": ["disorder", "substance"],  # Semantic types to include
        "Time_Value": ["Recent", "Past"],
        "Presence_Value": ["True"],
    },
    # Time window settings
    start_date=pd.Timestamp("2018-01-01"),
    years=5,  # 5-year observation period
)
```

### Extracting and Aggregating

```python
from pat2vec import main

# Initialize the pipeline
pat2vec_obj = main(
    config_obj=config,
    cogstack=True,
)

print(f"Processing {len(pat2vec_obj.all_patient_list)} patients")

# Process each patient
for i in range(len(pat2vec_obj.all_patient_list)):
    try:
        pat2vec_obj.pat_maker(i)
        print(f"✅ Patient {i} processed")
    except Exception as e:
        print(f"❌ Error processing patient {i}: {e}")
```

### Retrieving Final Feature Matrix

```python
from pat2vec import get_all_features, extract_datetime_to_column

# Get aggregated features from database/file storage
feature_matrix = get_all_features(config)

print(f"Feature matrix shape: {feature_matrix.shape}")
print("\nFeatures available:")
for col in feature_matrix.columns[:20]:
    print(f"  {col}")

# Extract datetime information to separate column
feature_matrix = extract_datetime_to_column(feature_matrix)

print(f"\nFinal shape after datetime extraction: {feature_matrix.shape}")
```

---

## Part 7: Common Feature Extraction Patterns

### Blood Test Trends Over Time

```python
from pat2vec import get_df_from_db
import pandas as pd

# Retrieve all bloods for a patient from database
bloods_df = get_df_from_db(
    config_obj=config,
    schema="raw_data",
    table="raw_bloods",
    patient_ids=["PAT001"],
)

# Sort by date and calculate rolling averages
bloods_sorted = bloods_df.sort_values("basicobs_entered")

# Calculate 6-month rolling average for glucose
glucose_data = bloods_sorted[
    bloods_sorted["basicobs_itemname_analysed"].str.contains("glucose", case=False, na=False)
]

if not glucose_data.empty:
    glucose_data["date"] = pd.to_datetime(glucose_data["basicobs_entered"])
    glucose_data.set_index("date", inplace=True)

    rolling_avg = glucose_data["basicobs_value_numeric"].rolling("180D").mean()
    print("6-month rolling average of glucose levels:")
    print(rolling_avg.tail())
```

### Medication Duration Analysis

```python
from dateutil.relativedelta import relativedelta

# Extract medication data
meds_df = get_df_from_db(
    config_obj=config,
    schema="raw_data",
    table="raw_drugs",
    patient_ids=["PAT001"],
)

if not meds_df.empty:
    # Calculate duration between first and last prescription
    meds_df["order_when"] = pd.to_datetime(meds_df["order_createdwhen"])

    first_prescription = meds_df["order_when"].min()
    last_prescription = meds_df["order_when"].max()

    duration_months = relativedelta(last_prescription, first_prescription).months
    duration_years = relativedelta(last_prescription, first_prescription).years

    print(
        f"Medication treatment duration: {duration_years} years, {duration_months} months"
    )
```

---

## Troubleshooting Common Issues

### Issue 1: Empty Feature Matrix

**Symptom**: `feature_matrix.shape[0] == 0` (no rows returned)

**Solutions**:
1. Verify patient IDs exist in Elasticsearch
2. Check feature extraction was enabled in config (`main_options`)
3. Confirm time window covers data in database
4. Review logs for skipped patients

### Issue 2: Annotation Filter Returns Nothing

**Symptom**: `len(filtered_annotations) == 0`

**Solutions**:
1. Lower accuracy threshold (try `"acc": 0.7` instead of `0.85`)
2. Broaden semantic types filter
3. Check annotation files exist: `{proj_name}/current_pat_docs_annotations/`

### Issue 3: Wrong Feature Aggregation

**Symptom**: Features don't match expected patterns

**Solutions**:
1. Review `calculate_*_features()` implementations
2. Check timestamp alignment with time windows
3. Verify data cleaning in aggregation functions

---

## Next Steps

After mastering feature extraction:

- **Tutorial 3**: Longitudinal Dataset Construction
- **Tutorial 4**: Data Science Workflows for ML
- [Configuration Guide](../../Configuration-Guide.md) - Deep dive into all options

### Key References
- Feature extractors available in `get_*` and `calculate_*` methods
- Annotation filtering parameters documented in `filter_annot_dataframe()` docstring
- Database schema explained in [Database Backend Architecture](../Architecture-and-Pipeline.md)
