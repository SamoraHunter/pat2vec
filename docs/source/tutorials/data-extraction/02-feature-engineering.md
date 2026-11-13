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
from pat2vec import get_demo, get_demographics_data
import pandas as pd

# Get demographic information for a single patient
demographics_df = get_demo(
    patient_id="PAT001",
    config=config_obj,
)

print("Demographic data:")
print(demographics_df[['client_idcode', 'age', 'gender']])
```

### Ethnicity Mapping to UK Census Categories

pat2vec includes ethnicity abstraction from clinical text:

```python
from pat2vec import EthnicityAbstractor

# Initialize the abstractor (requires MedCAT model)
abstractor = EthnicityAbstractor()

# Extract ethnicity categories from clinical notes
ethnicity_df = abstractor.abstract_ethnicity(
    patient_id="PAT001",
    config=config_obj,
)

print("Ethnicity classifications:")
print(ethnicity_df['uk_census_category'].value_counts())
```

---

## Part 2: Laboratory Results (Bloods)

### Extracting Blood Test Records

```python
from pat2vec import get_current_pat_bloods, calculate_diagnostic_features
import pandas as pd

# Get all blood test records for a patient
bloods_df = get_current_pat_bloods(
    patient_id="PAT001",
    config=config_obj,
)

print(f"Total blood tests: {len(bloods_df)}")
print("\nFirst 3 rows:")
print(bloods_df[['test_name', 'result_value', 'observedwhen']].head(3))
```

### Calculating Statistical Features

```python
from pat2vec import calculate_diagnostic_features

# Calculate aggregate features from blood tests
bloods_features = calculate_diagnostic_features(
    diagnostics_df=bloods_df,
)

print("Blood test statistics:")
for feature, value in bloods_features.items():
    print(f"  {feature}: {value:.2f}")
```

### Filtering by Specific Tests

```python
# Filter to only glucose and HbA1c tests
glucose_hba1c = bloods_df[
    bloods_df['test_name'].str.contains('|'.join(['glucose', 'hba1c']), case=False)
]

print(f"Glucose/HbA1c tests: {len(glucose_hba1c)}")
```

---

## Part 3: Medication Features

### Extracting Drug Orders

```python
from pat2vec import get_current_pat_drugs, calculate_drug_features

# Get all drug orders for a patient
drugs_df = get_current_pat_drugs(
    patient_id="PAT001",
    config=config_obj,
)

print(f"Total drug orders: {len(drugs_df)}")
print("\nDrug categories:")
print(drugs_df['drug_category'].value_counts())
```

### Calculating Medication Features

```python
# Calculate feature statistics from drug records
drugs_features = calculate_drug_features(
    drugs_df=drugs_df,
)

print("\nMedication features:")
print(f"  Unique drugs: {drugs_features['unique_drugs']}")
print(f"  Total prescriptions: {drugs_features['total_prescriptions']}")
```

### Extracting Specific Drug Classes

```python
# Find all metformin prescriptions
metformin = drugs_df[
    drugs_df['drug_name'].str.contains('metformin', case=False)
]

print(f"Metformin prescriptions: {len(metformin)}")

# Extract drug timing features
# (time from first to last prescription, number of refills, etc.)
```

---

## Part 4: Diagnoses & Clinical Concepts

### Extracting Diagnostic Orders

```python
from pat2vec import get_current_pat_diagnostics, create_diagnostic_features_dataframe

# Get all diagnostic orders (ICD-10 codes)
diagnostics_df = get_current_pat_diagnostics(
    patient_id="PAT001",
    config=config_obj,
)

print("Diagnoses:")
print(diagnostics_df[['diag_code', 'diag_name', 'order_createdwhen']])
```

###Building Diagnostic Feature Matrix

```python
# Create feature dataframe from diagnostics
diagnostics_features = create_diagnostic_features_dataframe(
    diagnostics_df=diagnostics_df,
)

print("\nDiagnostic features created:")
for col in diagnostics_features.columns:
    print(f"  {col}")
```

---

## Part 5: Clinical Text Annotation (MedCAT)

### Understanding MedCAT Annotations

MedCAT extracts SNOMED CT concepts from clinical text with metadata:

| Field | Description |
|-------|-------------|
| `cui` | Unique concept identifier (SNOMED CT code) |
| `preferred_name` | Human-readable name |
| `acc` | Accuracy score (0-1, MedCAT's confidence) |
| `types` | Semantic types (e.g., "disorder", "substance") |
| `Time_Value` | Temporal context ("Recent", "Past") |
| `Presence_Value` | Negation status ("True", "False") |

### Extracting Annotations

```python
from pat2vec import get_current_pat_annotations, get_docs_for_annotations

# Get all annotations for a patient
annotations_df = get_current_pat_annotations(
    patient_id="PAT001",
    config=config_obj,
)

print(f"Total annotations: {len(annotations_df)}")
print("\nTop 5 most common concepts:")
print(annotations_df['preferred_name'].value_counts().head())
```

### Applying Annotation Filters

**Critical for clinical research - always filter!**

```python
from pat2vec import filter_annot_dataframe

# Filter by accuracy (confidence threshold)
filtered_annots = filter_annot_dataframe(
    annotations_df=annotations_df,
    acc_thresh=0.8,  # Only keep concepts with ≥80% confidence
)

print(f"After filtering: {len(filtered_annots)} annotations")

#Filter by semantic types (only disorders and substances)
filtered_types = filter_annot_dataframe(
    annotations_df=annotations_df,
    types=["disorder", "substance"],
)

# Combine multiple filters
combined_filter = filter_annot_dataframe(
    annotations_df=annotations_df,
    acc_thresh=0.85,
    types=["disorder"],
    presence_value=["True"],  # Only positive findings
)

print(f"Combined filter results: {len(combined_filter)}")
```

### Extracting Temporal Context

```python
# Separate recent vs past annotations
recent_annots = filtered_annots[
    filtered_annots['Time_Value'] == 'Recent'
]
past_annots = filtered_annots[
    filtered_annots['Time_Value'] == 'Past'
]

print(f"Recent findings: {len(recent_annots)}")
print(f"Past findings: {len(past_annots)}")

# Get notes containing specific concepts
diabetes_concepts = filtered_annots[
    filtered_annots['cui'].isin(['E11', ' Diabetes'])
]
associated_docs = get_docs_for_annotations(
    annotations_df=diabetes_concepts,
    config=config_obj,
)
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
        "demo": True,           # Demographics (age, gender)
        "bmi": True,            # Body Mass Index
        "bloods": True,         # Laboratory results
        "drugs": True,          # Medications
        "diagnostics": True,    # Diagnoses/conditions
        "annotations": True,    # MedCAT concepts
    },

    # Annotation filtering parameters
    annot_filter_options={
        "acc": 0.85,            # Minimum confidence score
        "types": ["disorder", "substance"],  # Semantic types to include
        "Time_Value": ["Recent", "Past"],
        "Presence_Value": ["True"],
    },

    # Time window settings
    start_date=pd.Timestamp("2018-01-01"),
    years=5,                  # 5-year observation period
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
    table_name="raw_batches",
    patient_id="PAT001",
    data_type="bloods",
    config=config,
)

# Sort by date and calculate rolling averages
bloods_sorted = bloods_df.sort_values('observedwhen')

# Calculate 6-month rolling average for glucose
glucose_data = bloods_sorted[bloods_sorted['test_name'].str.contains('glucose')]

if not glucose_data.empty:
    glucose_data['date'] = pd.to_datetime(glucose_data['observedwhen'])
    glucose_data.set_index('date', inplace=True)

    rolling_avg = glucose_data['result_value'].rolling('180D').mean()
    print("6-month rolling average of glucose levels:")
    print(rolling_avg.tail())
```

### Medication Duration Analysis

```python
from dateutil.relativedelta import relativedelta

# Extract medication data
meds_df = get_df_from_db(
    table_name="raw_batches",
    patient_id="PAT001",
    data_type="drugs",
    config=config,
)

if not meds_df.empty:
    # Calculate duration between first and last prescription
    meds_df['order_when'] = pd.to_datetime(meds_df['drug_orders_createdwhen'])

    first_prescription = meds_df['order_when'].min()
    last_prescription = meds_df['order_when'].max()

    duration_months = relativedelta(last_prescription, first_prescription).months
    duration_years = relativedelta(last_prescription, first_prescription).years

    print(f"Medication treatment duration: {duration_years} years, {duration_months} months")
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
1. Lower accuracy threshold (try `acc_thresh=0.7` instead of 0.85)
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
