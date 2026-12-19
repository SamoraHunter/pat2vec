# Tutorial 1: Your First pat2vec Analysis

## Learning Objectives

By the end of this tutorial, you will be able to:
1. Set up a basic pat2vec configuration
2. Create a patient cohort definition
3. Extract clinical features from Elasticsearch
4. Build a feature matrix for analysis
5. Troubleshoot common setup issues

**Prerequisites:**
- pat2vec installed (see [Installation Guide](../Installation.md))
- Access to an Elasticsearch cluster with EHR data
- Basic Python familiarity with pandas and Jupyter notebooks

---

## Overview: The pat2vec Pipeline

pat2vec transforms raw EHR data into structured patient vectors through several stages:

```mermaid
flowchart LR
    A[Patient Cohort<br/>(CSV list)] --> B[Data Extraction]
    B --> C[Batch Processing]
    C --> D[NLP Annotation]
    D --> E[Feature Aggregation]
    E --> F[Patient Feature Matrix<br/>for ML/Analysis]
```

This tutorial walks through each stage with concrete examples.

---

## Step 1: Configure Your Environment

### Understanding the Configuration Object

The `config_class` is the central configuration object for pat2vec. It controls:
- Data sources to extract
- Time windows for data collection
- Storage backend (SQLite/PostgreSQL)
- MedCAT NLP integration
- Filtering and annotation parameters

```python
from pat2vec import config_class
import pandas as pd

# Configure basic extraction
config = config_class(
    proj_name="my_first_analysis",
    storage_backend="database",
)
```

### Configuration Parameters Reference

| Parameter | Description |
|-----------|-------------|
| `proj_name` | Project identifier (creates output directory) |
| `storage_backend` | Storage system: "database" or "file" |
| `db_connection_string` | Database URL for PostgreSQL/SQLite |
| `treatment_doc_filename` | Patient cohort CSV path |

---

## Step 2: Prepare Your Patient Cohort

Your patient list must be a CSV file with at minimum:
- **Required column**: `client_idcode` (patient identifier)
- **Optional columns**: Any metadata (diagnosis date, cohort labels)

```csv
client_idcode,dx_date,cohort_label
PAT001,2020-03-15,case
PAT002,2020-06-20,control
PAT003,2021-01-10,case
```

### Creating a Cohort File

```python
import pandas as pd

cohort_df = pd.DataFrame(
    {
        "client_idcode": ["PAT001", "PAT002", "PAT003"],
        "diagnosis_date": ["2020-03-15", "2020-06-20", "2021-01-10"],
    }
)

cohort_df.to_csv("my_cohort.csv", index=False)
```

---

## Step 3: Basic Data Extraction

### Defining What to Extract

```python
main_options = {
    "demo": True,
    "bmi": True,
    "bloods": True,
    "drugs": True,
    "diagnostics": True,
    "annotations": True,
}
```

### Complete Configuration Example

```python
from pat2vec import config_class
from datetime import datetime

config = config_class(
    proj_name="diabetes_analysis_2024",
    treatment_doc_filename="my_cohort.csv",
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
    },
    start_date=datetime(2018, 1, 1),
    years=5,
    individual_patient_window=True,
    storage_backend="database",
    verbosity=5,
)
```

---

## Step 4: Run the Extraction Pipeline

### The Main Entry Point

```python
from pat2vec import main

pat2vec_obj = main(
    cogstack=True,
    use_filter=False,
    json_filter_path=None,
    config_obj=config,
)

print(f"Patients in cohort: {len(pat2vec_obj.all_patient_list)}")
```

### Processing Patients

```python
from tqdm import tqdm

for i in tqdm(range(len(pat2vec_obj.all_patient_list))):
    try:
        pat2vec_obj.pat_maker(i)
    except Exception as e:
        print(f"Error processing patient {i}: {e}")
```

---

## Step 5: Build the Feature Matrix

```python
from pat2vec import get_all_features

feature_df = get_all_features(config)
print(f"Feature matrix shape: {feature_df.shape}")
```

---

## Step 6: Advanced Configuration Options

### Complete Annotation Filtering Setup

**How annotation filtering works:**

When `annot_filter_options` is omitted, pat2vec filters MedCAT annotations
with built-in default filter arguments (semantic types, temporal context,
negation status, and confidence thresholds).

> **Known Issue:** The `annot_filter_options` parameter is currently **not
> applied** - passing a dictionary leaves `filter_arguments` unset, so
> annotation filtering is silently skipped for that run. Until this is fixed,
> omit the parameter to get default filtering, or apply filter dictionaries
> manually with `filter_annot_dataframe()`.

**Filter dictionary format (for manual filtering):**

```python
from pat2vec import filter_annot_dataframe

my_filters = {
    # Accuracy threshold - filter low-confidence MedCAT concepts
    "acc": 0.85,  # Keep only extractions with accuracy >= 0.85
    # Include only relevant UMLS semantic types
    "types": ["disorder", "substance"],  # Clinical findings + medications
    # Temporal context - which time periods to include
    "Time_Value": ["Recent", "Past"],  # Both recent and historical concepts
    # Presence/absence filtering
    "Presence_Value": ["True"],  # Only positive findings (exclude negatives)
    # Clinical experiencer
    "Subject_Value": ["Patient"],  # patient's conditions, not family history
    # Confidence thresholds for meta-annotation extraction
    "Time_Confidence": 0.8,  # Time value confidence threshold
    "Presence_Confidence": 0.8,  # Presence value confidence threshold
    "Subject_Confidence": 0.8,  # Subject value confidence threshold
}

# filtered_annotations = filter_annot_dataframe(annotations_df, my_filters)
```

**Common annotation filtering patterns:**

| Use Case | Filter Dictionary |
|----------|---------------|
| **High-quality research only** | `{"acc": 0.9, "types": ["disorder"]}` |
| **Balanced coverage** | `{"acc": 0.85, "types": ["disorder", "substance"], "Presence_Value": ["True", "False"]}` |
| **Include negatives too** | Add `"Presence_Value": ["True", "False"]` |
| **Keep all temporal contexts** | `"Time_Value": ["Recent", "Past"]` (an empty list `[]` excludes **all** rows) |

### Data Source Filtering for Performance

**Exclude unnecessary data types to improve speed and reduce memory:**

```python
config.data_type_filter_dict = {
    "filter_term_lists": {
        # Only extract blood tests matching these keywords
        "bloods": ["glucose", "hba1c", "creatinine", "cholesterol"],
        # Only extract specific medications
        "drugs": ["metformin", "simvastatin", "ramipril"],
        # Only include specific ICD-10 diagnosis codes
        "diagnostics": ["E11", "I10", "J45"],
    },
}
```

> **Note:** Term-list filtering is currently wired in for `epr_docs`,
> `mct_docs`, `bloods`, `drugs`, and `diagnostics` only, and applies in the
> batch/merged extraction getters.

### Individual Patient Windows (IPW) Setup

**Use patient-specific time windows anchored to clinical events:**

```python
config = config_class(
    proj_name="ipw_analysis",
    # Enable IPW mode
    individual_patient_window=True,
    # DataFrame with patient IDs and anchor dates (e.g., diagnosis date)
    individual_patient_window_df=pd.read_csv("patient_dates.csv"),
    # Column names in your CSV
    individual_patient_id_column_name="client_idcode",
    individual_patient_window_start_column_name="diagnosis_date",
    # Time window direction and duration
    lookback=True,  # Look back from anchor date
    years=5,  # 5 years before diagnosis
    months=0,
    days=0,
)
```

### Batch Processing for Large Cohorts

**Optimize processing for 100+ patients:**

```python
config = config_class(
    proj_name="large_cohort",
    # Enable batch mode (critical for large cohorts)
    strip_list=True,  # Skip already-processed patients
    # Memory management options
    prefetch_pat_batches=False,  # Set True only if you have ample RAM
    # Sampling for development/testing
    sample_treatment_docs=0,  # 0 = process all, N = random sample
)
```

---

## Step 7: Troubleshooting Common Issues

### Connection to Elasticsearch Failed

```python
from pat2vec.util.credentials import validate_credentials

# Validates the hosts list in credentials.py plus username/password or
# API key (environment variables ELASTIC_USERNAME/ELASTIC_PASSWORD/
# ELASTIC_API_KEY override the file values).
ok, errors = validate_credentials()
if not ok:
    for message in errors:
        print(message)
```

### Patient Not Found in Data Sources

```python
from pat2vec import check_patients_existence

# After running the pipeline, check which cohort patients exist in Elasticsearch
existing = check_patients_existence(
    patient_ids=pat2vec_obj.all_patient_list,
    config_obj=config,
)
missing = set(pat2vec_obj.all_patient_list) - set(existing)
```

### Missing MedCAT Model

```python
model_path = "medcat_models/your_model.zip"
if not os.path.exists(model_path):
    print("Set medcat=False for extraction without NLP")
```

---

## Step 7: Next Steps & Advanced Configuration

### Filter Annotations by Confidence

```python
config.annot_filter_options = {
    "acc": 0.8,
    "types": ["disorder", "substance", "procedure"],
}
```

### Extract Specific Blood Tests Only

```python
config.data_type_filter_dict = {"filter_term_lists": {"bloods": ["glucose", "hba1c"]}}
```

---
---

## Next Steps

After completing your first analysis, explore these advanced topics:

### Recommended Reading:

- **Configuration Reference**: [config-reference.md](../tutorials/config-reference.md) - Comprehensive parameter guide with real-world examples
- **Annotation Filtering**: See the detailed guide in Tutorial 2 for advanced MedCAT concept filtering
- **Data Type Filtering**: Optimize extraction speed by filtering specific data sources

### Next Tutorials:

- **[Tutorial 2: Feature Engineering](data-extraction/02-feature-engineering.md)** - Deep dive into feature extraction and clinical data processing
- **[Tutorial 3: Batch Processing](data-extraction/03-batch-processing.md)** - Large-scale cohort processing with optimized performance
- **[Tutorial 4: Longitudinal Data](data-extraction/04-longitudinal.md)** - Building time-series patient datasets

### Additional Resources:

- [Installation Guide](../Installation.md) - Setup and verification steps
- [Configuration Guide](../Configuration-Guide.md) - Complete parameter reference with detailed examples
- [Search Methods](../Searches.md) - Advanced cohort definition patterns
