# Configuration Guide

## Overview: The config_class Object

The `config_class` is the central hub for all pat2vec parameters. Every analysis starts by configuring this object.

---

## Core Configuration Sections

### 1. Feature Selection (`main_options`)

Enable or disable specific clinical data types:

```python
from pat2vec import config_class

config = config_class(
    proj_name="my_analysis",

    # Standard data sources
    main_options={
        "demo": True,                # Demographics (age, gender, ethnicity)
        "bmi": True,                 # Body Mass Index
        "height": False,             # Height measurements
        "weight": False,             # Weight measurements
        "bloods": True,              # Laboratory results
        "drugs": True,               # Medications
        "diagnostics": True,         # Diagnoses/ICD-10 codes
        "core_02": False,            # Oxygen saturation
        "bed": False,                # Bed occupancy
        "vte_status": False,         # VTE status
        "hosp_site": False,          # Hospital site
        "core_resus": False,         # Resuscitation data
        "obs": False,                # Basic observations
        "news": False,               # NEWS scores
        "smoking": False,            # Smoking status

        # Document annotations (MedCAT)
        "annotations": True,         # EPR document annotations
        "annotations_mrc": False,    # MRC clinical notes annotations
        "appointments": False,       # Appointment records
        "textual_obs": False,        # Textual observations

        # Epic-specific sources
        "epic_encounters": False,    # Patient encounters
        "epic_clinical_notes": False,
        "epic_medical_history": False,
        "epic_orders": False,
        "epic_lab_results": False,
        "epic_patients": False,
        "epic_imaging_reports": False,
    },
)
```

---

### 2. Time Window Configuration

#### Global Windows (All Patients Same Dates)

```python
config = config_class(
    proj_name="global_window",

    # Data extraction range (filters ALL records to this calendar period)
    global_start_year=2018,
    global_start_month=1,
    global_end_year=2023,
    global_end_month=12,

    # Time window for feature vectors
    start_date=datetime(2020, 1, 1),
    years=5,                       # observation period
    months=0,
    days=0,

    # Vector resolution
    time_window_interval_delta=timedelta(days=365),  # One vector per year

    lookback=False,                # True = backward from start_date
)
```

#### Individual Patient Windows (IPW)

```python
config = config_class(
    proj_name="ipw_analysis",

    individual_patient_window=True,
    individual_patient_window_df=pd.read_csv("patient_dates.csv"),
    individual_patient_window_start_column_name="anchor_date",
    individual_patient_id_column_name="client_idcode",

    # Window direction relative to anchor date
    lookback=True,                 # True = "X years BEFORE anchor"
    start_date=datetime(2020, 1, 1),  # Used only if not using IPW

    # Duration of observation window
    years=2,
    months=0,
    days=0,
)
```

---

### 3. Annotation Filtering

MedCAT produces concepts with metadata that need filtering:

```python
config = config_class(
    proj_name="filtered_analysis",

    annot_filter_options={
        "acc": 0.8,                  # Minimum accuracy (0-1, MedCAT confidence)

        "types": [                   # UMLS semantic types to include
            "disorder",
            "substance",
            "procedure",
            "finding"
        ],

        "Time_Value": ["Recent"],    # Temporal context: "Recent", "Past"
        "Time_Confidence": 0.8,

        "Presence_Value": ["True"],  # Presence/absence flags
        "Presence_Confidence": 0.8,

        "Subject_Value": ["Patient"],  # Experiencer
        "Subject_Confidence": 0.8,
    },
)
```

#### Advanced Annotation Filters

```python
from pat2vec import filter_annot_dataframe

# Filter annotations post-extraction
filtered_annots = filter_annot_dataframe(
    annotations_df=annotations_df,
    acc_thresh=0.85,               # Higher confidence threshold
    types=["disorder", "procedure"],  # Specific semantic types
    presence_value=["True"],       # Only positive findings (exclude negatives)

    # Time-based filtering (date range)
    time_start=pd.Timestamp("2020-01-01"),
    time_end=pd.Timestamp("2023-12-31"),
)

# Filter by specific SNOMED CT codes
specific_concepts = filter_annot_dataframe(
    annotations_df=annotations_df,
    cui_list=["E11", "I10"],  # Diabetes, Hypertension codes
)
```

---

### 4. Data Source Filtering

Filter data before processing:

```python
config = config_class(
    proj_name="filtered_sources",

    data_type_filter_dict={
        "filter_term_lists": {
            "bloods": ["glucose", "hba1c", "creatinine"],  # Only these tests
            "epr_docs": ["Discharge Summary", "Progress Note"],  # Document types
            "mct_docs": ["Consultation note"],                # MedCAT doc types
        },

        # Regex matching on document content
        "epr_docs_term_regex": r"\b(diabetes|dm2)\b",
        "mct_docs_term_regex": None,
    },
)
```

---

### 5. Storage Backend Configuration

#### SQLite (Default, File-Based)

```python
config = config_class(
    proj_name="sqlite_demo",

    storage_backend="database",      # Enable database backend
    db_connection_string="sqlite:///output.db"  # Local file

    # Optional: Custom path
    db_connection_string="sqlite:////absolute/path/to/output.db"
)
```

#### PostgreSQL (Production)

```python
config = config_class(
    proj_name="postgres_demo",

    storage_backend="database",
    db_connection_string="postgresql://user:password@localhost/pat2vec_db",
)
```

---

### 6. Batch Processing Options

```python
config = config_class(
    proj_name="batch_analysis",

    batch_mode=True,                 # Required for large cohorts
    strip_list=True,                 # Skip already processed patients (enables recovery)
    shuffle_pat_list=False,          # Randomize patient order

    sample_treatment_docs=0,         # 0 = process all, >0 = sample N patients

    prefetch_pat_batches=False,      # Avoid memory issues (set False for large cohorts)
    verbosity=5,                     # Logging level: 0-9
)
```

---

## Complete Configuration Example

```python
from pat2vec import config_class
import pandas as pd
from datetime import datetime, timedelta

config = config_class(
    # Project identification
    proj_name="diabetes_study_2024",
    suffix="_v1",                    # Distinguish multiple runs

    # Patient cohort
    treatment_doc_filename="cohort_diabetes.csv",

    # Feature selection - what to extract
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
        "annotations": True,         # MedCAT concepts
    },

    # Annotation filtering - quality control
    annot_filter_options={
        "acc": 0.85,
        "types": ["disorder", "substance"],
        "Presence_Value": ["True"],
        "Subject_Value": ["Patient"],
    },

    # Time window configuration
    global_start_year=2018,
    global_end_year=2023,

    individual_patient_window=True,
    individual_patient_window_df=pd.read_csv("ipw_diabetes.csv"),
    individual_patient_window_start_column_name="diagnosis_date",
    lookback=True,                   # Look back from diagnosis
    years=5,                         # 5 years before diagnosis

    # Vector resolution
    time_window_interval_delta=timedelta(days=365),  # Annual vectors

    # Storage
    storage_backend="database",
    db_connection_string="sqlite:///diabetes_study.db",

    # Processing options
    batch_mode=True,
    strip_list=True,
    prefarch_pat_batches=False,
    verbosity=5,
)
```

---

## Parameter Reference

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `proj_name` | str | required | Project identifier (creates directory) |
| `treatment_doc_filename` | str | required | Patient cohort CSV path |
| `main_options` | dict | all False | Enable features for extraction |
| `annot_filter_options` | dict | empty | MedCAT annotation filters |
| `storage_backend` | str | "database" | Storage type: "database" or "file" |
| `db_connection_string` | str | auto-generated | Database connection URL |
| `batch_mode` | bool | False | Enable batch processing (required for large cohorts) |
| `strip_list` | bool | False | Skip already processed patients |
| `individual_patient_window` | bool | False | Use patient-specific time windows |
| `lookback` | bool | True | Time direction relative to anchor date |

---

## Common Configuration Patterns

### Research Study (Diabetes)

```python
config = config_class(
    proj_name="diabetes_outcomes",

    main_options={
        "demo": True, "bloods": True, "drugs": True,
        "annotations": True, "diagnostics": True,
    },

    individual_patient_window=True,
    lookback=True,
    years=2,  # 2 years before diagnosis

    annot_filter_options={"acc": 0.8},
)
```

### Large Cohort Study (10,000+ patients)

```python
config = config_class(
    proj_name="large_cohort",
    batch_mode=True,
    storage_backend="database",

    # Sample for development testing
    sample_treatment_docs=100 if dev_mode else 0,

    prefetch_pat_batches=False,  # Prevent memory issues
    strip_list=True,             # Enable recovery
)
```

### Single Patient Deep Dive

```python
config = config_class(
    proj_name="single_patient",
    main_options={"all": True},  # Extract everything

    individual_patient_window=True,
    time_window_interval_delta=timedelta(days=30),  # Monthly granularity

    annot_filter_options={},  # No filtering for comprehensive view
)
```

---

## Validation Helper Functions

```python
from pat2vec.util.config_pat2vec import validate_and_fix_global_dates

# Validate and auto-fix date conflicts
validate_and_fix_global_dates(config)

# Check if dates are configured correctly
if config.global_start_year > config.global_end_year:
    print("⚠️ Global start year after end year - this will exclude all data")
```

---

## Annotation Filtering Options (Detailed)

The `annot_filter_options` dictionary controls MedCAT annotation quality filtering. **Always filter annotations** to ensure high-quality clinical concept extraction.

### Complete Filter Parameters

| Parameter | Type | Default | Purpose |
|-----------|------|---------|---------|
| `acc_thresh` (or `Accuracy`) | float | 0.8 | Minimum accuracy score for MedCAT concepts |
| `types` | list of strings | See below | UMLS semantic types to include |
| `Time_Value` | list of strings | `["Recent", "Past"]` | Temporal context: "Recent", "Past" |
| `Presence_Value` | list of strings | `["True"]` | Negation status: "True" (present), "False" (absent) |
| `Subject_Value` | list of strings | `["Patient"]` | Experiencer: "Patient", "Family" |
| `Time_Confidence` | float | 0.8 | Minimum confidence for time value extraction |
| `Presence_Confidence` | float | 0.8 | Minimum confidence for presence extraction |
| `Subject_Confidence` | float | 0.8 | Minimum confidence for subject extraction |

### Default UMLS Semantic Types

If no types are specified, these semantic types are included by default:

```python
default_types = [
    "qualifier value",
    "procedure",
    "substance",
    "finding",
    "environment",
    "disorder",
    "observable entity",
]
```

### Common Filtering Patterns

**Strict filtering for research (high confidence only):**
```python
config = config_class(
    annot_filter_options={
        "acc_thresh": 0.9,           # Only top 10% most confident extractions
        "types": ["disorder"],       # Only clinical disorders
        "Presence_Value": ["True"],  # Only positive findings
    }
)
```

**Balanced filtering for general analysis:**
```python
config = config_class(
    annot_filter_options={
        "acc_thresh": 0.85,          # Good quality/coverage balance
        "types": ["disorder", "substance"],  # Disorders + medications
        "Presence_Value": ["True", "False"],  # Include negatives too
    }
)
```

**No temporal filtering (include all time contexts):**
```python
config = config_class(
    annot_filter_options={
        "acc_thresh": 0.8,
        "Time_Value": [],            # No time-based filtering
    }
)
```

### Post-Extraction Annotation Filtering

For more advanced filtering after data extraction:

```python
from pat2vec import filter_annot_dataframe, get_annotations_by_cui

# Filter by specific SNOMED CT codes (CUIs)
diabetes_concepts = filter_annot_dataframe(
    annotations_df=annotations_df,
    cui_list=["E11", " diabetes"],  # Specific concept IDs
)

# Multiple criteria filtering
filtered_annots = filter_annot_dataframe(
    annotations_df=annotations_df,
    acc_thresh=0.85,                  # Confidence threshold
    types=["disorder", "substance"],  # Semantic types
    presence_value=["True"],          # Only positive findings
    time_start=pd.Timestamp("2020-01-01"),  # Date range
    time_end=pd.Timestamp("2023-12-31"),
)
```

---

## Data Type Filtering Options (Detailed)

The `data_type_filter_dict` parameter filters raw data during extraction, reducing memory usage and improving performance.

### Supported Data Types with Filter Options

**Blood Tests (lab results):**
```python
data_type_filter_dict = {
    "bloods": {
        "filter": ["glucose", "hba1c", "creatinine", "lipid"]
    }
}
```

**Drugs/Medications:**
```python
data_type_filter_dict = {
    "drugs": {
        "filter": ["metformin", "simvastatin", "ramipril"]
    }
}
```

**Diagnostics/Conditions:**
```python
data_type_filter_dict = {
    "diagnostics": {
        "filter": ["I10", "E11", "J45"]  # ICD-10 codes
    }
}
```

**Appointments:**
```python
data_type_filter_dict = {
    "appointments": {
        " ConsultantCode ": ["G2379", "F2481"]  # Specialty codes
    }
}
```

### Complete Filter Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `filter_term_lists` (or `filter`) | dict per data type | None | Map data types to term lists for filtering |

### Performance Benefits

Using `data_type_filter_dict` provides significant improvements:
- **Memory reduction:** Load only 20-40% of the data when filtering
- **Processing speed:** Extracting filtered batches is 3-5x faster
- **Output size:** Smaller, more focused feature vectors

> **Note:** Data type filters apply at batch loading, not feature calculation.

### Complete Configuration Example

```python
config = config_class(
    proj_name="cardiology_study",

    # Extract only relevant features
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
    },

    # Filter blood tests to cardiovascular panel
    data_type_filter_dict={
        "bloods": {
            "filter": ["troponin", "bnp", "cholesterol", "triglycerides"]
        },
        "drugs": {
            "filter": ["aspirin", "clopidogrel", "atorvastatin", "lisinopril"]
        }
    },

    # High-quality annotation filtering
    annot_filter_options={
        "acc_thresh": 0.85,
        "types": ["disorder", "substance"],
        "Presence_Value": ["True"],
    },
)
```

---

## Next Steps

- **Full Configuration Guide**: [Configuration-Guide.md](../../Configuration-Guide.md) - Complete parameter reference with detailed examples
- **Tutorial 1**: [Cohort Definition](../tutorials/data-extraction/01-cohort-definition.md)
- **Tutorial 2**: [Feature Engineering](../tutorials/data-extraction/02-feature-engineering.md)
- **Installation Guide**: [Setting Up pat2vec](../Installation.md)
