# Configuration Guide

Centralized documentation for pat2vec configuration, from quick starts to advanced patterns.

## Contents

- [Quick Reference](#quick-reference)
- [Configuration Options](#configuration-options)
  - [Project & Path Settings](#project--path-settings)
  - [Execution Control](#execution-control)
  - [Time Window Configuration](#time-window-configuration)
  - [Feature Selection](#feature-selection)
  - [Cohort & Sampling](#cohort--sampling)
- [Common Config Patterns](#common-config-patterns)
- [Configuration Files](#configuration-files)

---

## Quick Reference

### Minimal Config (Quick Test)

```python
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="cohort.csv",
    proj_name="quick_test",
    testing=True,
    main_options={
        "demo": True,
    },
)
```

### Standard Config (Production)

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="cohort.csv",
    proj_name="main_study",
    # Time window: 5 years looking back
    start_date=datetime(2020, 1, 1),
    years=5,
    lookback=True,
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        # Disable MedCAT if not available
        "annotations": False,
    },
)
```

### Advanced Config (With Filters)

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="cohort.csv",
    proj_name="advanced_study",
    start_date=datetime(2018, 1, 1),
    years=7,
    lookback=True,
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
        "smoking": True,
        "appointments": True,
    },
    # Data range filters
    global_start_year=2015,
    global_end_year=2025,
    # Advanced options
    use_controls=True,
    treatment_control_ratio_n=2,
    # Verbosity
    verbosity=3,
)
```

---

## Configuration Options

### Project & Path Settings

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `proj_name` | str | `"new_project"` | Project name used as root directory for outputs |
| `suffix` | str | "" | Optional suffix to distinguish runs (e.g., `_v2`) |
| `treatment_doc_filename` | str | `"treatment_docs.csv"` | Path to patient cohort CSV file |
| `patient_id_column_name` | str | `'client_idcode'` | Name of column containing patient IDs in CSV |
| `root_path` | str | `cwd/proj_name` | Root directory for all project outputs (in testing mode: a `/tmp` directory) |

### Execution Control

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `testing` | bool | `False` | Use dummy data when `True`; real data when `False` |
| `strip_list` | bool | `True` | Skip already-processed patients (prevents duplicate work) |
| `verbosity` | int | 3 | Logging level (0-9; higher = more detailed output) |
| `random_seed_val` | int | 42 | Seed for reproducible random operations |
| `calculate_vectors` | bool | `True` | Generate final CSVs when `True`; stop after data extraction otherwise |

### Time Window Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `start_date` | datetime | `datetime(1995, 1, 1)` | Anchor date for time window calculation |
| `years` | int | 0 | Number of years in time window |
| `months` | int | 0 | Additional months in time window |
| `days` | int | 1 | Additional days in time window |
| `lookback` | bool | `True` | If `True`, window looks backward from start_date |
| `individual_patient_window` | bool | `False` | Enable patient-specific anchor dates |

### Feature Selection

Enable features by setting to `True`. Disable by setting to `False`.

| Feature | Type | Description |
|---------|------|-------------|
| `demo` | bool | Patient demographics (age, gender, ethnicity) |
| `bmi` | bool | BMI measurements and calculations |
| `bloods` | bool | Blood test results (labs) |
| `drugs` | bool | Medication prescriptions |
| `diagnostics` | bool | Diagnostic codes and procedures |
| `core_02` | bool | Core 02 observations |
| `bed` | bool | Bed Assignment data |
| `vte_status` | bool | VTE (blood clot) status |
| `hosp_site` | bool | Hospital site information |
| `core_resus` | bool | Core resuscitation data |
| `news` | bool | NEWS (National Early Warning Score) |
| `smoking` | bool | Smoking status history |
| `height` | bool | Patient height measurements |
| `weight` | bool | Patient weight measurements |
| `annotations` | bool | MedCAT clinical concept annotations |
| `appointments` | bool | Appointment records |

### Cohort & Sampling

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `use_controls` | bool | `False` | Generate control group for case-control studies |
| `treatment_control_ratio_n` | int | 1 | Ratio of controls to cases (e.g., 2 = 2:1 ratio) |

---

## Common Config Patterns

### Diabetes Research Cohort

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="diabetes_cohort.csv",
    proj_name="diabetes_study",
    start_date=datetime(2015, 6, 1),
    years=10,
    lookback=True,
    main_options={
        "demo": True,
        "bloods": True,  # HbA1c, glucose, lipids
        "drugs": True,  # Diabetes medications
        "bmi": True,  # BMI as comorbidity factor
        "smoking": True,  # Smoking status
    },
    testing=False,  # Real data for production study
)
```

### Cardiology Study with Controls

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="cardiology_cases.csv",
    proj_name="cardiology_case_control",
    start_date=datetime(2018, 1, 1),
    years=7,
    lookback=True,
    main_options={
        "demo": True,
        "bloods": True,  # Cardiac biomarkers
        "drugs": True,  # Cardiac medications
        "diagnostics": True,  # Diagnoses and procedures
    },
    use_controls=True,
    treatment_control_ratio_n=1,  # 1:1 ratio
    testing=False,
)
```

### Pediatric Cohort (Shorter Follow-up)

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="pediatric_cohort.csv",
    proj_name="pediatric_study",
    start_date=datetime(2020, 1, 1),
    years=2,  # Shorter window for pediatric
    months=6,
    lookback=True,
    main_options={
        "demo": True,
        "bmi": True,  # Growth metrics important in children
        "bloods": True,
    },
    testing=False,
)
```

---

## Configuration Files

### Required Files

#### credentials.py (Production Only)

When `testing=False`, you need Elasticsearch credentials.

**Location**: Parent directory of pat2vec project root

```python
# DO NOT commit this file to version control!

# Elasticsearch cluster hosts - list of URLs
hosts = ["https://localhost:8000"]  # or your cluster URL

# Authentication - choose ONE method:

# Method 1: API Key (uncomment and set)
# api_key = "your_api_key_here"

# Method 2: Basic Auth (uncomment and fill in)
# username = "your_username"
# password = "your_password"
```

#### medcat_models/ Directory (Optional)

Store MedCAT model packs for clinical text annotation.

**Location**: Same directory as `credentials.py`

```
medcat_models/
├── your_model_1.zip
└── your_model_2.zip
```

---

## Next Steps

- 📚 **[Getting Started](../getting-started/index.md)**: Quick 5-minute setup guide
- 🔧 **[Installation Guide](../Installation.md)**: Complete installation and verification
- 💡 **[Example Notebooks](../../notebooks/)**: Hands-on tutorials
