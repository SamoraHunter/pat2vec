# First Steps with pat2vec

A comprehensive guide for complete beginners to understand pat2vec's core concepts and get productive quickly.

## Contents

- [What is pat2vec?](#what-is-pat2vec)
- [Key Concepts](#key-concepts)
  - [Patients](#patients)
  - [Cohorts](#cohorts)
  - [Features](#features)
  - [Time Windows](#time-windows)
- [Example Files Guide](#example-files-guide)
- [Common First-Time Mistakes](#common-first-time-mistakes)

---

## What is pat2vec?

pat2vec is a Python tool that transforms raw electronic health records (EHR) into structured feature vectors for machine learning. It does two main things:

1. **Patient-Level Aggregation**: Compute summary statistics (mean, count, etc.) for each patient → one row per patient
2. **Longitudinal Time Series**: Generate time-series data (e.g., monthly measurements) → multiple rows per patient

The output is ready for binary classification or other ML tasks.

---

## Key Concepts

### Patients

A **patient** represents a single individual in your study. Each patient has:

- A unique identifier (`client_idcode`)
- Clinical data stored in Elasticsearch (medications, labs, demographics, etc.)
- Optional MedCAT annotations ( clinical text mining)

**Example**: `patient_001` with diagnosis date 2020-01-15

### Cohorts

A **cohort** is a group of patients meeting specific criteria. You define cohorts via CSV files:

```csv
client_idcode,dx_date,cohort_label
patient_001,2020-01-15,diabetes_case
patient_002,2020-02-20,diabetes_control
```

**Use cases**:
- Case-control studies
- Disease-specific cohorts (e.g., diabetes, heart failure)
- Time-based cohorts (e.g., patients diagnosed in 2020)

### Features

**Features** are the measurable variables extracted for each patient. pat2vec provides modular feature extractors:

| Feature Type | What It Extracts |
|--------------|------------------|
| `demo` | Age, gender, ethnicity |
| `bmi` | Body Mass Index measurements |
| `bloods` | Lab test results (HbA1c, cholesterol) |
| `drugs` | Medication prescriptions |
| `diagnostics` | Diagnostic codes and procedures |
| `smoking` | Smoking status history |
| `annotations` | MedCAT-derived clinical concepts |

**Enable features** by setting them to `True` in config:

```python
config = config_class(
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": False,  # Disabled
    },
)
```

### Time Windows

pat2vec extracts data over **time windows**. There are two modes:

#### Global Time Windows (Simple)

Same time period for all patients:

```python
config = config_class(
    start_date=datetime(2020, 1, 1),  # Anchor date
    years=5,
    months=6,
    lookback=True,  # Look backward from start_date
)
```

**Result**: For patient with `dx_date=2020-03-15`, extracts data from `2014-09-15` to `2020-03-15`.

#### Individual Patient Windows (Advanced)

Each patient has their own anchor date (e.g., diagnosis date):

```python
config = config_class(
    individual_patient_window=True,
    individual_patient_window_df=patient_dates_df,  # DataFrame with dx_date per patient
    years=5,
    lookback=True,
)
```

---

## Example Files Guide

Choose the right notebook for your needs:

| Notebook | Purpose | When to Use |
|----------|---------|-------------|
| `quickstart_minimal.ipynb` | 5-minute walkthrough | **Your first time** - gets you working fast |
| `live_example_usage.ipynb` | Full production pipeline | Working with real clinical data |
| `example_usage.ipynb` | Developer reference | Testing, learning pipeline details |
| `notebooks/test/*.ipynb` | Method validation | Debugging specific extraction methods |

> ✅ **Recommendation**: Start with `quickstart_minimal.ipynb`, then move to `live_example_usage.ipynb` when ready for real data.

---

## Common First-Time Mistakes

### 1. Wrong CSV Column Name

**Mistake**: Using `patient_id` instead of `client_idcode`

```csv
# ❌ Wrong - won't work
patient_id,dx_date
p001,2020-01-15
```

**Solution**:

```csv
# ✅ Correct - required column name
client_idcode,dx_date
p001,2020-01-15
```

### 2. Testing Mode Confusion

**Mistake**: Setting `testing=False` without proper credentials

```python
config = config_class(
    testing=False,  # ❌ Requires real Elasticsearch credentials
)
```

**Solution**:

- For **testing/learning**: Keep `testing=True` (uses dummy data automatically)
- for **production**: Set `testing=False` AND create valid `credentials.py`

### 3. Feature Selection Oversights

**Mistake**: Enabling features that require MedCAT without model

```python
config = config_class(
    annotations=True,  # ❌ Requires MedCAT model
)
```

**Solution**: Either:
1. Disable annotation features: `annotations=False`
2. Or ensure MedCAT model is in place per [Installation Guide](../Installation.md)

### 4. Time Window Direction

**Mistake**: Using `lookback=False` when you need historical data

```python
config = config_class(
    start_date=datetime(2020, 1, 1),
    years=5,
    lookback=False,  # ❌ Looks FORWARD from 2020-01-01 (future data)
)
```

**Solution**: For historical/retrospective analysis:

```python
lookback = True  # ✅ Looks BACKWARD from start_date
```

### 5. Output Directory Confusion

**Mistake**: Looking for results in wrong location

Where results are stored depends on the `storage_backend` setting:

- **`"database"` (default):** feature vectors are written to the `features`
  table of the project database. Without an explicit
  `db_connection_string`, this is a SQLite database at
  `{root_path}/{proj_name}.db` (in testing mode, an in-memory SQLite
  database is used instead).
- **File backends (`"file"`/`"filesystem"`):** per-patient CSV files are
  written under the `current_pat_lines_parts/` directory inside the project
  folder.

Use `get_all_features(config)` to load all extracted feature vectors back
into a single DataFrame regardless of the backend:

```python
from pat2vec.util.helper_functions import get_all_features

df = get_all_features(config)
```

Example:
```python
config = config_class(
    proj_name="my_analysis",  # Project folder: my_analysis/
)
```

---

## Next Steps

- 📖 **[Configuration Guide](../configuration/index.md)**: Deep dive into all configuration options
- 🔧 **[Installation Guide](../Installation.md)**: Set up for production use
- 💡 **[Cookbook Examples](../../notebooks/cookbook/)**: Advance patterns (survival analysis, case-control studies)
