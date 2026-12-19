# Configuration FAQ & Argument Guide

Comprehensive reference for understanding how pat2vec configuration arguments change behavior, with practical examples, common patterns, and troubleshooting.

---

## Quick Reference

### Minimal Working Example (30 seconds)

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    proj_name="minimal_test",
    treatment_doc_filename="patients.csv",
    start_date=datetime(2020, 1, 1),
    years=1,
    main_options={
        "demo": True,
    },
)
```

### Understanding Configuration Levels

| Level | Purpose | Example |
|-------|---------|---------|
| **System** | Environment setup & credentials | `storage_backend`, `db_connection_string` |
| **Core** | What data to extract | `demo`, `bmi`, `bloods`, `drugs` |
| **Time** | When to extract from | `start_date`, `years`, `lookback` |
| **Filters** | Quality control & relevance | `annot_filter_options`, `data_type_filter_dict` |
| **Execution** | How to process | `batch_mode`, `strip_list`, `verbosity` |

---

## Feature Selection Arguments

### `demo` - Demographics Extraction

**What it does:** Extracts patient demographic data including age, gender, ethnicity.

**When to enable:**
- ✅ Always (basic cohort characterization)
- ✅ Case-control studies (need balanced demographics)
- ❌ Pure biomarker studies (reduce noise)

**How it changes functionality:**
```python
# With demo=True
# Output columns: age_mean, age_min, age_max, gender_F%, ethnicity_unknown%

# Without demo
# Skips all demographic feature calculations
```

---

### `bmi` - Body Mass Index measurements

**What it does:** Extracts BMI values and calculates temporal statistics.

**When to enable:**
- ✅ Obesity/diabetes research
- ✅ Cardiovascular risk studies
- ❌ Genetic studies (not relevant)

**Key behavior changes:**
- Creates features: `bmi_mean`, `bmi_min`, `bmi_max`, `bmi_last_value`
- Calculates last BMI measurement date relative to anchor
- Filters out implausible values (<10 or >100)

---

### `bloods` - Laboratory Results

**What it does:** Extracts blood test results with dynamic feature engineering.

**When to enable:**
- ✅ Disease outcome prediction (diabetes, CVD)
- ✅ Treatment response monitoring
- ❌ Pure clinical text analysis

**Critical parameter interaction:**

```python
# Blood tests without data type filter = all tests
config = config_class(
    main_options={
        "bloods": True,
    },
)

# Blood tests with specific panel = filtered extraction
config = config_class(
    main_options={
        "bloods": True,
    },
    data_type_filter_dict={
        "bloods": ["glucose", "hba1c", "creatinine", "lipid"]  # Only these
    },
)
```

**Feature output examples:**
- Without filtering: 50+ columns (all labs)
- With filter: 4 columns (targeted panel)

---

### `drugs` - Medication Prescriptions

**What it does:** Extracts medication records with drug classification.

**When to enable:**
- ✅ Drug effectiveness studies
- ✅ Adverse event detection
- ❌ Diagnostic code-only research

**Important note:** Drug names are normalized to standard codes (ATC/SNOMED).

---

### `diagnostics` - Diagnostic Codes (ICD-10)

**What it does:** Extracts diagnosis codes with temporal patterns.

**When to enable:**
- ✅ Comorbidityindex calculation
- ✅ Disease progression tracking
- ❌ Laboratory-only studies

**Feature engineering:**
- Counts by category (e.g., endocrine, cardiovascular)
- Temporal spacing analysis
- Co-occurrence patterns

---

### `annotations` - MedCAT Clinical Concepts

**What it does:** Applies NLP model to extract clinical concepts from free text.

**When to enable:**
- ✅ Unstructured clinical notes analysis
- ✅ Phenotype extraction from narratives
- ❌ Structured data-only studies (wastes resources)

**Resource requirements:**
- ~2GB model download on first use
- GPU recommended (CPU works but slow)
- Requires `medcat=True` in config

```python
# Basic MedCAT setup
config = config_class(
    main_options={
        "annotations": True,
    },
    medcat=True,
    annot_filter_options={
        "acc": 0.8,  # Minimum confidence
        "types": ["disorder"],  # Only extract disorders
    },
)
```

---

## Time Window Arguments

### `start_date` - Anchor Date

**What it does:** Sets the reference point for time window calculation.

**Common patterns:**

```python
# Case-control study (anchor at diagnosis date)
from datetime import datetime

config = config_class(
    start_date=datetime(2020, 6, 15),  # Single anchor for all patients
)

# Individual patient windows (each has different anchor)
config = config_class(
    individual_patient_window=True,
    start_date=None,  # Ignored when IPW enabled
)
```

**Critical effect:** Changing `start_date` shifts ALL time windows. A 1-year difference in anchor = 1-year shift in extracted data.

---

### `years`, `months`, `days` - Window Duration

**What it does:** Defines the length of the extraction period.

**Behavior examples:**

```python
# Short-term monitoring (30 days before date)
config = config_class(
    start_date=datetime(2020, 1, 1),
    years=0,
    months=0,
    days=30,
    lookback=True,
)

# Longitudinal research (5 years before anchor)
config = config_class(
    start_date=datetime(2020, 1, 1),
    years=5,
    months=0,
    days=0,
    lookback=True,
)

# Forward-looking study (follow-up after date)
config = config_class(
    start_date=datetime(2020, 1, 1),
    years=2,
    months=0,
    days=0,
    lookback=False,  # Extract data AFTER start_date
)
```

**Key insight:** `lookback=True` means "X years BEFORE anchor", `lookback=False` means "X years AFTER anchor".

---

### `individual_patient_window` (IPW) - Patient-Specific Anchors

**What it does:** Allows each patient to have their own anchor date.

**When to use:**
- ✅ Disease progression studies (anchor at diagnosis)
- ✅ Treatment outcome analysis (anchor at treatment start)
- ❌ Cohort summary statistics (use global window)

**Required setup:**

```python
import pandas as pd
from datetime import datetime

# Patient dates file (CSV with columns: client_idcode, anchor_date)
ipw_df = pd.read_csv("patient_anchor_dates.csv")

config = config_class(
    individual_patient_window=True,
    individual_patient_window_df=ipw_df,
    individual_patient_window_start_column_name="anchor_date",
    individual_patient_id_column_name="client_idcode",
    # Window duration (applies to each patient)
    start_date=datetime(2020, 1, 1),  # Placeholder (ignored with IPW)
    years=5,
    lookback=True,
)
```

**How it changes extraction:**
- Patient A diagnosed 2018-03-01 → extracts 2013-03-01 to 2018-03-01
- Patient B diagnosed 2019-07-15 → extracts 2014-07-15 to 2019-07-15

**Warning:** Cannot use with `prefetch_pat_batches=True` (memory constraints).

---

### `global_start_year`, `global_end_year` - Data Range Filter

**What it does:** Pre-filters raw data to specific calendar year range BEFORE time window logic.

**When to use:**
- ✅ Data quality issues (exclude early unreliable records)
- ✅ System migration periods (exclude old system data)
- ❌ Normal use cases (set these only when needed)

```python
# Exclude data before 2015 (system upgrade year)
config = config_class(
    global_start_year=2015,
    global_end_year=2024,  # Current year
)

# Effect with time window:
# start_date=2020-01-01, years=5, lookback=True
# Actual extraction: 2019-01-01 to 2020-01-01 (from DB)
# But DB query only returns records from 2015-2024
```

**Important:** This is a performance optimization. Data outside this range never hits pat2vec processing.

---

## Annotation Filtering Arguments

### `annot_filter_options` - MedCAT Quality Control

**What it does:** Filters extracted concepts by quality and relevance criteria.

> **Known Issue:** The `annot_filter_options` parameter is currently **not
> applied**: the config object only builds `filter_arguments` from the
> built-in defaults when `annot_filter_options` is *omitted*; passing a
> dictionary leaves `filter_arguments` unset, so annotation filtering is
> silently skipped for that run. Until this is fixed, omit the parameter to
> get default filtering, or apply filter dictionaries manually with
> `filter_annot_dataframe()`. The examples below document the filter format.

**Complete parameter reference:**

| Parameter | Type | Default | Purpose | Impact |
|-----------|------|---------|---------|--------|
| `acc` | float | not set by default | Minimum confidence score | Higher = fewer false positives but lower coverage |
| `types` | list[str] | See below | UMLS semantic types to keep | Controls concept category (disorder, substance, etc.) |
| `Time_Value` | list[str] | ["Recent", "Past"] | Temporal context filter | Exclude "Future" concepts if unrealistic |
| `Presence_Value` | list[str] | ["True"] | Negation status filter | Exclude "False" to get only present conditions |
| `Subject_Value` | list[str] | ["Patient"] | Experiencer filter | Exclude "Family" for patient-only data |

**Default UMLS types included:**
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

### Practical Filtering Examples

**1. Research-grade strict filtering (high precision):**

```python
config = config_class(
    main_options={
        # Enable any data sources needed here
    },
    annot_filter_options={
        "acc": 0.9,  # Only top 10% confidence
        "types": ["disorder"],  # Only clinical diagnoses
        "Presence_Value": ["True"],  # Only active conditions
        "Time_Value": ["Recent"],  # Most recent findings only
    },
)
```

**Result:** Smallest, highest-quality subset of raw annotations

---

**2. Balanced clinical analysis:**

```python
config = config_class(
    main_options={
        # Enable any data sources needed here
    },
    annot_filter_options={
        "acc": 0.85,  # Good trade-off
        "types": ["disorder", "substance"],  # Diagnoses + medications
        "Presence_Value": ["True", "False"],  # Include negatives
        "Subject_Value": ["Patient"],
    },
)
```

**Result:** Comprehensive coverage with good quality

---

**3. Exploratory analysis (maximum coverage):**

```python
config = config_class(
    main_options={
        # Enable any data sources needed here
    },
    annot_filter_options={
        "acc": 0.7,  # Lower threshold for sensitivity
        # List every type you want to keep - an empty list [] excludes all
        "types": ["disorder", "substance", "finding", "procedure",
                  "qualifier value", "environment", "observable entity"],
        "Presence_Value": ["True", "False"],  # Keep negated concepts too
        "Time_Value": ["Recent", "Past"],  # Keep all temporal contexts
    },
)
```

**Result:** Largest subset of raw annotations, includes noise

---

### `annot_filter_options` vs `data_type_filter_dict`

| Aspect | annot_filter_options | data_type_filter_dict |
|--------|---------------------|----------------------|
| **When applied** | After MedCAT extraction (concept level) | During data loading (raw record level) |
| **What it filters** | Concept quality/confidence | Data source content |
| **Performance impact** | Minimal (small dataset) | High (fewer records loaded from the database) |
| **When to use** | Quality control | Large cohort optimization |

---

## Storage & Backend Arguments

### `storage_backend` - Data Persistence Method

**Options:**
- `"database"` (default): SQLite/PostgreSQL file-based or server
- `"file"`: Raw CSV files in project directory

**Recommendations:**

```python
# Development / Small studies (<100 patients)
config = config_class(
    storage_backend="database",  # Default, efficient for small data
)

# Production / Large cohorts (>1000 patients)
config = config_class(
    storage_backend="database",
    db_connection_string="sqlite:////mnt/storage/pat2vec.db",  # Explicit path
)

# Multi-user collaboration
config = config_class(
    storage_backend="database",
    db_connection_string="postgresql://user:pass@localhost/pat2vec",
)
```

**Performance comparison (1000 patients, 5 features):**
- Database: ~2GB disk, fast queries
- File: ~5GB disk, slower aggregations

---

### `db_connection_string` - Database Configuration

**SQLite examples:**

```python
# Default (auto-generated path)
config = config_class(proj_name="my_study")

# Custom local database
config = config_class(db_connection_string="sqlite:///path/to/my.db")

# In-memory (fast, loses data on restart)
config = config_class(db_connection_string="sqlite:///:memory:")
```

**PostgreSQL examples:**

```python
# Local server
config = config_class(
    db_connection_string="postgresql://postgres:secret@localhost/pat2vec"
)

# Remote production server
config = config_class(
    db_connection_string="postgresql://app:pass@db.company.com/prod_pat2vec"
)
```

---

## Execution Control Arguments

### `batch_mode` - Memory Optimization

**What it does:** Processes patients in batches instead of loading all into memory.

**When to use:**
- ✅ Large cohorts (>100 patients)
- ✅ Limited RAM environments
- ❌ Small studies (<50 patients)

```python
# Small study (all fit in memory)
config = config_class(
    batch_mode=False,  # Default for small data
    strip_list=True,
)

# Large cohort (needs batching)
config = config_class(
    batch_mode=True,  # Required for scalability
    prefetch_pat_batches=False,  # See below
)
```

---

### `strip_list` - Recovery Support

**What it does:** Skips patients that have already been processed.

**Why enable:**
- Recover from crashes without reprocessing everything
- Add new patients to existing cohort
- Debug specific patients only

**How it works:**

```python
# First run: processes all patients
config = config_class(
    proj_name="study_v1",
    strip_list=True,
)

# Second run (after crash): resumes from where it failed
config = config_class(
    proj_name="study_v1",  # Same project name
    strip_list=True,  # Existing data detected and skipped
)

# Add new patients: process only unprocessed patients
# (patient CSV now has more rows)
```

**Important:** Works with `batch_mode=True` for large studies.

---

### `prefetch_pat_batches` - Memory vs Speed Trade-off

**What it does:** Loads all patient batches into memory before processing.

**Recommendations:**

```python
# Small cohort (<500 patients), fast processing
config = config_class(
    batch_mode=True,
    prefetch_pat_batches=True,  # Load everything at start
)

# Large cohort (>1000 patients) or limited RAM
config = config_class(
    batch_mode=True,
    prefetch_pat_batches=False,  # Stream batches from disk
)
```

**Memory comparison (500 patients, 7 features):**
- `prefetch_pat_batches=True`: ~8GB RAM usage
- `prefetch_pat_batches=False`: ~1.2GB RAM usage

---

### `verbosity` - Logging Detail Level

**Options:** 0-9 (higher = more verbose)

| Level | Output | Use Case |
|-------|--------|----------|
| 0 | Errors only | Production cron jobs |
| 3 | warnings + summary | Normal operation (default) |
| 5 | Detailed progress | Debugging specific issues |
| 7+ | Full trace | Development/bug reporting |

```python
# Development/debug mode
config = config_class(
    verbosity=7,
)

# Production monitoring (email output to log file)
config = config_class(
    verbosity=3,
)

# Silent execution (cron job with file logging only)
config = config_class(
    verbosity=0,
)
```

---

## Cohort Design Arguments

### `use_controls` - Case-Control Studies

**What it does:** Generates control patients matched to cases.

**When to use:**
- ✅ Association studies (cases vs controls)
- ✅ Risk factor analysis
- ❌ Prevalence studies (all patients)

```python
# 1:1 case-control matching
config = config_class(
    treatment_doc_filename="diabetes_cases.csv",  # Case patients
    use_controls=True,
    treatment_control_ratio_n=1,  # 1 control per case
    # Optional: Match on specific criteria
    # match_variables=["age_group", "sex", "index_year"]
)

# 2:1 ratio (2 controls per case)
config = config_class(
    treatment_control_ratio_n=2,
)
```

**What happens internally:**
1. Load case patients from `treatment_doc_filename`
2. Search control pool for each case
3. Match on age, sex, index year
4. Return cases + controls combined

---

### `sample_treatment_docs` - Development Sampling

**What it does:** Process only first N patients (for development/testing).

```python
# Full production run
config = config_class(
    sample_treatment_docs=0,  # 0 = process all
)

# Development mode (test with 10 patients)
config = config_class(
    sample_treatment_docs=10,
)

# Test script optimization
config = config_class(
    sample_treatment_docs=50,  # Quick test before full run
)
```

**Performance benefit:**
- 10 patients: ~30 seconds (full pipeline)
- Full cohort (10,000): ~2 hours

---

## Advanced Configuration Patterns

### Pattern 1: Diabetes Research Study

```python
from datetime import datetime

config = config_class(
    proj_name="diabetes_outcomes_2024",
    # Cohort definition
    treatment_doc_filename="diabetes_cohort.csv",
    # Time window: 5 years before diagnosis
    start_date=datetime(2020, 1, 1),
    years=5,
    lookback=True,
    # diabetes-relevant features
    main_options={
        "demo": True,  # Age, sex, ethnicity
        "bmi": True,  # BMI trajectories
        "bloods": True,  # HbA1c, glucose, lipids
        "drugs": True,  # Antidiabetic medications
        "diagnostics": True,  # Comorbidities
        "smoking": True,  # Risk factor
    },
    # Filter blood tests to diabetes panel
    data_type_filter_dict={
        "bloods": ["glucose", "hba1c", "creatinine", "cholesterol"],
    },
    # Quality annotation filtering
    annot_filter_options={
        "acc": 0.85,
        "types": ["disorder", "substance"],
        "Presence_Value": ["True"],
    },
    # Production settings
    batch_mode=True,
    strip_list=True,
    testing=False,  # Real data
)
```

**Expected output:** ~20-30 feature columns per patient

---

### Pattern 2: Large Cohort (10,000+ patients)

```python
config = config_class(
    proj_name="national_cvd_study",
    treatment_doc_filename="cvd_cases.csv",
    # Optimized time window
    start_date=datetime(2015, 1, 1),
    years=3,
    lookback=True,
    main_options={
        "demo": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
    },
    # Aggressive data filtering
    global_start_year=2015,  # Only reliable data period
    global_end_year=2024,
    data_type_filter_dict={
        "bloods": ["troponin", "bnp", "cholesterol"],
        "drugs": ["aspirin", "statins", "beta_blockers"],
    },
    # Memory optimization for large cohort
    batch_mode=True,
    strip_list=True,
    prefetch_pat_batches=False,  # Stream from disk
    sample_treatment_docs=0,  # All patients
)
```

**Memory considerations:**
- With `prefetch_pat_batches=False`: ~1.5GB RAM
- Processing time: ~4-6 hours on production server

---

### Pattern 3: Single Patient Deep Dive (Clinical Decision Support)

```python
config = config_class(
    proj_name="patient_12345_deep",
    treatment_doc_filename="single_patient.csv",  # One patient
    individual_patient_window=True,
    individual_patient_window_df=pd.DataFrame(
        {"client_idcode": ["12345"], "anchor_date": [datetime(2024, 6, 1)]}
    ),
    lookback=True,
    years=10,  # Longitudinal history
    main_options={
        "all": True,  # Everything except text (too slow)
    },
    annot_filter_options={},
    data_type_filter_dict={},
    batch_mode=False,  # Small dataset, all in memory
)
```

**Expected output:** All available features for single patient

---

## Argument Interactions & Conflicts

### Known Incompatibilities

| Arguments | Conflict | Solution |
|-----------|----------|----------|
| `prefetch_pat_batches=True` + `individual_patient_window=True` | Memory exhaustion on large cohorts | Set `prefetch_pat_batches=False` with IPW |
| `testing=True` + `remote_dump=True` | Testing mode uses dummy data, cannot dump to remote | Disable one or the other |
| `sample_treatment_docs > 0` + `individual_patient_window=True` | Conflicting cohort definitions | Remove sampling for IPW |

**Example fix:**
```python
# ❌ Wrong (causes memory issues)
config = config_class(
    individual_patient_window=True,
    prefetch_pat_batches=True,  # Memory bomb!
)

# ✅ Correct (streams from disk)
config = config_class(
    individual_patient_window=True,
    prefetch_pat_batches=False,
)
```

---

### Recommended Configuration Combinations

**Quick prototype (5 minutes):**
```python
config = config_class(
    proj_name="quick_test",
    treatment_doc_filename="test.csv",
    main_options={
        "demo": True,
        "bloods": True,
    },
    start_date=datetime(2020, 1, 1),
    years=1,
    testing=True,  # Dummy data, no ES needed
)
```

**Production study (100 patients):**
```python
config = config_class(
    batch_mode=True,
    strip_list=True,
    testing=False,
    annot_filter_options={"acc": 0.85},
)
```

**Maximum quality research:**
```python
config = config_class(
    annot_filter_options={"acc": 0.9, "types": ["disorder"]},
    data_type_filter_dict={...},  # Targeted filtering
    testing=False,
)
```

---

## Migration Guide

### config_class Configuration Pattern

The `demo`, `bloods`, and other feature flags must be passed inside a `main_options` dictionary:

```python
# ❌ Wrong - direct kwargs don't work
from pat2vec import config_class

old_config = config_class(
    demo=True,  # This creates an error
    bloods=True,
)

# ✅ Correct - use main_options dict
from pat2vec import config_class

config = config_class(
    main_options={
        "demo": True,
        "bloods": True,
    },
)
```

---

## Next Steps

1. **Test with dummy data first:** Set `testing=True` to avoid ES setup
2. **Start small:** Use `sample_treatment_docs=10` for quick iteration
3. **Check logs:** Set `verbosity=5` during development
4. **Optimize memory:** For >100 patients, always set `batch_mode=True`
5. **Review quality:** Check annotation accuracy with `acc` filter

For usage examples, see:
- [Configuration Guide](index.md) - Basic options reference
- [TUTORIALS-README](../TUTORIALS-README.md) - Step-by-step guides
- [Feature Engineering Tutorial](data-extraction/02-feature-engineering.md)
