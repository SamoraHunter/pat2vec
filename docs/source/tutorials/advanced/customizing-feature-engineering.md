# Customizing Feature Engineering Methods

This guide explains how to adjust existing pat2vec methods for feature engineering to suit your specific research requirements.

## Learning Objectives

By the end of this guide, you will be able to:

1. Understand the internal structure of(pat2vec get methods
2. Modify parameter configurations without code changes
3. Customize annotation filtering and data preprocessing
4. Extend existing feature calculators with custom aggregations

---

## Overview: How pat2vec Methods Work

pat2vec follows a three-tier architecture for each clinical data type:

```
┌─────────────────────────────────────────────────────────────┐
│                    Tier 1: Search Layer                     │
│  - search_<data_type>() functions                           │
│  - Query Elasticsearch for raw records                      │
│  - Return unprocessed DataFrame                             │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│                 Tier 2: Feature Calculation                 │
│  - calculate_<data_type>_features() functions               │
│  - Aggregate raw data into statistical features             │
│  - Return feature dictionary or DataFrame                   │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│                   Tier 3: Integration Layer                 │
│  - get_<data_type>_features() entry points                  │
│  - Call search + calculate functions                        │
│  - Handle caching and batch processing                      │
└─────────────────────────────────────────────────────────────┘
```

---

## Part 1: Adjusting Annotation Filters

### Understanding Annotation Filter Configuration

Annotation filtering uses a dictionary of filter arguments (`filter_arguments`
on the config object). When `annot_filter_options` is omitted, pat2vec
populates `filter_arguments` with built-in defaults.

> **Known Issue:** The `annot_filter_options` parameter is currently **not
> applied** - passing a dictionary leaves `filter_arguments` unset, so
> annotation filtering is silently skipped for that run. Until this is fixed,
> omit the parameter to get default filtering, or apply filter dictionaries
> manually with `filter_annot_dataframe()` (see Scenario 3 below).

The intended format is:

```python
from pat2vec import config_class

config = config_class(
    proj_name="my_project",
    # Annotation filtering parameters
    annot_filter_options={
        "acc": 0.85,  # Minimum confidence score (0-1)
        "types": ["disorder"],  # List of semantic types
        "Time_Value": ["Recent"],  # Temporal context filters
        "Presence_Value": ["True"],  # Negation status
    },
)
```

### Common Filter Scenarios

**Scenario 1: Broader Concept Coverage**
```python
config = config_class(
    annot_filter_options={
        "acc": 0.7,  # Lower threshold for sensitivity
        # List every type you want to keep; an empty list [] excludes all,
        # and None is not valid
        "types": ["disorder", "substance", "finding", "procedure",
                  "qualifier value", "environment", "observable entity"],
        "Time_Value": ["Recent", "Past"],
        "Presence_Value": ["True", "False"],  # Include negated
    },
)
```

**Scenario 2: High Precision Only**
```python
config = config_class(
    annot_filter_options={
        "acc": 0.95,  # Strict confidence threshold
        "types": ["disorder"],
        "Time_Value": ["Recent"],
        "Presence_Value": ["True"],
    },
)
```

**Scenario 3: Multi-Modal Filtering**
```python
import pandas as pd

from pat2vec import filter_annot_dataframe, get_annotations_by_cui

# Load annotations first. get_annotations_by_cui builds a merged annotations
# file restricted to the given CUI codes and returns its path.
annotations_path = get_annotations_by_cui(
    all_pat_list=["PAT001"],
    config_obj=config,
    cui_list=["19453003"],  # Restrict to specific clinical concepts
)
annotations = pd.read_csv(annotations_path)

# Apply complex filters sequentially
high_confidence = filter_annot_dataframe(
    annotations,
    {"acc": 0.9},
)

only_disorders = filter_annot_dataframe(
    high_confidence,
    {"types": ["disorder", "finding"]},
)

recent_positive = filter_annot_dataframe(
    only_disorders,
    {"Time_Value": ["Recent"], "Presence_Value": ["True"]},
)
```

---

## Part 2: Customizing Feature Calculation

### Understanding Feature Calculator Parameters

Most feature calculators accept these common parameters:

```python
from pat2vec import calculate_bmi_features

features = calculate_bmi_features(
    bmi_sample=bmi_df,
    term_prefix="bmi",  # Prefix for output features
    negate_biochem=False,  # Handle missing data behavior
)
```

### Customizing BMI Feature Engineering

**Default Output:**
```python
# Default calculation
default_features = calculate_bmi_features(
    bmi_df,
    term_prefix="bmi",
)

# Returns:
# {
#     'bmi_mean': 27.3,
#     'bmi_median': 26.8,
#     'bmi_std': 4.2,
#     'bmi_high': 2,
#     'bmi_low': 1,
#     'bmi_extreme': 0,
#     'bmi_max': 35.5,
#     'bmi_min': 18.2,
# }
```

**Custom Aggregation with Additional Statistics:**
```python
import numpy as np
import pandas as pd

# BMI values are stored as text in `observation_valuetext_analysed`
# and timestamps in `observationdocument_recordeddtm`.
def calculate_custom_bmi_features(df, term_prefix="bmi"):
    features = {}
    values = pd.to_numeric(
        df["observation_valuetext_analysed"], errors="coerce"
    ).dropna()

    # Standard statistics
    features[f"{term_prefix}_mean"] = values.mean()
    features[f"{term_prefix}_median"] = values.median()
    features[f"{term_prefix}_std"] = values.std()
    features[f"{term_prefix}_max"] = values.max()
    features[f"{term_prefix}_min"] = values.min()

    # Custom: Trend analysis (slope of linear regression)
    df_sorted = df.sort_values("observationdocument_recordeddtm")
    y_sorted = pd.to_numeric(
        df_sorted["observation_valuetext_analysed"], errors="coerce"
    )
    if len(y_sorted.dropna()) > 1:
        x = list(range(len(df_sorted)))
        slope, _ = np.polyfit(x, y_sorted.fillna(0).values, 1)
        features[f"{term_prefix}_trend_slope"] = slope

    # Custom: Time-weighted average
    if len(values) > 0:
        weights = np.linspace(0.5, 1.5, len(values))
        features[f"{term_prefix}_weighted_avg"] = np.average(
            values, weights=weights
        )

    return features

features = calculate_custom_bmi_features(bmi_df)
```

**Feature Calculator with Custom BMI ranges:**
```python
def calculate_bmi_with_clinical_ranges(df, term_prefix="bmi"):
    """Calculate BMI features with clinical category counting."""
    features = {}

    # Add BMI categories as columns
    def categorize_bmi(value):
        if pd.isna(value):
            return "unknown"
        elif value < 18.5:
            return "underweight"
        elif value < 25:
            return "normal"
        elif value < 30:
            return "overweight"
        else:
            return "obese"

    df["bmi_category"] = pd.to_numeric(
        df["observation_valuetext_analysed"], errors="coerce"
    ).apply(categorize_bmi)

    # Count categories
    category_counts = df["bmi_category"].value_counts().to_dict()
    for category in ["underweight", "normal", "overweight", "obese"]:
        features[f"{term_prefix}_{category}_count"] = category_counts.get(category, 0)

    return features
```

---

## Part 3: Modifying Search Behavior

### Adjusting Time Window Settings

Time windows are configured globally or per-patient:

```python
config = config_class(
    proj_name="my_project",
    # Global time window for all extractions
    global_start_year=2018,
    global_start_month=1,
    global_start_day=1,
    global_end_year=2023,
    global_end_month=12,
    global_end_day=31,
)
```

### Per-Patient Time Windows with IPW (Individual Patient Window)

```python
import pandas as pd

from pat2vec import config_class

# Per-patient window start dates (e.g., diagnosis or index dates)
patient_windows_df = pd.DataFrame(
    {
        "client_idcode": ["PAT001", "PAT002"],
        "window_start": ["2020-03-15", "2021-06-20"],
    }
)

config = config_class(
    proj_name="my_project",
    # Enable patient-specific time windows
    individual_patient_window=True,
    # DataFrame with patient IDs and their individual window start dates
    individual_patient_window_df=patient_windows_df,
    individual_patient_window_start_column_name="window_start",
    individual_patient_id_column_name="client_idcode",
)
```

### Custom Search String Filters

Raw observation data retrieved from the database can be filtered manually
with pandas:

```python
from pat2vec import get_df_from_db

# Load raw bloods for a patient from the database
bloods = get_df_from_db(
    config_obj=config,
    schema="raw_data",
    table="raw_bloods",
    patient_ids=["PAT001"],
)

# Manually filter to specific test types only
glucose_tests = bloods[
    bloods["basicobs_itemname_analysed"].str.contains(
        "glucose", case=False, na=False
    )
]

print(f"Glucose tests: {len(glucose_tests)}")
```

---

## Part 4: Working with Batch vs Non-Batch Modes

### Batch Mode Configuration

Batch mode optimizes performance by pre-fetching data for all patients:

```python
config = config_class(
    proj_name="my_project",
    # Enable batch processing
    batch_mode=True,
    # Storage backend choice
    storage_backend="database",  # or "files"
)
```

### Switching Between Modes

**For Development/Debugging (Non-Batch):**
```python
config = config_class(
    proj_name="my_project",
    batch_mode=False,  # Fetches data individually for each patient
)
```

**For Production/Large Cohorts (Batch):**
```python
config = config_class(
    proj_name="my_project",
    batch_mode=True,
    storage_backend="database",  # Requires database setup
)
```

### Performance Comparison

| Mode | Pros | Cons |
|------|------|------|
| **Non-Batch** | Easy debugging, individual patient control | Slow for large cohorts |
| **Batch (files)** | Faster, reusable batch files | Disk-heavy, hard to debug |
| **Batch (database)** | Fastest, scalable | Requires database infrastructure |

---

## Part 5: Debugging Feature Extraction

### Logging Configuration

Enable verbose logging to trace feature extraction:

```python
import logging

logging.basicConfig(
    level=logging.DEBUG, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
```

### Validating Intermediate Outputs

```python
from pat2vec import calculate_blood_features, get_df_from_db

# Extract raw blood data
raw_bloods = get_df_from_db(
    config_obj=config,
    schema="raw_data",
    table="raw_bloods",
    patient_ids=["PAT001"],
)

print("Raw blood data shape:", raw_bloods.shape)
print("\nFirst 5 rows:")
print(raw_bloods.head())

# Calculate features from raw data
blood_features = calculate_blood_features(blood_sample=raw_bloods)

print("\nCalculated features:")
for feature, value in blood_features.items():
    print(f"  {feature}: {value}")
```

### Common Validation Checks

**Check 1: Verify Time Filtering**
```python
# Ensure time range is applied correctly
print(f"First observation: {raw_bloods['basicobs_entered'].min()}")
print(f"Last observation: {raw_bloods['basicobs_entered'].max()}")

# Compare with config window
print(f"Config start: {config.global_start_year}-{config.global_start_month}")
print(f"Config end: {config.global_end_year}-{config.global_end_month}")
```

**Check 2: Verify Filtering Applied**
```python
filtered = filter_annot_dataframe(annotations, {"acc": 0.85})

# Check if filtering had effect
print(f"Original annotations: {len(annotations)}")
print(f"After filtering: {len(filtered)}")
print(f"Filter out: {len(annotations) - len(filtered)}")

if len(filtered) == 0:
    print("⚠️  Warning: Filter removed all annotations!")
```

**Check 3: Verify Feature Calculation**
```python
# Check for NaN values in feature output
features = calculate_bmi_features(bmi_df)

for feature, value in features.items():
    if pd.isna(value):
        print(f"⚠️  {feature} is NaN - check input data")
```

---

## Part 6: Extending Existing Methods

### Adding a Custom Feature to an Existing Method

**Step 1: Locate the Calculator Function**
```bash
# Find BMI feature calculator
grep -r "def calculate_bmi_features" pat2vec/pat2vec_get_methods/
```

**Step 2: Modify in Your Project (Don't Edit Core Code)**
```python
# Create custom_calculators.py in your project
from pat2vec.pat2vec_get_methods.get_method_bmi import (
    calculate_bmi_features as original_bmi_calculator,
)


def calculate_bmi_features_with_age_adjustment(
    raw_data,
    term_prefix="bmi",
    patient_age=None,
):
    """BMI features adjusted by patient age."""
    features = original_bmi_calculator(raw_data, term_prefix)

    if patient_age is not None:
        # Age-adjusted BMI calculation
        features[f"{term_prefix}_age_adjusted"] = features[f"{term_prefix}_mean"] * (
            1 + 0.01 * patient_age
        )

    return features


# Use custom calculator
features = calculate_bmi_features_with_age_adjustment(
    bmi_df,
    patient_age=65,
)
```

### Creating a Custom get Method Wrapper

```python
from pat2vec import get_df_from_db


def get_custom_bloods(patient_id, config):
    """Get bloods with custom filtering."""
    # Extract raw data
    bloods = get_df_from_db(
        config_obj=config,
        schema="raw_data",
        table="raw_bloods",
        patient_ids=[patient_id],
    )

    # Apply custom filters
    filtered = bloods[
        bloods["basicobs_itemname_analysed"].str.contains(
            "glucose|hba1c|cholesterol", case=False, na=False
        )
    ]

    return filtered


# Use custom method
custom_bloods = get_custom_bloods("PAT001", config)
```

---

## Part 7: Best Practices for Customization

### Pattern 1: Always Preserve Original Method Output Format

```python
# ✅ Good: Return standard format even with custom additions
def calculate_custom_features(df):
    features = {}
    # ... your custom logic
    return features  # Still returns dict, compatible with downstream code


# ❌ Bad: Change output format unexpectedly
def calculate_custom_features_bad(df):
    # Returns DataFrame but callers expect dict
    return pd.DataFrame(features_list)
```

### Pattern 2: Use Descriptive Prefixes

```python
# ✅ Good: Clear prefix indicates origin
features = calculate_bmi_features(bmi_df, term_prefix="admission_bmi")

# ❌ Bad: Ambiguous generic names
features = calculate_bmi_features(bmi_df)  # No indication of context
```

### Pattern 3: Handle Missing Data Gracefully

```python
# ✅ Good: Fallback for missing data
def safe_calculate_features(df):
    if df.empty:
        return {
            "feature_mean": None,
            "feature_count": 0,
        }
    # ... normal calculation


# ❌ Bad: No handling of empty DataFrames
def unsafe_calculate(df):
    return {"mean": df["value"].mean()}  # Fails with empty DataFrame
```

---

## Summary Checklist

When customizing pat2vec methods:

- [ ] Understand the three-tier architecture (Search → Calculate → Integrate)
- [ ] Use `annot_filter_options` for configuration-based filtering
- [ ] Override feature calculators in your project code (don't edit core)
- [ ] Preserve original method output formats for compatibility
- [ ] Enable logging to debug feature extraction issues
- [ ] Validate intermediate outputs with print statements
- [ ] Handle edge cases (empty DataFrames, missing fields)

---

## Related Resources

- **Feature Engineering Tutorial**: `docs/source/tutorials/data-extraction/02-feature-engineering.md`
- **Configuration Guide**: `docs/source/Configuration-Guide.md`
- **Troubleshooting**: `docs/source/tutorials/TROUBLESHOOTING.md`
