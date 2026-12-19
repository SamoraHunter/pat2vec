# Data Quality and Validation Guide

## Overview: Ensuring Research-Grade Clinical Data

This guide covers comprehensive data quality procedures for pat2vec outputs, from initial extraction to final ML-ready dataset.

---

## Part 1: Initial Data Quality Assessment

### Checking Data Completeness

```python
import pandas as pd

from pat2vec import config_class, get_all_features

# Load feature matrix
config = config_class(proj_name="my_analysis", storage_backend="database")

feature_df = get_all_features(config)
print(f"Total records: {len(feature_df)}")


# Per-column missing data analysis
def quality_report(df):
    report = pd.DataFrame(
        {
            "total_rows": len(df),
            "num_columns": len(df.columns),
            "missing_total": df.isnull().sum().sum(),
            "percent_missing": (df.isnull().sum().sum() / (len(df) * len(df.columns)))
            * 100,
        },
        index=[0],
    )

    # Per-column metrics
    missing_per_col = pd.DataFrame(
        {
            "count": df.isnull().sum(),
            "percent": df.isnull().mean() * 100,
            "unique_values": df.nunique(),
        }
    )

    return report, missing_per_col.sort_values("percent", ascending=False)


report, per_column = quality_report(feature_df)
print("\nOverall Quality Report:")
print(report.to_string())
```

### Patient Coverage Analysis

```python
# Check how many patients have complete data vs sparse records
patient_record_counts = feature_df.groupby("client_idcode").size()
print(f"Patients with only 1 record: {(patient_record_counts == 1).sum()}")
print(
    f"Patients with 2-5 records: {((patient_record_counts > 1) & (patient_record_counts <= 5)).sum()}"
)
print(f"Patients with 6+ records: {(patient_record_counts > 5).sum()}")

# Check coverage of key features per patient
key_features = ["age", "bmi_mean", "glucose_mean", "diabetes_flag"]
for feature in key_features:
    if feature in feature_df.columns:
        coverage = feature_df[feature].notna() & feature_df.groupby("client_idcode")[
            feature
        ].transform(lambda x: x.notna().any())
        print(f"{feature}: {coverage.sum()} patients with at least one non-null value")
```

---

## Part 2: Data Integrity Checks

### Duplicate Detection

```python
# Check for exact duplicates
duplicate_rows = feature_df.duplicated().sum()
print(f"Exact duplicate rows: {duplicate_rows}")

# Check for exact duplicates, then for patients appearing more than
# once (the feature matrix may hold one row per patient per time window)
print(f"Exact duplicate rows: {feature_df.duplicated().sum()}")
if "client_idcode" in feature_df.columns:
    per_patient = feature_df.groupby("client_idcode").size()
    print(f"Patients with more than one row: {(per_patient > 1).sum()}")
```

### Data Type Validation

```python
# Check expected data types
expected_types = {
    "age": ["int64", "float64"],
    "bmi_mean": ["int64", "float64"],
    "glucose_mean": ["int64", "float64"],
}

for col, expected in expected_types.items():
    if col in feature_df.columns:
        actual_type = str(feature_df[col].dtype)
        print(
            f"{col}: {actual_type} {'✓' if actual_type in expected else '⚠️ Check type'}"
        )
```

---

## Part 3: Clinical Validity Checks

### Age Range Validation

```python
# Patients should not have implausible ages (0-120 years)
if "age" in feature_df.columns:
    invalid_ages = feature_df[(feature_df["age"] < 0) | (feature_df["age"] > 120)]
    print(f"Patients with implausible ages: {len(invalid_ages)}")

    # Cap extreme values
    feature_df["age"] = feature_df["age"].clip(0, 120)
```

### BMI Range Validation

```python
# Valid BMI range: 10-60 kg/m²
if "bmi_mean" in feature_df.columns:
    invalid_bmi = feature_df[
        (feature_df["bmi_mean"] < 10) | (feature_df["bmi_mean"] > 60)
    ]
    print(f"Patients with implausible BMI: {len(invalid_bmi)}")
```

### Lab Value Reference Ranges

```python
# Common reference ranges for lab tests
reference_ranges = {
    "glucose": {"min": 1.0, "max": 50.0},  # mmol/L or mg/dL depending on unit
    "hba1c": {"min": 3.0, "max": 20.0},
    "creatinine": {"min": 0.1, "max": 20.0},
}


def validate_lab_values(
    df,
    test_name_col="basicobs_itemname_analysed",
    value_col="basicobs_value_numeric",
):
    """Flag records outside reference ranges"""
    flagged = []

    for _, row in df.iterrows():
        test_name = str(row[test_name_col]).lower()
        value = row[value_col]

        # Match any lab test
        for test, rng in reference_ranges.items():
            if test in test_name:
                if pd.notna(value) and (value < rng["min"] or value > rng["max"]):
                    flagged.append(
                        {
                            "flag": f"{test}_out_of_range",
                            "value": value,
                            "expected_range": f"{rng['min']}-{rng['max']}",
                        }
                    )

    return pd.DataFrame(flagged) if flagged else pd.DataFrame()


# Apply validation to the raw bloods data — the aggregated feature matrix
# no longer contains per-record lab values
from pat2vec import get_df_from_db

bloods_df = get_df_from_db(
    config_obj=config,
    schema="raw_data",
    table="raw_bloods",
)

if not bloods_df.empty:
    lab_flags = validate_lab_values(bloods_df)
    print(f"Lab values outside reference ranges: {len(lab_flags)}")
```

---

## Part 4: Temporal Consistency Checks

### Record Date Consistency

```python
# Verify clinical event dates in the raw data fall within the
# configured observation window
from pat2vec import get_df_from_db

bloods_df = get_df_from_db(
    config_obj=config,
    schema="raw_data",
    table="raw_bloods",
)

if not bloods_df.empty and "basicobs_entered" in bloods_df.columns:
    event_dates = pd.to_datetime(bloods_df["basicobs_entered"], errors="coerce")
    window_start = pd.Timestamp(
        year=config.global_start_year, month=config.global_start_month, day=1
    )
    window_end = (
        pd.Timestamp(
            year=config.global_end_year, month=config.global_end_month, day=1
        )
        + pd.offsets.MonthEnd(0)
    )
    out_of_range = bloods_df[~event_dates.between(window_start, window_end)]
    print(f"Events outside observation window: {len(out_of_range)}")
```

### Time-Window Columns

```python
# The feature matrix may carry per-window timestamps in columns
# suffixed with "_date_time_stamp" (see extract_datetime_to_column)
ts_cols = [c for c in feature_df.columns if c.endswith("_date_time_stamp")]
print(f"Time-window columns found: {len(ts_cols)}")
```

---

## Part 5: Missing Data Imputation Strategies

### Simple Imputation Methods

```python
from sklearn.impute import SimpleImputer, KNNImputer
import numpy as np

# Identify numeric columns with missing data
numeric_cols = feature_df.select_dtypes(include=["float64", "int64"]).columns
cols_with_missing = [col for col in numeric_cols if feature_df[col].isnull().any()]

print(f"Columns with missing data: {len(cols_with_missing)}")

# Method 1: Mean imputation (simple but can bias distribution)
imputer_mean = SimpleImputer(strategy="mean")
X_imputed_mean = feature_df.copy()
for col in cols_with_missing:
    X_imputed_mean[col] = imputer_mean.fit_transform(feature_df[[col]])

# Method 2: Median imputation (more robust to outliers)
imputer_median = SimpleImputer(strategy="median")

# Method 3: KNN imputation (preserves relationships between features)
knn_imputer = KNNImputer(n_neighbors=5)
X_knn = knn_imputer.fit_transform(feature_df[numeric_cols])
```

### Longitudinal Imputation

```python
# When the matrix holds multiple rows per patient (e.g. one per time
# window), forward/backward fill within each patient
if "client_idcode" in feature_df.columns:
    feature_df_sorted = feature_df.sort_values("client_idcode")

    # Group by patient and apply temporal imputation
    feature_df_imputed = (
        feature_df_sorted.groupby("client_idcode")
        .apply(lambda group: group.ffill().bfill())
        .reset_index(drop=True)
    )

    print(f"Records after temporal imputation: {len(feature_df_imputed)}")
```

### Model-Based Imputation

```python
from sklearn.ensemble import RandomForestRegressor


def rf_impute(df, target_col, feature_cols):
    """Random Forest-based imputation for missing values"""

    # Split into observed and missing
    df_observed = df[df[target_col].notna()]
    df_missing = df[df[target_col].isna()]

    if len(df_missing) == 0:
        return df

    # Train model on observed data
    X_train = df_observed[feature_cols]
    y_train = df_observed[target_col]

    rf = RandomForestRegressor(n_estimators=100, random_state=42)
    rf.fit(X_train, y_train)

    # Predict missing values
    X_predict = df_missing[feature_cols]
    predictions = rf.predict(X_predict)

    # Fill in predictions
    df.loc[df[target_col].isna(), target_col] = predictions

    return df


# Example usage
if {"age", "bmi_mean", "glucose_mean"}.issubset(feature_df.columns):
    feature_df_imputed = rf_impute(
        feature_df, target_col="age", feature_cols=["bmi_mean", "glucose_mean"]
    )
```

---

## Part 6: Data Quality Score Calculation

### Automated Quality Scoring

```python
def calculate_data_quality_score(df, reference_ranges=None):
    """
    Calculate a data quality score for the dataset

    Returns:
        score (0-100), details dictionary
    """
    scores = {}

    # 1. Completeness score (60% weight)
    total_cells = len(df) * len(df.columns)
    missing_cells = df.isnull().sum().sum()
    completeness_score = ((total_cells - missing_cells) / total_cells) * 100
    scores["completeness"] = completeness_score

    # 2. Validity score (30% weight)
    validity_issues = []

    if "age" in df.columns:
        invalid_age = df[(df["age"] < 0) | (df["age"] > 120)]
        validity_issues.append(("invalid_age", len(invalid_age)))

    if "bmi_mean" in df.columns:
        invalid_bmi = df[(df["bmi_mean"] < 10) | (df["bmi_mean"] > 60)]
        validity_issues.append(("invalid_bmi", len(invalid_bmi)))

    total_records = len(df)
    invalid_records = sum(count for _, count in validity_issues)
    validity_score = (
        ((total_records - invalid_records) / total_records) * 100
        if total_records > 0
        else 100
    )
    scores["validity"] = max(0, validity_score)

    # 3. Consistency score (10% weight)
    consistency_issues = df.duplicated().sum()
    consistency_score = (
        ((total_records - consistency_issues) / total_records) * 100
        if total_records > 0
        else 100
    )
    scores["consistency"] = consistency_score

    # Weighted average
    final_score = (
        completeness_score * 0.6 + validity_score * 0.3 + consistency_score * 0.1
    )

    return final_score, {
        "completeness": completeness_score,
        "validity": validity_score,
        "consistency": consistency_score,
        "issues": validity_issues,
    }


# Calculate quality score
quality_score, details = calculate_data_quality_score(feature_df)
print(f"Data Quality Score: {quality_score:.1f}/100")
print(f"Details: {details}")
```

---

## Part 7: Exporting Data Quality Report

### Comprehensive Quality Report

```python
import json
from datetime import datetime


def generate_quality_report(df, output_path="data_quality_report.json"):
    """Generate comprehensive data quality report"""

    report = {
        "generated_at": datetime.now().isoformat(),
        "dataset_info": {
            "total_records": len(df),
            "num_columns": len(df.columns),
            "columns": list(df.columns),
        },
        "completeness": {
            "total_missing_cells": df.isnull().sum().sum(),
            "missing_percentage": (
                df.isnull().sum().sum() / (len(df) * len(df.columns))
            )
            * 100,
        },
        "per_column": {},
        "quality_score": calculate_data_quality_score(df),
    }

    for col in df.columns:
        report["per_column"][col] = {
            "dtype": str(df[col].dtype),
            "null_count": df[col].isnull().sum(),
            "unique_values": df[col].nunique(),
            "mean": df[col].mean() if pd.api.types.is_numeric_dtype(df[col]) else None,
            "std": df[col].std() if pd.api.types.is_numeric_dtype(df[col]) else None,
        }

    with open(output_path, "w") as f:
        json.dump(report, f, indent=2)

    print(f"Quality report saved to: {output_path}")
    return report


# Generate and save report
quality_report = generate_quality_report(feature_df)
```

---

## Part 8: Continuous Monitoring

### Setting Up Data Quality Alerts

```python
def check_data_quality_thresholds(df, thresholds=None):
    """
    Check if data quality meets minimum thresholds

    Args:
        df: DataFrame to check
        thresholds: Dict with 'min_completeness', 'max_missing_pct'

    Returns:
        dict with pass/fail status and details
    """
    if thresholds is None:
        thresholds = {
            "min_completeness": 80,  # Minimum 80% complete
            "max_invalid_age": 5,  # Max 5% invalid ages
            "max_duplicates": 1,  # Max 1% duplicates
        }

    results = {"pass": True, "warnings": [], "failures": []}

    # Check completeness
    total_cells = len(df) * len(df.columns)
    missing_cells = df.isnull().sum().sum()
    completeness = ((total_cells - missing_cells) / total_cells) * 100

    if completeness < thresholds["min_completeness"]:
        results["failures"].append(
            f"Completeness {completeness:.1f}% < {thresholds['min_completeness']}%"
        )
        results["pass"] = False
    else:
        results["warnings"].append(f"Completeness: {completeness:.1f}%")

    # Check for invalid ages
    if "age" in df.columns:
        invalid_age_pct = ((df["age"] < 0) | (df["age"] > 120)).mean() * 100
        if invalid_age_pct > thresholds["max_invalid_age"]:
            results["failures"].append(
                f"Invalid age percentage: {invalid_age_pct:.1f}%"
            )

    return results


# Check quality thresholds
quality_check = check_data_quality_thresholds(feature_df)
print(f"All checks pass: {quality_check['pass']}")
if quality_check["failures"]:
    print("FAILURES:")
    for f in quality_check["failures"]:
        print(f"  - {f}")
```

---

## Next Steps

After data quality assessment:

- **Clean Data**: Apply appropriate imputation strategies
- **Validate Features**: Ensure clinical relevance and correctness
- **Export Cleaned Dataset**: Prepare for ML analysis

### Key Functions Reference
```python
# Load data
feature_df = get_all_features(config)

# Quality assessment
report, per_column = quality_report(feature_df)
score, details = calculate_data_quality_score(feature_df)

# Impute missing values
feature_df_imputed = feature_df.groupby("client_idcode").ffill().bfill()
```
