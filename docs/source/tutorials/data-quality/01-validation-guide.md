# Data Quality and Validation Guide

## Overview: Ensuring Research-Grade Clinical Data

This guide covers comprehensive data quality procedures for pat2vec outputs, from initial extraction to final ML-ready dataset.

---

## Part 1: Initial Data Quality Assessment

### Checking Data Completeness

```python
import pandas as pd
from pat2vec import config_class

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
key_features = ["age", "bmi", "glucose_mean", "diabetes_flag"]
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

# Check for patient-duplicate records (same patient, same window)
if {"client_idcode", "time_window_start"}.issubset(feature_df.columns):
    potential_dups = feature_df.duplicated(
        subset=["client_idcode", "time_window_start"]
    )
    print(f"Potential duplicate patients: {potential_dups.sum()}")
```

### Data Type Validation

```python
# Check expected data types
expected_types = {
    "age": ["int64", "float64"],
    " bmi": ["int64", "float64"],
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
if "age_mean" in feature_df.columns:
    invalid_ages = feature_df[
        (feature_df["age_mean"] < 0) | (feature_df["age_mean"] > 120)
    ]
    print(f"Patients with implausible ages: {len(invalid_ages)}")

    # Cap extreme values
    feature_df["age_mean"] = feature_df["age_mean"].clip(0, 120)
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


def validate_lab_values(df, test_name_col="test_name", value_col="result_value"):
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


# Apply validation
if {"test_name", "result_value"}.issubset(feature_df.columns):
    lab_flags = validate_lab_values(feature_df)
    print(f"Lab values outside reference ranges: {len(lab_flags)}")
```

---

## Part 4: Temporal Consistency Checks

### Time Window Alignment

```python
# Verify time windows are properly aligned
if {"time_window_start", "time_window_end"}.issubset(feature_df.columns):
    feature_df["start"] = pd.to_datetime(feature_df["time_window_start"])
    feature_df["end"] = pd.to_datetime(feature_df["time_window_end"])

    # Check that end > start for all records
    invalid_windows = feature_df[feature_df["start"] >= feature_df["end"]]
    print(f"Invalid time windows (end <= start): {len(invalid_windows)}")
```

### Record Date Consistency

```python
# Verify clinical event dates fall within patient's observation window
if {"observedwhen", "time_window_start", "time_window_end"}.issubset(
    feature_df.columns
):
    feature_df["event_date"] = pd.to_datetime(feature_df["observedwhen"])

    out_of_range = feature_df[
        (feature_df["event_date"] < feature_df["start"])
        | (feature_df["event_date"] > feature_df["end"])
    ]
    print(f"Events outside observation window: {len(out_of_range)}")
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
# For time series data, use forward fill and backward fill per patient
if "client_idcode" in feature_df.columns:
    feature_df_sorted = feature_df.sort_values(["client_idcode", "time_window_start"])

    # Group by patient and apply temporal imputation
    feature_df_imputed = (
        feature_df_sorted.groupby("client_idcode")
        .apply(lambda group: group.fillna(method="ffill").fillna(method="bfill"))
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
if {"age", "bmi", "glucose_mean"}.issubset(feature_df.columns):
    feature_df_imputed = rf_impute(
        feature_df, target_col="age", feature_cols=["bmi", "glucose_mean"]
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

    if "age_mean" in df.columns:
        invalid_age = df[(df["age_mean"] < 0) | (df["age_mean"] > 120)]
        validity_issues.append(("invalid_age", len(invalid_age)))

    if "bmi_mean" in df.columns:
        invalid_bmi = df[(df["bmi_mean"] < 10) | (df["bmi_mean"] > 60)]
        validity_issues.append(("invalid_bmi", len(invalid_bmi)))

    total_records = len(df)
    validity_score = (
        ((total_records - len(validity_issues)) / total_records) * 100
        if total_records > 0
        else 100
    )
    scores["validity"] = max(0, validity_score)

    # 3. Consistency score (10% weight)
    consistency_issues = df.duplicated(
        subset=["client_idcode", "time_window_start"]
    ).sum()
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
    if "age_mean" in df.columns:
        invalid_age_pct = ((df["age_mean"] < 0) | (df["age_mean"] > 120)).mean() * 100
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
