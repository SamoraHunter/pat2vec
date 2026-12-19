# Tutorial 4: Longitudinal Data Construction

## Learning Objectives

By the end of this tutorial, you will be able to:

1. Construct patient-specific time windows based on clinical events
2. Build longitudinal feature matrices with temporal patterns
3. Align data across patients using anchor dates (diagnosis, treatment start)
4. Create monthly/yearly aggregated features for time-series analysis

**Prerequisites:**
- Complete [Tutorial 3](03-batch-processing.md) or have working batch processing
- Understanding of individual patient windows (IPW)

---

## Overview: Time Series in pat2vec

pat2vec supports two temporal approaches:

### Global Windows (All Patients Same Dates)
```
Patient A: Jan 2020 - Dec 2023
Patient B: Jan 2020 - Dec 2023
Patient C: Jan 2020 - Dec 2023
```

### Individual Patient Windows (IPW) - Anchor-Based
```
Patient A: 1 year BEFORE diagnosis      (diagnosis-specific)
Patient B: 6 months AFTER treatment     (treatment-specific)
Patient C: 2 years before death         (mortality anchor)
```

---

## Part 1: Global Time Window Configuration

### Basic Configuration

```python
from pat2vec import config_class
import pandas as pd
from datetime import datetime, timedelta

# Define fixed date range for all patients
config = config_class(
    proj_name="global_window_demo",
    # Global time window (same dates for everyone)
    global_start_year=2018,
    global_start_month=1,
    global_end_year=2023,
    global_end_month=12,
    # Individual patient window parameters
    start_date=datetime(2020, 1, 1),  # Anchor date
    years=5,  # Duration from anchor
    time_window_interval_delta=timedelta(days=365),  # Annual vectors
    main_options={
        "demo": True,
        "bloods": True,
        "drugs": True,
    },
)

print(f"Time window: {config.start_date} + {config.years_years} years")
```

### Custom Time Intervals

```python
# Monthly feature vectors (12 per year)
config.monthly = config_class(
    time_window_interval_delta=timedelta(days=30),  # 30-day windows
    proj_name="monthly_features",
)

# Quarterly feature vectors
config.quarterly = config_class(
    time_window_interval_delta=timedelta(days=91),  # ~3 months
    proj_name="quarterly_features",
)
```

### Extracting Global Window Data

```python
from pat2vec import main, get_all_features

pat2vec_obj = main(config_obj=config)

# Process all patients
for i in range(len(pat2vec_obj.all_patient_list)):
    pat2vec_obj.pat_maker(i)

# Get feature matrix
features_df = get_all_features(config)
print(f"Global window shape: {features_df.shape}")

# Each row represents one time interval
print(f"Columns: {list(features_df.columns[:15])}")
```

---

## Part 2: Individual Patient Windows (IPW)

### Understanding IPW Structure

Each patient can have a unique anchor date:

| Patient | Anchor Event | Date | Time Window |
|---------|--------------|------|-------------|
|PAT001| Diabetes diagnosis | 2020-03-15 | -1 year to +4 years |
|PAT002| First medication | 2021-06-20 | -6 months to +2.5 years |
|PAT003| Hospital admission | 2022-01-10 | -2 years to +3 years |

### Building IPW Dataframe

```python
from pat2vec import build_ipw_dataframe

# Define SNOMED CT codes for anchor events
diagnosis_codes = {
    "Type 2 Diabetes": ["E11", " Diabetes type 2"],
    "Hypertension": ["I10", "high blood pressure"],
}

# Build IPW dataframe from annotations
ipw_df = build_ipw_dataframe(
    annot_filter_arguments={
        "acc": 0.8,
        "types": ["disorder"],
    },
    config_obj=pat2vec_obj.config_obj,
    filter_codes=[123456, 789012],  # SNOMED CT codes for diabetes
    mode="earliest",  # Use first occurrence as anchor date
    include_mct=True,  # Include MedCAT annotations
)

print(f"IPW dataframe shape: {ipw_df.shape}")
print("\nFirst 3 rows:")
print(ipw_df[["client_idcode", "anchor_date"]].head(3))
```

### Alternative: Manual IPW Definition

```python
import pandas as pd

# Create IPW dataframe manually from CSV or SQL query
manual_ipw = pd.DataFrame(
    {
        "client_idcode": ["PAT001", "PAT002", "PAT003"],
        "anchor_date": [
            datetime(2020, 3, 15),  # Diagnosis date
            datetime(2021, 6, 20),  # Treatment start
            datetime(2022, 1, 10),  # Hospital admission
        ],
    }
)

manual_ipw.to_csv("ipw_custom.csv", index=False)

print("Manual IPW file created:")
print(manual_ipw)
```

### Configuring IPW Mode

```python
from pat2vec import config_class

config = config_class(
    proj_name="ipw_analysis",
    # Enable individual patient windows
    individual_patient_window=True,
    # Load the IPW dataframe
    individual_patient_window_df=pd.read_csv("ipw_custom.csv"),
    # Column names in your IPW file
    individual_patient_window_start_column_name="anchor_date",
    individual_patient_id_column_name="client_idcode",
    # Window direction: True = backward from anchor, False = forward
    lookback=True,
    # Windows span: 1 year before (or after) each anchor date
    years=1,
    months=0,
    days=0,
)
```

### Processing with IPW

```python
pat2vec_obj = main(config_obj=config)

for i in range(len(pat2vec_obj.all_patient_list)):
    pat2vec_obj.pat_maker(i)

# Each patient now has one vector per time window from their anchor date
features_ipw = get_all_features(config)
print(f"IPW features shape: {features_ipw.shape}")
```

---

## Part 3: Temporal Feature Engineering

### Extracting Date Information

```python
from pat2vec import extract_datetime_to_column

# Convert timestamp columns to datetime format
features_with_time = extract_datetime_to_column(features_df)

print(f"Features with datetime: {features_with_time.columns[:10]}")
```

### Creating Time-Based Features

```python
import pandas as pd
from dateutil.relativedelta import relativedelta

# Ensure timestamps are datetime type
features_with_time["start_date"] = pd.to_datetime(
    features_with_time["time_window_start"]
)
features_with_time["end_date"] = pd.to_datetime(features_with_time["time_window_end"])

# Calculate time from anchor for each record
features_with_time["days_from_anchor"] = (
    features_with_time["start_date"]
    - features_with_time.apply(
        lambda row: ipw_df.loc[
            ipw_df["client_idcode"] == row["client_idcode"], "anchor_date"
        ].values[0],
        axis=1,
    )
).dt.days
```

### Rolling Window Calculations

```python
# Calculate 6-month rolling averages per patient
patient_features = features_with_time[
    ["client_idcode", "start_date", "glucose_mean"]
].dropna()

patient_features["start_date"] = pd.to_datetime(patient_features["start_date"])
patient_features.set_index("start_date", inplace=True)

# Sort by patient and date
patient_features.sort_values(["client_idcode", "start_date"], inplace=True)

# Rolling 6-month average (180 days)
rolling_avg = patient_features.groupby("client_idcode")["glucose_mean"].transform(
    lambda x: x.rolling("180D").mean()
)

print("Rolling averages calculated")
```

---

## Part 4: Longitudinal Analysis Patterns

### Patient-Level Time Series

```python
from pat2vec import get_df_from_db
import matplotlib.pyplot as plt

# Retrieve longitudinal data from database
bloods_df = get_df_from_db(
    config_obj=config,
    schema="raw_data",
    table="raw_bloods",
    patient_ids=["PAT001"],
)

# Prepare for time series analysis
bloods_df["observed_when"] = pd.to_datetime(bloods_df["basicobs_entered"])
bloods_df.sort_values("observed_when", inplace=True)

# Create monthly aggregates
monthly_avg = (
    bloods_df.groupby(["client_idcode", bloods_df["observed_when"].dt.to_period("M")])[
        "basicobs_value_numeric"
    ]
    .mean()
    .reset_index()
)

print("Monthly averages:")
print(monthly_avg.head(12))
```

### Identifying Temporal Patterns

```python
# Find trends in lab values over time
import numpy as np
from scipy import stats


def calculate_trend(values, dates):
    """Calculate linear trend in values over time"""
    days = (dates - dates.min()).dt.days
    slope, intercept, r_value, p_value, std_err = stats.linregress(days, values)
    return {
        "slope": slope,
        "r_squared": r_value**2,
        "p_value": p_value,
        "trend_direction": "increasing" if slope > 0 else "decreasing",
    }


# Calculate trend for patient's glucose levels
patient_bloods = bloods_df[
    bloods_df["basicobs_itemname_analysed"].str.contains("glucose", case=False, na=False)
]
if len(patient_bloods) >= 3:
    trend_results = calculate_trend(
        patient_bloods["basicobs_value_numeric"].values,
        patient_bloods["observed_when"],
    )

    print(f"Glucose trend: {trend_results['trend_direction']}")
    print(f"Slope: {trend_results['slope']:.4f} units/day")
```

### Event-Triggered Analysis

```python
# Compare data before and after key events (e.g., diagnosis)
def extract_pre_post_period(df, event_date, pre_days=180, post_days=365):
    """Extract time periods relative to event date"""
    df_copy = df.copy()

    # Create reference point as days from event
    df_copy["days_from_event"] = (
        df_copy["observed_when"] - pd.Timestamp(event_date)
    ).dt.days

    pre_event = df_copy[
        (df_copy["days_from_event"] >= -pre_days) & (df_copy["days_from_event"] < 0)
    ]

    post_event = df_copy[
        (df_copy["days_from_event"] >= 0) & (df_copy["days_from_event"] <= post_days)
    ]

    return pre_event, post_event


# Use IPW anchor date as event reference
anchor_date = ipw_df[ipw_df["client_idcode"] == "PAT001"]["anchor_date"].values[0]

pre, post = extract_pre_post_period(bloods_df, anchor_date)

print(f"Pre-event records: {len(pre)}")
print(f"Post-event records: {len(post)}")

# Compare statistics
pre_avg = pre["basicobs_value_numeric"].mean()
post_avg = post["basicobs_value_numeric"].mean()

print(f"\nAverage lab value before event: {pre_avg:.2f}")
print(f"Average lab value after event: {post_avg:.2f}")
print(f"Change: {post_avg - pre_avg:.2f} ({(post_avg - pre_avg) / pre_avg * 100:.1f}%)")
```

---

## Part 5: Cohort-Level Longitudinal Analysis

### Aligning All Patients to Same Time Frame

```python
# Get all patients' longitudinal data aligned to their anchor dates
all_patients_data = []

for patient_id in pat2vec_obj.all_patient_list[:10]:  # Sample for demo
    try:
        bloods = get_df_from_db(
            config_obj=config,
            schema="raw_data",
            table="raw_bloods",
            patient_ids=[patient_id],
        )

        if not bloods.empty and "basicobs_entered" in bloods.columns:
            # Convert to datetime
            bloods["observed_when"] = pd.to_datetime(bloods["basicobs_entered"])

            # Calculate days from patient's anchor
            patient_anchor = ipw_df[ipw_df["client_idcode"] == patient_id][
                "anchor_date"
            ]
            if not patient_anchor.empty:
                reference_date = patient_anchor.values[0]
                bloods["days_from_anchor"] = (
                    bloods["observed_when"] - pd.Timestamp(reference_date)
                ).dt.days

                # Store with patient ID
                all_patients_data.append(
                    bloods[
                        [
                            "client_idcode",
                            "days_from_anchor",
                            "basicobs_itemname_analysed",
                            "basicobs_value_numeric",
                        ]
                    ]
                )

    except Exception as e:
        print(f"Warning: {patient_id} - {e}")

# Combine all patients
longitudinal_df = pd.concat(all_patients_data, ignore_index=True)
print(f"Longitudinal dataset shape: {longitudinal_df.shape}")
```

### Aggregating Across Cohort

```python
# Create cohort-level averages by time from anchor
cohort_avg = (
    longitudinal_df.groupby("days_from_anchor")["basicobs_value_numeric"]
    .agg([("mean", "mean"), ("median", "median"), ("std", "std"), ("count", "size")])
    .reset_index()
)

print("Cohort-level temporal patterns:")
print(cohort_avg.head(12))
```

---

## Part 6: Feature Engineering for Time Series ML

### Creating Lag Features

```python
# Add previous time window values as features
features_ts = features_ipw.copy()
features_ts["glucose_lag_30d"] = features_ts.groupby("client_idcode")[
    "glucose_mean"
].shift(1)
features_ts["glucose_lag_90d"] = features_ts.groupby("client_idcode")[
    "glucose_mean"
].shift(3)

# Calculate change from previous window
features_ts["glucose_change_30d"] = (
    features_ts["glucose_mean"] - features_ts["glucose_lag_30d"]
)
```

### Windowed Feature Aggregation

```python
# Rolling statistics per patient
def add_rolling_features(df, value_col, windows=[7, 30, 90]):
    """Add rolling mean/std for specified window sizes"""
    df_sorted = df.sort_values(["client_idcode", "start_date"])

    results = []
    for patient in df_sorted["client_idcode"].unique():
        pat_data = df_sorted[df_sorted["client_idcode"] == patient].copy()

        for window in windows:
            pat_data[f"{value_col}_rolling_mean_{window}d"] = (
                pat_data[value_col].rolling(window, min_periods=1).mean()
            )
            pat_data[f"{value_col}_rolling_std_{window}d"] = (
                pat_data[value_col].rolling(window, min_periods=1).std()
            )

        results.append(pat_data)

    return pd.concat(results, ignore_index=True)


# Apply to longitudinal features
features_rolled = add_rolling_features(features_ipw, "glucose_mean")
print(f"Features with rolling: {len(features_rolled.columns)} columns")
```

---

## Troubleshooting

### Issue 1: IPW Missing Dates

**Problem**: Some patients don't have anchor dates calculated.

**Solutions**:
- Check SNOMED codes exist in MedCAT annotations
- Lower accuracy threshold (`acc=0.7`)
- Add fallback to global window for those patients

```python
# Identify patients without IPW
missing_ipw = set(pat2vec_obj.all_patient_list) - set(ipw_df["client_idcode"])
print(f"Patients missing anchor dates: {len(missing_ipw)}")
```

### Issue 2: Wrong Time Window Alignment

**Symptom**: Features don't span expected period.

**Solutions**:
- Verify `start_date` + `years/months/days` calculation
- Check `lookback=True/False` setting
- Confirm timezone consistency in dates

---

## Next Steps

After mastering longitudinal data:

- **Tutorial 5**: Machine Learning Dataset Preparation
- [Time Series Documentation](../../README.md#longitudinal-time-series) - Advanced patterns

### Key IPW Functions Reference
```python
build_ipw_dataframe(
    config_obj=config,
    filter_codes=[SNOMED_CODES],
    mode="earliest" | "latest",
)

config_class(
    individual_patient_window=True,
    individual_patient_window_df=df,
    individual_patient_window_start_column_name="anchor_date",
    lookback=False,  # False = forward from anchor
)
```
