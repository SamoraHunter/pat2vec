# Individual Patient Window (IPW) Configuration

## Overview

Individual Patient Window (IPW) mode allows you to analyze patients using their own specific time windows, rather than applying a single global window to all patients. This is particularly useful for:
- Analyzing patients from a clinical event (diagnosis date)
- Studying outcomes over patient-specific follow-up periods
- Case-control studies with matched cohorts

## When to Use IPW

| Scenario | Recommended Setting |
|----------|---------------------|
| Diagnosis-based analysis | `individual_patient_window=True` with diagnosis dates |
| Treatment outcome tracking | Each patient's treatment start date as anchor |
| retrospective cohort study | Patient inclusion dates as anchors |

## Configuration Requirements

IPW requires three additional parameters:

```python
config = config_class(
    proj_name="ipw_study",
    # Enable IPW mode
    individual_patient_window=True,
    # DataFrame with patient IDs and event dates
    individual_patient_window_df=pd.DataFrame(
        {
            "patient_id": ["PAT001", "PAT002", "PAT003"],
            "diagnosis_date": [
                pd.Timestamp("2020-06-15"),
                pd.Timestamp("2021-03-22"),
                pd.Timestamp("2019-11-08"),
            ],
        }
    ),
    # Column name mappings
    individual_patient_id_column_name="patient_id",
    individual_patient_window_start_column_name="diagnosis_date",
)
```

## Common Errors

### Missing DataFrame

**Error:**
```
[PAT2VEC_CONFIG_VALIDATION_ERROR] Individual Patient Window (IPW) mode requires a valid DataFrame with patient windows.
Context: config_field=individual_patient_window_df, issue=DataFrame is missing when IPW mode is enabled
```

**Cause:** You set `individual_patient_window=True` but didn't provide the required `individual_patient_window_df`.

**Solution:**
```python
# ❌ WRONG - Missing dataframe
config = config_class(
    proj_name="missing_ipw",
    individual_patient_window=True,
)

# ✅ CORRECT - Provide DataFrame
import pandas as pd

df = pd.DataFrame(
    {
        "patient_id": ["PAT001", "PAT002", "PAT003"],
        "diagnosis_date": [
            pd.Timestamp("2020-06-15"),
            pd.Timestamp("2021-03-22"),
            pd.Timestamp("2019-11-08"),
        ],
    }
)

config = config_class(
    proj_name="valid_ipw",
    individual_patient_window=True,
    individual_patient_window_df=df,
    individual_patient_id_column_name="patient_id",
    individual_patient_window_start_column_name="diagnosis_date",
)
```

### Incompatible With Prefetch

**Error:**
```
Warning: 'prefetch_pat_batches' is not compatible with 'individual_patient_window'.
```

**Cause:** IPW requires patient-specific time windows calculated at runtime. Prefetching all batches upfront conflicts with this requirement.

**Solution:**
```python
# ❌ WRONG - Cannot use prefetch with IPW
config = config_class(
    proj_name="ipw_prefetch",
    individual_patient_window=True,
    prefetch_pat_batches=True,  # Not compatible!
)

# ✅ CORRECT - Disable prefetch for IPW
config = config_class(
    proj_name="valid_ipw",
    individual_patient_window=True,
    prefetch_pat_batches=False,  # Disabled automatically if you forget
)
```

### Sample Sampling and IPW Incompatibility

**Error:**
```
[PAT2VEC_CONFIG_VALIDATION_ERROR] sample_treatment_docs cannot be used with individual_patient_window
Context: config_field=patient_config.sample_treatment_docs
```

**Cause:** Sampling patients from a global pool doesn't make sense in IPW mode where you need specific patient-defined dates.

**Solution:**
```python
# ❌ WRONG - Cannot sample patients in IPW mode
config = config_class(
    proj_name="ipw_sample",
    individual_patient_window=True,
    individual_patient_window_df=df,
    sample_treatment_docs=100,  # Not compatible with IPW!
)

# ✅ CORRECT - Use full patient list or filter manually
config = config_class(
    proj_name="valid_ipw_full",
    individual_patient_window=True,
    individual_patient_window_df=df,  # Already filtered to your desired cohort
)
```

## DataFrame Requirements

### Required Columns

Your `individual_patient_window_df` must have:

1. **Patient ID column** (configurable via `individual_patient_id_column_name`)
2. **Start date column** (configurable via `individual_patient_window_start_column_name`)

```python
# Example with different column names
df = pd.DataFrame(
    {
        "my_patient_ids": ["PAT001", "PAT002"],
        "event_dates": [pd.Timestamp("2020-01-01"), pd.Timestamp("2021-01-01")],
    }
)

config = config_class(
    proj_name="custom_columns",
    individual_patient_window=True,
    individual_patient_window_df=df,
    individual_patient_id_column_name="my_patient_ids",  # Your column name
    individual_patient_window_start_column_name="event_dates",  # Your date column
)
```

### Date Format

Dates should be Python `datetime` or pandas `Timestamp` objects:

```python
import pandas as pd
from datetime import datetime

# Both formats work:
df = pd.DataFrame(
    {
        "patient_id": ["PAT001", "PAT002"],
        "event_date": [
            pd.Timestamp("2020-06-15"),  # Pandas format
            datetime(2021, 3, 22),  # Python datetime
        ],
    }
)
```

## Time Window Configuration with IPW

```python
from dateutil.relativedelta import relativedelta

config = config_class(
    proj_name="ipw_window",
    individual_patient_window=True,
    individual_patient_window_df=df,
    start_date=pd.Timestamp("2023-01-01"),  # Overridden per patient in IPW mode
    years=2,  # Length of window per patient
    lookback=False,  # Look forward from anchor date
    # Time step for feature vectors (relativedelta, per the parameter type)
    time_window_interval_delta=relativedelta(months=3),
)

# Each patient will have features calculated:
# - Patient 1: diagnosis_date to diagnosis_date + 2 years (every 3 months)
# - Patient 2: diagnosis_date to diagnosis_date + 2 years (every 3 months)
```

## Related Documentation

- [Configuration Guide](../Configuration-Guide.md) - Complete IPW documentation with examples
- [Storage Backend Selection](./StorageBackendError.md) - IPW works with both database and file backends
- [Deployment Mode Configuration](./DeploymentModeError.md) - IPW uses production data by default
