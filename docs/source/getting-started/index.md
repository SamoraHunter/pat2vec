# Getting Started (5 Minutes)

A quick guide to get you from zero to working with pat2vec in under 5 minutes.

## Contents

- [1. Install pat2vec](#1-install-pat2vec)
- [2. Verify Installation](#2-verify-installation)
- [3. Create Your First Cohort](#3-create-your-first-cohort)
- [4. Run Extraction on Dummy Data](#4-run-extraction-on-dummy-data)

---

## 1. Install pat2vec

### Quick Install (Recommended)

```bash
pip install pat2vec[all]
```

> ℹ️ **What gets installed**: Core package + all optional features (bloods, drugs, MedCAT support)

### Alternative: Minimal Install

```bash
pip install pat2vec
```

> ⚠️ **Note**: This installs only core functionality. Add optional features later with:
> ```bash
> pip install "pat2vec[all]"
> ```
> For document type classification support, install the `doctype` extra instead:
> ```bash
> pip install "pat2vec[doctype]"
> ```

---

## 2. Verify Installation

Create a test script `test_pat2vec.py`:

```python
from pat2vec import check_system

check_system()
```

Run it:

```bash
pat2vec_env_0/bin/python test_pat2vec.py
```

✅ **Expected output**: All checks should pass with green ticks (✅)

---

## 3. Create Your First Cohort

Create a CSV file `cohort.csv` with patient IDs:

```csv
client_idcode,dx_date
patient_001,2020-01-15
patient_002,2020-02-20
patient_003,2020-03-25
```

> ✅ **Tip**: The `client_idcode` column name is required. Add other columns like `dx_date` (diagnosis date) for time-aligning data.

---

## 4. Run Extraction on Dummy Data

Create `first_extraction.py`:

```python
from datetime import datetime
from dateutil.relativedelta import relativedelta
from pat2vec import config_class, main

# Configure extraction
config = config_class(
    treatment_doc_filename="cohort.csv",
    proj_name="my_first_analysis",
    # Select data sources (inside main_options dict)
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
    },
    # Time window: 5 years looking back from start_date
    start_date=datetime(2020, 1, 1),
    years=5,
    lookback=True,
    # Use dummy data during testing
    testing=True,  # Set to False when ready for production data
)

# Run extraction
pipeline = main(config_obj=config, cogstack=True)

print(f"✅ Processed {len(pipeline.all_patient_list)} patients")
```

Run it:

```bash
pat2vec_env_0/bin/python first_extraction.py
```

### Verify Output

After running, check the output directory:

```python
import os
from pat2vec.util.helper_functions import get_all_features
import pandas as pd

# Get aggregated features
df = get_all_features(config)

# Save results
df.to_csv("my_first_analysis_results.csv", index=False)
print(f"✅ Results saved. Shape: {df.shape}")
```

---

## What's Next?

- 📖 **[First Steps](./first-steps.md)**: Learn key concepts and common patterns
- ⚙️ **[Configuration Guide](../configuration/index.md)**: Understand all configuration options
- 🔧 **[Installation Guide](../Installation.md)**: Detailed setup instructions

---

## Troubleshooting

| Issue | Solution |
|-------|----------|
| `ModuleNotFoundError` | Ensure virtual environment is activated: `source pat2vec_env_0/bin/activate` |
| `credentials.py not found` | For testing, set `testing=True`. For production, create credentials file per [Installation Guide](../Installation.md) |
| No patients processed | Check CSV column name is exactly `client_idcode` |

See [troubleshooting section in Installation Guide](../Installation.md#troubleshooting-verification-failures) for more help.
