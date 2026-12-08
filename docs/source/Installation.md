# Installation

Complete installation guide for pat2vec with quick start, detailed instructions, and verification checklist.

## Quick Install (5 minutes)

### One-Command Install

```bash
pip install pat2vec[all]
```

That's it! This installs:
- Core pat2vec package ✅
- All optional feature modules ✅
- MedCAT support libraries ✅

> ✅ **Next Step**: Proceed to [Verification Checklist](#verification-checklist)

---

## Detailed Install (Step-by-Step)

### Prerequisites

Before installing, ensure you have:

| Requirement | Version | Notes |
|-------------|---------|-------|
| Python | 3.10+ | Check with `python --version` |
| pip | Latest | Update with `pip install --upgrade pip` |
| Virtual Env | Required | python3-venv package |

### Step 1: Create Virtual Environment

```bash
# Run from your project directory
python -m venv pat2vec_env_0

# Activate the environment
source pat2vec_env_0/bin/activate
```

On Windows:
```bash
pat2vec_env_0\Scripts\activate
```

> ✅ **Verify activation**: Prompt should show `(pat2vec_env_0)` prefix

### Step 2: Upgrade pip (Optional but Recommended)

```bash
pip install --upgrade pip
```

### Step 3: Install pat2vec

#### Full Installation (Recommended)

```bash
pip install pat2vec[all]
```

Includes all optional features:
- Blood tests, drugs, diagnostics
- MedCAT for clinical text mining
- Advanced analytics and NLP

#### Minimal Installation

```bash
pip install pat2vec
```
```

### Step 4: Verify Installation

Run the health check:

```python
from pat2vec import check_system

check_system()
```

Expected output shows all checks passing with ✅.

---

## Post-Installation Setup

For production use (real clinical data), configure your environment.

### Project Directory Structure

The installation script sets up this structure in the directory **parent** to your pat2vec clone:

```
your_project_folder/
├── credentials.py              # ← Edit: Your Elasticsearch credentials
├── medcat_models/              # ← Add: Your MedCAT model pack(s)
│   └── your_model.zip
└── pat2vec/                    # ← This repository (cloned separately)
    ├── notebooks/
    │   └── example_usage.ipynb
    └── ...
```

> ℹ️ **Note**: The `install_pat2vec.sh` script automatically creates this structure.

### Configure Elasticsearch Credentials

1. Copy template from pat2vec repo:
```bash
cp pat2vec/config/credentials_template.py credentials.py
```

2. Edit `credentials.py` with your Elasticsearch details:

```python
# DO NOT commit to version control!

elastic_user = "your_username"
elastic_password = "your_password"
 elastic_hosts = "http://localhost:9200"  # or your cluster URL
```

### Add MedCAT Model (Optional)

Store pre-trained MedCAT models in `medcat_models/`:

```bash
# Download model from official sources (e.g., UK NHS models)
cp downloaded_model.zip medcat_models/
```

Use the model in your notebook:
```python
config = config_class(
    proj_name="my_analysis",
    override_medcat_model_path="../medcat_models/desired_model.zip",
)
```

---

## Verification Checklist

Before running your first analysis, verify:

### ✅ Step 1: Import Test

Verify the package loads correctly:

```python
import pat2vec

print(f"✅ pat2vec version {pat2vec.__version__} loaded successfully")
```

### ✅ Step 2: Health Check

Run the built-in health checker:

```python
from pat2vec import check_system

check_system()
```

**Expected output**: All items show ✅ (green checkmarks)

### ✅ Step 3: Test with Dummy Data

Create `test_setup.py`:

```python
from datetime import datetime
from pat2vec import config_class, main

# Configure with testing=True for dummy data
config = config_class(
    treatment_doc_filename="cohort.csv",
    proj_name="verification_test",
    start_date=datetime(2020, 1, 1),
    years=5,
    lookback=True,
    main_options={
        "demo": True,
        "bmi": True,
    },
    testing=True,  # ← Uses synthetic dummy data
)

# Run extraction
pipeline = main(config_obj=config, cogstack=True)

print(f"✅ Successfully processed {len(pipeline.all_patient_list)} patients")
```

Run it:
```bash
pat2vec_env_0/bin/python test_setup.py
```

**Expected output**: No errors and patient count > 0

### ✅ Step 4: (Optional) Full Verification with Elasticsearch

When ready for real data:

1. Set `testing=False` in config
2. Ensure valid `credentials.py` exists
3. Run smoke test notebook: `notebooks/live_example_usage.ipynb`

---

## Next Steps

- 🚀 **[Getting Started](getting-started/index.md)**: Complete 5-minute quickstart guide
- 📖 **[Configuration Guide](configuration/index.md)**: Understand all configuration options
- 💡 **[First Steps](getting-started/first-steps.md)**: Learn key concepts and avoid common mistakes

---

## Troubleshooting

| Error | Likely Cause | Solution |
|-------|--------------|----------|
| `ModuleNotFoundError` | Environment not activated | Run `source pat2vec_env_0/bin/activate` (Linux/macOS) or `pat2vec_env_0\Scripts\activate` (Windows) |
| `pip: command not found` | pip not installed | Install Python from python.org with "Add to PATH" checked |
| `Permission denied` during install | Need sudo/root | Use `pip install --user pat2vec[all]` or fix permissions |
| Elasticsearch connection timeout | Wrong credentials/host | Update `credentials.py` and verify Elasticsearch is running |

For more help, see [Frequently-Asked-Questions](./Frequently-Asked-Questions.md).

---
