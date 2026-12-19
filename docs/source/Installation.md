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

# Elasticsearch cluster hosts - list of URLs
hosts = ["https://localhost:8000"]  # or your cluster URL

# Authentication - choose ONE method:

# Method 1: API Key (uncomment and set)
# api_key = "your_api_key_here"

# Method 2: Basic Auth (uncomment and fill in)
# username = "your_username"
# password = "your_password"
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
python test_setup.py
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
| `ModuleNotFoundError` | Environment not activated | Run `source pat2vec_env_0/bin/activate` (Linux/macOS) or `pat2vec_env_0\Scripts\activate` (Windows) after Step 1; Quick Install users should confirm `pip install pat2vec[all]` completed in their active Python |
| `pip: command not found` | pip not installed | Install Python from python.org with "Add to PATH" checked |
| `Permission denied` during install | Need sudo/root | Use `pip install --user pat2vec[all]` or fix permissions |
| Elasticsearch connection timeout | Wrong credentials/host | Update `credentials.py` and verify Elasticsearch is running |

### Python 3.10 on JupyterHub (if 3.10 isn't available)

If your JupyterHub image only has Python 3.11 (or another version) and you cannot install Python 3.10 yourself, use the dedicated `install_python310.sh` script.

**Target user**: A new, non-technical JupyterHub user whose terminal shows `python3 --version` as 3.11 (or similar), who has been given a Python 3.10 tarball.

**Steps:**

1. **Upload the tarball**: Use the JupyterHub upload button to place `python-3.10.x-linux-*-x64.tar.gz` in `global_files/`, the folder above your `pat2vec/` directory.

2. **Run the installer**:
   ```bash
   cd global_files/pat2vec
   bash install_python310.sh
   ```

3. **Verify installation**:
   ```bash
   python3.10 --version
   ```
   It should print `Python 3.10.x`.

4. **Install pat2vec**: Run the main installer with the `--force` flag (needed if an older `pat2vec_env`, built on 3.11, already exists):
   ```bash
   bash install_pat2vec.sh --proxy --force
   ```
   The output should say `Using Python interpreter: python3.10`.

5. **Refresh and select the kernel**:
   - Refresh your browser
   - Select the `pat2vec_env` kernel in Jupyter

**Troubleshooting:**
- If the tarball isn't found, check it's in `global_files/` or pass the full path as an argument to the script.
- If the container is recreated, re-run `install_python310.sh`. The symlink and ldconfig entry live in the container, but the extracted `python310/` folder persists.
- **Important**: Don't move or rename `global_files/python310/` after creating venvs, because venvs store absolute paths to Python. If moved, re-run `install_python310.sh` (it is safe to re-run), then run `install_pat2vec.sh` with `--force` to rebuild the environment.
- If not running as root, the script prints `export PATH=...` and `export LD_LIBRARY_PATH=...` lines. Use these before running `install_pat2vec.sh`.
- Paste the script contents carefully. Stray Markdown fences (```) in a `.sh` file cause "unexpected EOF" errors, so recommend uploading the file rather than copy-pasting.

For more help, see [Frequently-Asked-Questions](./Frequently-Asked-Questions.md).

---
