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

## Command-Line Interface (CLI)

pat2vec includes a comprehensive CLI with the following commands:

| Command | Description |
|---------|-------------|
| `run` | Execute a feature extraction workflow from a configuration file |
| `validate` | Validate configuration without executing workflow |
| `migrate` | Apply pending database migrations |
| `status` | Display current system status including database schema version |
| `dry_run` | Preview execution plan without running extraction |
| `changelog` | Generate changelog from git commits since last tag |
| `setup` | Interactive setup wizard for pat2vec configuration |

### CLI Usage Examples

```bash
# Run workflow from JSON/YAML config file
pat2vec run -c path/to/config.json

# Validate configuration only
pat2vec validate -c path/to/config.json

# Check system status
pat2vec status

# Preview execution without running
pat2vec dry_run -c path/to/config.json

# Interactive setup wizard
pat2vec setup --path /path/to/project
```

### CLI Options Reference

#### `run` command options:
- `-c, --config`: Path to configuration file (JSON/YAML) **[required]**
- `-o, --output`: Output path for results
- `-q, --quiet`: Suppress non-critical output

#### `validate` command options:
- `-c, --config`: Path to configuration file (JSON/YAML) **[required]**

#### `migrate` command options:
- `-e, --engine-url`: Database engine URL (default: from environment or config)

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

**What's included in `[all]`:**
- Core package dependencies
- **JupyterLab** - Web-based notebook interface
- **Lifelines** - Survival analysis methods
- **Bokeh** - Interactive visualization
- **Dask** - Parallel computing
- **StatsModels** - Statistical modeling
- **WordCloud** - Text visualization
- And more...

#### Minimal Installation

```bash
pip install pat2vec
```

Add feature groups later:

```bash
# Add development tools
pip install "pat2vec[dev]"

# Add doctype classification (sentence-transformers, hdbscan)
pip install "pat2vec[doctype]"
```

### Step 4: Verify Installation

Run the health check:

```python
from pat2vec import check_system

check_system()
```

Expected output shows all checks passing with ✅.

---
---

## Python API: config_class

For programmatic configuration (e.g., in notebooks or custom scripts), use the `config_class` object:

### Basic Usage

```python
from datetime import datetime
from pat2vec.util.config_pat2vec import config_class
from pat2vec.main_pat2vec import main

# Create configuration
config = config_class(
    treatment_doc_filename="cohort.csv",
    proj_name="my_analysis",

    # Time window settings
    start_date=datetime(2020, 1, 1),
    years=5,
    lookback=True,

    # Feature selection
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": False,
    },

    # Execution mode
    testing=True,  # Use dummy data for testing
    storage_backend="database",
)

# Run extraction
pipeline = main(config_obj=config, cogstack=True)
```

### config_class Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `treatment_doc_filename` | str | `"treatment_docs.csv"` | Patient cohort CSV file path |
| `proj_name` | str | `"new_project"` | Project name for output directories |
| `start_date` | datetime | `datetime(1995, 1, 1)` | Anchor date for time windows |
| `years`, `months`, `days` | int | `0`, `0`, `1` | Time window duration components |
| `lookback` | bool | `True` | If true, look backward from start_date |
| `main_options` | dict | See notes | Feature flags (demo, bmi, bloods, etc.) |
| `testing` | bool | `False` | Use dummy data instead of Elasticsearch |
| `storage_backend` | str | `"database"` | Storage: `'database'` or `'filesystem'` |
| `db_connection_string` | str | auto-generated | Database connection string |
| `sample_treatment_docs` | int | `0` | Sample N patients (0 = all) |
| `batch_mode` | bool | `True` | Enable batch processing mode |
| `prefetch_pat_batches` | bool | `False` | Pre-fetch all data into memory |
| `check_patient_existence` | bool | `True` | Verify patients exist in data sources |

### Advanced Configuration Options

```python
config = config_class(
    # Individual Patient Windows (IPW) for variable start dates
    individual_patient_window=True,
    individual_patient_window_df=pd.DataFrame({
        "client_idcode": ["p1", "p2"],
        "start_date": [datetime(2020, 1, 1), datetime(2021, 6, 1)]
    }),

    # Time window interval for feature vectors
    time_window_interval_delta=relativedelta(years=1),

    # MedCAT NLP configuration
    medcat=True,
    override_medcat_model_path="/path/to/medcat/model.zip",

    # Document anonymization
    anonymize_documents=True,
    anonymization_model_path="/path/to/deid/model.zip",

    # Data filtering
    sample_treatment_docs=100,  # Limit to first 100 patients

    # Database settings
    storage_backend="database",
    db_connection_string="postgresql://user:pass@localhost/dbname",
)
```

For a complete list of parameters, see `pat2vec/util/config_pat2vec.py`.

### Feature Extraction Options (main_options)

Enable features by setting them to `True` in the `main_options` dictionary:

```python
main_options={
    "demo": True,                              # Demographics
    "bmi": True,                               # Body Mass Index measurements
    "bloods": True,                            # Lab blood test results
    "drugs": True,                             # Medication prescriptions
    "diagnostics": True,                       # Diagnostic codes/orders
    "appointments": True,                      # Clinic appointments
    "height": True,                            # Height measurements
    "weight": True,                            # Weight measurements
    "smoking": True,                           # Smoking status
    "vte_status": True,                        # VTE (blood clot) status
    "epic_clinical_notes": True,               # Epic clinical notes
    "epic_imaging_reports": True,              # Imaging reports
    "epic_orders": True,                       # Orders/orders history
    "annotations": True,                       # MedCAT annotations
}
```

---

## Configuration File Support

pat2vec supports both JSON and YAML configuration files for the CLI `run` command.

### Example JSON Configuration

```json
{
  "proj_name": "my_analysis",
  "treatment_doc_filename": "cohort.csv",
  "start_date": {"year": 2020, "month": 1, "day": 1},
  "years": 5,
  "months": 0,
  "days": 1,
  "lookback": true,
  "main_options": {
    "demo": true,
    "bmi": true,
    "bloods": true,
    "drugs": false,
    "diagnostics": true
  },
  "testing": true,
  "storage_backend": "database"
}
```

### Example YAML Configuration

```yaml
proj_name: my_analysis
treatment_doc_filename: cohort.csv
start_date:
  year: 2020
  month: 1
  day: 1
years: 5
months: 0
days: 1
lookback: true
main_options:
  demo: true
  bmi: true
  bloods: true
  drugs: false
  diagnostics: true
testing: true
storage_backend: database
```

### Configuration Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `proj_name` | str | Project name for output directories |
| `treatment_doc_filename` | str | Path to patient cohort CSV file |
| `start_date` | datetime | Anchor date for time windows |
| `years`, `months`, `days` | int | Time window duration components |
| `lookback` | bool | If true, time window looks backward from start_date |
| `main_options` | dict | Feature extraction flags (demo, bmi, bloods, etc.) |
| `testing` | bool | Use dummy data instead of real Elasticsearch |
| `storage_backend` | str | Storage backend: 'database' or 'filesystem' |
| `db_connection_string` | str | Optional database connection string |
| `sample_treatment_docs` | int | Sample N patients from cohort (0 for all) |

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

    demo=True,
    bmi=True,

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

For more help, see [Frequently-Ask ed-Questions.md](./Frequently-Ask ed-Questions.md).

---
