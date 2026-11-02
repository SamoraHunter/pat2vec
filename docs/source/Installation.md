# Installation and Setup Guide

This guide provides detailed instructions for installing and configuring `pat2vec`.

## Requirements

**Core Services:**
- **CogStack**: An operational instance for data retrieval.
- **Elasticsearch**: The backend for CogStack.
- **MedCAT**: For medical concept annotation.

**Local Setup:**
- **Python**: Version 3.10 or higher.
- **Virtual Environment**: Requires the `python3-venv` package (or equivalent for your OS).

---

## Installation on Unix/Linux (Recommended)

The `install_pat2vec.sh` script automates the full setup.

**Prerequisites**
- A MedCAT model pack (`.zip` file).
- Your CogStack/Elasticsearch credentials.

**Steps**
1.  **Clone the repository:**
    ```shell
    git clone https://github.com/SamoraHunter/pat2vec.git
    cd pat2vec
    ```

2.  **Run the installation script:**
    ```shell
    chmod +x install_pat2vec.sh
    ./install_pat2vec.sh
    ```
  The script supports several options:
    -   `--proxy`: Use if you are behind a corporate proxy that mirrors Python packages.
    -   `--dev`: Installs development dependencies (e.g., `pytest`, `nbmake`) for running tests.
    -   `--all`: Installs all optional feature dependencies.
    -   `--force`: Removes any existing virtual environment and performs a clean installation.
    -   `--no-clone`: Skips cloning the `snomed_methods` repository if you already have it.

3.  **Activate the environment:**
    ```shell
    source pat2vec_env/bin/activate
    ```

---

## Installation on Windows

1.  **Clone the repository:**
    ```shell
    git clone https://github.com/SamoraHunter/pat2vec.git
    ```

2.  **Run the installation script:**
    This script sets up the Python virtual environment.
    ```shell
    cd pat2vec
    install.bat
    ```

3.  **Activate the environment:**
    ```shell
    pat2vec_env\Scripts\activate
    ```

---

## Post-Installation Configuration

After running the installation script, you must configure your environment.

### 1. Elasticsearch Credentials

Your credentials should be placed in a file named `credentials.py` in the parent directory of your `pat2vec` clone. The `install_pat2vec.sh` script automatically copies a template for you.

**IMPORTANT**: This file contains sensitive information and should **never** be committed to version control.

The structure should look like this:
```
your_project_folder/
├── credentials.py              # <-- MUST EDIT: Your Elasticsearch credentials
├── medcat_models/
│   └── your_model.zip          # <-- MUST ADD: Your MedCAT model pack
└── pat2vec/                    # <-- This repository root
```

---

## Verification: Test Your Setup Before Running Analysis

After installation and configuration, **always verify your setup** before running a full analysis. This section guides you through validation steps.

### Step 1: Import Pat2vec Package

Verify that the package can be imported successfully:

```python
import pat2vec

print(f"✅ pat2vec version {pat2vec.__version__} imported successfully")
```

### Step 2: Verify Elasticsearch Connection

Test your Elasticsearch credentials before running a full pipeline:

```python
from pat2vec.util.config_pat2vec import config_class
from pat2vec.util.credentials import validate_credentials

# Create minimal configuration
config = config_class(
    proj_name="test_connection",
    credentials_path="/path/to/your/credentials.py",  # Update this path
)

# Test connection
if validate_credentials(config):
    print("✅ Elasticsearch connection validated")
else:
    print("❌ Connection failed. Check:")
    print("   - Credentials in credentials.py are correct")
    print("   - Elasticsearch is running at the specified host:port")
    print("   - Network/firewall allows connection")
```

### Step 3: Run a Smoke Test with Dummy Data

Create and verify dummy data to ensure the full pipeline works:

```python
import os
from pat2vec.util.config_pat2vec import config_class
from pat2vec.util.docker_elastic import ElasticContainer
from pat2vec.util.get_dummy_data_cohort_searcher import populate_elastic_with_dummy_data

# Optional: Start local Elasticsearch (for testing)
es_container = ElasticContainer()
if not es_container.start():
    print("⚠️  Skipping Docker setup - using existing Elasticsearch")

# Get test credentials
host, username, password = es_container.get_credentials()

# Set up test configuration
schema_path = os.path.abspath("../test_files/elastic_schemas.json")
config = config_class(
    proj_name="smoke_test",
    credentials_path="/path/to/test/credentials.py",  # Update with actual path
    test_schema_path=schema_path,
    testing=True,
    testing_elastic=True,
    global_start_year=2023,
    global_start_month=1,
    global_end_year=2023,
    global_end_month=12,
)

# Generate dummy patients
patient_ids = populate_elastic_with_dummy_data(config, n_patients=2)
print(f"✅ Generated {len(patient_ids)} test patients: {patient_ids}")

# Verify data exists in Elasticsearch
from pat2vec.cogstack_search_methods import cohort_searcher_no_terms

try:
    # This should return the patients we just created
    search_results = cohort_searcher_no_terms(
        index_name="test_patient_index",
        patient_ids=patient_ids,
        config=config,
    )
    print(f"✅ Successfully queried {len(search_results)} records from Elasticsearch")
except Exception as e:
    print(f"❌ Query failed: {e}")
```

### Step 4: Verify Feature Extraction (Single Patient)

Test extraction on one patient to verify all components work:

```python
from pat2vec.pat2vec_main_methods.main_batch import main_batch
import pandas as pd

# Create a small test cohort
test_cohort = pd.DataFrame({
    "client_idcode": [patient_ids[0]],  # One of the dummy patients
})

# Simple feature list (minimal valid configuration)
config.features = ["demo"]

try:
    # Run extraction for one patient
    main_batch(
        config=config,
        cohort=test_cohort,
    )
    print("✅ Feature extraction successful")

    # Verify output files were created
    output_dir = os.path.join(config.output_dir, "patient_outputs", patient_ids[0])
    if os.path.exists(output_dir):
        files = os.listdir(output_dir)
        print(f"   Output files created: {len(files)}")
    else:
        print("⚠️  Expected output directory not found")

except Exception as e:
    print(f"❌ Extraction failed: {e}")
```

### Step 5: Verify Batch Processing

Test the batch pipeline end-to-end:

```python
from pat2vec.pat2vec_main_methods.main_batch import main_batch
import pandas as pd

# Create a small test cohort with multiple patients
test_cohort = pd.DataFrame({
    "client_idcode": patient_ids,
})

try:
    # Run batch extraction
    main_batch(
        config=config,
        cohort=test_cohort,
    )
    print("✅ Batch processing successful")

except Exception as e:
    print(f"❌ Batch processing failed: {e}")
```

---

## Troubleshooting Verification Failures

| Error/Issue | Likely Cause | Solution |
|-------------|--------------|----------|
| Package import fails | Environment not activated | Run `source pat2vec_env/bin/activate` (Linux/macOS) or `pat2vec_env\Scripts\activate` (Windows) |
| Elasticsearch connection timeout | Wrong host/port in credentials | Update `credentials.py` with correct host and port |
| MedCAT model not found | Model pack missing from `medcat_models/` | Download and copy model to correct directory |
| ModuleNotFoundError: No module named '...' | Dependencies not installed | Re-run installation script with `--dev` flag for dev dependencies |
| Dummy data population hangs | Elasticsearch not accepting connections | Check Elasticsearch logs at `/var/log/elasticsearch/` |

---

## Next Steps

After successful verification:

1. **Review Examples**: Check the [Example Notebooks](../README.md#example-notebooks) section
2. **Build Your Cohort**: Create your real patient cohort CSV file
3. **Run Full Analysis**: Use `example_usage.ipynb` as a template with your data
