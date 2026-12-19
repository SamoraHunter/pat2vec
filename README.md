[![Documentation Status](https://github.com/SamoraHunter/pat2vec/actions/workflows/docs.yml/badge.svg)](https://samorahunter.github.io/pat2vec/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)

## Table of Contents
- [Overview](#overview)
- [Documentation](#documentation)
- [Example Use Cases](#example-use-cases)
  - [1. Patient-Level Aggregation](#1-patient-level-aggregation)
  - [2. Longitudinal Time Series Construction](#2-longitudinal-time-series-construction)
- [Choosing the Right Notebook](#choosing-the-right-notebook)
- [Requirements](#requirements)
- [Quick Start (5 minutes)](#quick-start-5-minutes)
- [Features](#features)
- [📊 Diagrams](#-diagrams)
  - [System Architecture & Configuration](#system-architecture--configuration)
  - [Data Pipelines](#data-pipelines)
  - [Methods & Post-Processing](#methods--post-processing)
  - [Feature Extraction](#feature-extraction)
- [Installation](#installation)
  - [Windows](#windows)
  - [Unix/Linux](#unixlinux)
  - [Python 3.10 on JupyterHub (if 3.10 isn't available)](#python-310-on-jupyterhub-if-310-isnt-available)
- [Verification](#verification)
- [Public API Reference](#public-api-reference)
- [Example Notebooks](#example-notebooks)
- [Usage](#usage)
- [Building the Documentation](#building-the-documentation)
- [FAQ](#faq)
- [Citation](#citation)
- [Contributing](#contributing)
- [License](#license)


# Overview

This tool converts individual patient records into structured time-interval feature vectors, making them suitable for filtering, aggregation, and assembly into a data matrix **D** for binary classification machine learning tasks.

## Documentation

The full API documentation for `pat2vec` is automatically generated and hosted on GitHub Pages.

<p align="center">
  <a href="https://samorahunter.github.io/pat2vec/" target="_blank">
    <b>📖 View the Live Documentation</b>
  </a>
</p>


## Example Use Cases

### 1. Patient-Level Aggregation
Compute summary statistics (e.g., the mean of *n* variables) for each unique patient, resulting in one row per patient. This is ideal for models requiring a single representation per individual.

### 2. Longitudinal Time Series Construction
Generate a monthly time series for each patient that includes:

- Biochemistry results
- Demographic attributes
- MedCat-derived clinical text annotations

The time series spans up to 25 years retrospectively, aligned to each patient's diagnosis date, enabling a consistent retrospective view across varying start times.

## Choosing the Right Notebook

| Your Need | Recommended Notebook |
|-----------|---------------------|
| **First time using pat2vec** | `quickstart_minimal.ipynb` (5-minute guide) |
| **Production pipeline setup** | `live_example_usage.ipynb` (full clinical data) |
| **Learning the pipeline with synthetic data** | `example_usage.ipynb` (developer reference) |
| **Debugging specific extraction methods** | `notebooks/test/*.ipynb` (method-specific validation tests) |

### Important Notes
- **`quickstart_minimal.ipynb`**: Ideal for first-time users. Provides a complete 5-minute workflow.
- **`live_example_usage.ipynb`**: For production use with real clinical data and Elasticsearch credentials.
- **`example_usage.ipynb`**: Internal developer reference using synthetic dummy data only.
- The example notebooks (`quickstart_minimal.ipynb`, `example_usage.ipynb`, `example_usage_simple.ipynb`) set `testing=True` and run with synthetic dummy data. `live_example_usage.ipynb` is the production template and ships with `user_testing_bool = False`; set it to `True` to try the pipeline with dummy data first.

For more workflows, see:
- [Semantic Search Examples](notebooks/semantic/)
- [Cookbook](notebooks/cookbook/) - Longitudinal cohorts, survival analysis, case-control studies
- [Documentation](https://samorahunter.github.io/pat2vec/Configuration-Guide.html)

## Requirements

**Core Services:**
- **CogStack**: An operational instance for data retrieval. The required client libraries are now bundled with this project.
- **Elasticsearch**: The backend for CogStack.
- **MedCAT**: For medical concept annotation.

**Local Setup:**
- **Python**: Version 3.10 or higher.
- **Virtual Environment**: Requires the `python3-venv` package (or equivalent for your OS).
- For all other Python packages, see `requirements.txt`.

## Quick Start (5 minutes)

### Step 1: Install pat2vec

#### Option A: Full Installation (Recommended)
```bash
pip install pat2vec[all]
```

#### Option B: Minimal Installation
```bash
pip install pat2vec
```

### Step 2: Verify Your Setup

Run the health check to verify everything is configured:

```python
from pat2vec import check_system

check_system()
```

Expected output should show ✅ for all required items.

### Step 3: Configure Patient Cohort

Create a CSV file with patient IDs (required column: `client_idcode`):

```csv
client_idcode,dx_date
patient_001,2020-01-15
patient_002,2020-02-20
patient_003,2020-03-25
```

### Step 4: Extract Features

```python
from datetime import datetime

from pat2vec.util.config_pat2vec import config_class
from pat2vec.main_pat2vec import main
from pat2vec.util.helper_functions import get_all_features

# Configure extraction
config = config_class(
    treatment_doc_filename="cohort.csv",  # Your patient list (used in production mode)
    proj_name="my_analysis",
    # Select data sources using main_options dict
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
    },
    # Time window: 5 years looking back from start_date
    start_date=datetime(2020, 1, 1),
    years=5,
    lookback=True,
    # Ensure global_start_year and global_end_year are set for test mode
    global_start_year=2015,
    global_end_year=2025,
    # Use dummy data during setup/testing
    testing=True,  # Set to False when ready for production data
    # In testing mode the patient list is read from test_data_path.
    # Point it at your cohort CSV so this example works from any directory.
    test_data_path="cohort.csv",
)

pat2vec_obj = main(config_obj=config, cogstack=True)

print(f"Processed {len(pat2vec_obj.all_patient_list)} patients")

# Process each patient in the cohort (REQUIRED - data is only saved when pat_maker(i) is called)
for i in range(len(pat2vec_obj.all_patient_list)):
    pat2vec_obj.pat_maker(i)

print(f"Extracted features for {len(pat2vec_obj.all_patient_list)} patients")

# Get aggregated features from database
df = get_all_features(config)

# Save to CSV
df.to_csv("my_analysis_results.csv", index=False)
print(f"Results saved. Shape: {df.shape}")
```

## Features

`pat2vec` offers a flexible suite of tools for processing and analyzing patient data.

**Patient Processing**
- **Single & Batch Processing**: Process individual patients for detailed analysis or run large batches for cohort-level studies. Includes support for merged batch processing to optimize performance on large datasets.
- **Ascribe Translog Support**: Retrieve medication and translog data from Epic systems with NHS number search support.

**Advanced NLP & Semantic Discovery**
- **Semantic Search & Similarity**: Find medical documents based on meaning using local sentence-transformers embeddings, including hybrid search (Keyword + Semantic).
- **Document Clustering & Classification**: Unsupervised discovery of document families via clustering and supervised/zero-shot classification of clinical text.
- **Deprivation Index Analysis**: Extract UK Index of Multiple Deprivation (IMD) features from patient postcodes using ONS postcode-to-LSOA mapping.

**Patient Data Retrieval**
- **Appointments & Diagnostics**: Retrieve appointment records, diagnostic orders, and clinical observations with temporal filtering.

**Cohort Management**
- **Cohort Search & Creation**: Define and build patient cohorts using flexible search criteria.
- **Automated Control Matching**: Automatically generate random control groups for case-control studies.

**Flexible Feature Engineering**
- **Modular Feature Selection**: Choose from a wide range of feature extractors to build a custom feature space tailored to your research question.
- **Temporal Windowing**: Define precise time windows for data extraction relative to a key event (e.g., diagnosis date), including look-back and look-forward periods.

## 📊 Diagrams

<details>
<summary>Click to view project diagrams</summary>

This project includes a collection of diagrams illustrating the system architecture, data pipelines, and feature extraction workflows. You can view the Mermaid definitions or the rendered diagrams below.

#### 📂 System Architecture & Configuration
| Diagram | Mermaid | Image |
|---|---|---|
| **System Architecture** | [assets/system_architecture.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/system_architecture.mmd) | ![System Architecture](https://github.com/SamoraHunter/pat2vec/blob/main/assets/system_architecture.png) |
| **Configuration** | [assets/config.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/config.mmd) | ![Configuration](https://github.com/SamoraHunter/pat2vec/blob/main/assets/config.svg) |

#### 🛠️ Data Pipelines
| Diagram | Mermaid | Image |
|---|---|---|
| **Data Pipeline** | [assets/data_pipeline.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/data_pipeline.mmd) | ![Data Pipeline](https://github.com/SamoraHunter/pat2vec/blob/main/assets/data_pipeline.png?raw=true) |
| **Main Batch Processing** | [assets/main_batch.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/main_batch.mmd) | ![Main Batch](https://github.com/SamoraHunter/pat2vec/blob/main/assets/main_batch.svg) |
| **Database Architecture** | [assets/database_architecture.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/database_architecture.mmd) | <details><summary>Mermaid source only</summary>No rendered image is available for this diagram. Open the Mermaid source above and render it with a Mermaid viewer or tool.</details> |
| **Database Schema** | [assets/database_schema.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/database_schema.mmd) | ![Database Schema](https://github.com/SamoraHunter/pat2vec/blob/main/assets/database_schema.svg) |
| **Example Ingestion** | [assets/example_ingestion.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/example_ingestion.mmd) | <img src="https://github.com/SamoraHunter/pat2vec/blob/main/assets/example_ingestion.png?raw=true" alt="Example Ingestion" height="400"/> |

#### 🧩 Methods & Post-Processing
| Diagram | Mermaid | Image |
|---|---|---|
| **Methods Annotation** | [assets/methods_annotation.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/methods_annotation.mmd) | ![Methods Annotation](https://github.com/SamoraHunter/pat2vec/blob/main/assets/methods_annotation.png) |
| **Post-Processing Build Methods** | [assets/post_processing_build_methods.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/post_processing_build_methods.mmd) | ![Post-Processing Build Methods](https://github.com/SamoraHunter/pat2vec/blob/main/assets/post_processing_build_methods.svg) |
| **Post-Processing Anonymisation** | [assets/post_processing_anonymisation_high_level.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/post_processing_anonymisation_high_level.mmd) | <details><summary>View Diagram</summary>The Mermaid definition for this diagram is available in the assets directory. Render it locally using a Mermaid viewer or tool.</details> |

#### 🔍 Feature Extraction
| Diagram | Mermaid | Image |
|---|---|---|
| **Ethnicity Abstractor** | [assets/ethnicity_abstractor.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/ethnicity_abstractor.mmd) | ![Ethnicity Abstractor](https://github.com/SamoraHunter/pat2vec/blob/main/assets/ethnicity_abstractor.svg) |
| **Get BMI** | [assets/get_bmi.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_bmi.mmd) | ![Get BMI](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_bmi.svg) |
| **Get Demographics** | [assets/get_demographics.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_demographics.mmd) | ![Get Demographics](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_demographics.svg) |
| **Get Diagnostics** | [assets/get_diagnostics.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_diagnostics.mmd) | ![Get Diagnostics](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_diagnostics.svg) |
| **Get Drugs** | [assets/get_drugs.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_drugs.mmd) | ![Get Drugs](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_drugs.svg) |
| **Get Smoking** | [assets/get_smoking.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_smoking.mmd) | ![Get Smoking](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_smoking.svg) |
| **Get News** | [assets/get_news.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_news.mmd) | ![Get News](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_news.svg) |
| **Get Dummy Data Cohort Searcher** | [assets/get_dummy_data_cohort_searcher.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_dummy_data_cohort_searcher.mmd) | ![Get Dummy Data Cohort Searcher](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_dummy_data_cohort_searcher.svg) |
| **Get Method Bloods** | [assets/get_method_bloods.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_method_bloods.mmd) | ![Get Method Bloods](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_method_bloods.svg) |
| **Get Method Patient Annotations** | [assets/get_method_pat_annotations.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_method_pat_annotations.mmd) | ![Get Method Patient Annotations](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_method_pat_annotations.svg) |
| **Get Treatment Docs (No Terms Fuzzy)** | [assets/get_treatment_docs_by_iterative_multi_term_cohort_searcher_no_terms_fuzzy.mmd](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_treatment_docs_by_iterative_multi_term_cohort_searcher_no_terms_fuzzy.mmd) | ![Get Treatment Docs (No Terms Fuzzy)](https://github.com/SamoraHunter/pat2vec/blob/main/assets/get_treatment_docs_by_iterative_multi_term_cohort_searcher_no_terms_fuzzy.svg) |

</details>

## Installation

### From PyPI (Recommended for Users)

`pat2vec` is published on PyPI and can be used as a library in your Python projects.

1.  **Install the package:**
    ```shell
    pip install pat2vec
    ```

2.  **Install all optional dependencies (for full functionality):**
    ```shell
    pip install pat2vec[all]
    ```

### From Source (For Developers/Contributors)
The following instructions are for setting up a development environment from the source code. For the complete installation reference (including proxy/mirror environment setup and all installer flags), see [INSTALL.md](INSTALL.md).

#### Windows

1.  **Clone the repository:**
    Navigate to the directory where you want to store your projects. It's recommended to have a parent directory to hold `pat2vec` and its related assets.

    ```shell
    git clone https://github.com/SamoraHunter/pat2vec.git
    ```

2.  **Run the installation script:**
    Navigate into the cloned repository and run the batch script. This will create a Python virtual environment, install the project and its dependencies (editable install), and register a Jupyter kernel.

    ```shell
    cd pat2vec
    install.bat
    ```

    The script accepts several flags to customize the installation:
    -   `/p` or `/proxy`: Use if you are behind a corporate proxy.
    -   `/dev`: Installs development dependencies (e.g., `pytest`, `sphinx`).
    -   `/a` or `/all`: Installs all optional feature dependencies.
    -   `/f` or `/force`: Removes any existing virtual environment for a clean install.
    -   `/no-clone`: Skips cloning the `snomed_methods` helper repository.

3.  **Activate the environment:**
    To use the installed packages, activate the virtual environment:
    ```shell
    pat2vec_env\Scripts\activate
    ```

4.  **Set up for your IDE/Notebook:**
    If you are using an IDE like VS Code or a Jupyter Notebook, make sure to select the `pat2vec_env` kernel to run your code.

5.  **Post-Installation Setup:**
    The script sets up the Python environment, but you must manually arrange other project assets. In the parent directory of your `pat2vec` clone, you will need to:
    -   **Clone the helper repository**:
        ```shell
        git clone https://github.com/SamoraHunter/snomed_methods.git
        ```
    -   **Add MedCAT model**: Create a `medcat_models` directory and copy your MedCAT model pack (`.zip`) into it.
    -   **Add credentials**: Create a `credentials.py` file by copying `config/credentials_template.py` from the pat2vec repository. You must populate this file with your Elasticsearch credentials before running an analysis.

    Your final directory structure should look like the one described in the Usage section.

#### Unix/Linux

The `install_pat2vec.sh` script is the recommended way to set up a development environment on Unix-like systems. It automates the full setup, including:
- Creating a Python virtual environment (`pat2vec_env`).
- Installing the project and its Python dependencies (add `--dev` for development and testing tools, or `--all` for all optional dependencies).
- Cloning the `snomed_methods` helper repository.
- Creating required directories and template files (e.g., for MedCAT models and credentials).

**Note**: The script automatically selects Python 3.10 if available on your system, falling back to other versions (3.11, 3.12, etc.) as needed.

To install, clone the repository, navigate into it, and run the script. It must be run from within the `pat2vec` directory:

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

Run `./install_pat2vec.sh --help` for the full list of options (including `--rebuild`, `--name`, `--global-files-dir`, and `--python`).

For example, to install for development behind a proxy:

```shell
./install_pat2vec.sh --proxy --dev
```

The script creates a directory structure in the parent folder of `pat2vec`. After running it, you must perform two manual steps:

-   **Place MedCAT model:** Copy your model pack into the `medcat_models` directory created by the script.
-   **Populate credentials:** Edit the `credentials.py` file (created in the parent directory) and fill in your Elasticsearch connection details. You can use `config/credentials_template.py` as a reference for required fields.

Finally, activate the environment to begin working:

```shell
source pat2vec_env/bin/activate
```

#### Python 3.10 on JupyterHub (if 3.10 isn't available)

If your JupyterHub image only has Python 3.11 (or another version) and you cannot install Python 3.10 yourself, use the dedicated installer script.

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

4. **Install pat2vec**: Run the main installer with the `-f` flag (needed if an older `pat2vec_env`, built on 3.11, already exists):
   ```bash
   bash install_pat2vec.sh --proxy -f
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

## Verification

**Important:** Before running your full analysis, verify your setup with these steps:

1. **Import test**: `import pat2vec; print(pat2vec.__version__)`
2. **Connection test**: Verify Elasticsearch connection in `credentials.py` is valid
3. **Smoke test**: Run a small dummy data test using `notebooks/live_example_usage.ipynb` with `user_testing_bool = True`

See the full [Verification Checklist](docs/source/Installation.md#verification-checklist) for detailed testing procedures.

**Note**: For initial setup testing, use `live_example_usage.ipynb` with `user_testing_bool = True` to run with synthetic dummy data. Only set `testing=False` and configure real Elasticsearch credentials when ready for production.

## Public API Reference

The `pat2vec` package exposes over 1,100 public functions, classes, and constants. The public API is defined in `pat2vec/__init__.py`, which is automatically generated by `generate_init.py`. You can import everything with:

```python
from pat2vec import *
```

**Detailed API Documentation:**
- **Quick Search**: Use `pat2vec.capabilities.find('query')` to search capabilities
- **Full Reference**: See [CAPABILITIES_FULL.md](docs/CAPABILITIES_FULL.md) for complete auto-generated documentation

### Core Modules & Functions

#### Main Entry Points
| Entry Point | Description |
|----------|-------------|
| `main` (class) | Primary pipeline orchestrator. Instantiate with `main(config_obj=config, cogstack=True)` to build the patient list and drive per-patient feature extraction (`pat_maker`) |
| `main_batch()` (function) | Feature extraction for a single patient within a specific time window |

**Full API Reference**: For complete function lists with Elasticsearch index mappings, run:
```python
from pat2vec import capabilities

capabilities.find("get")  # Search for all get_* methods
```

#### Data Retrieval Methods (Get Methods)
Each clinical data type has three related functions: `get_`, `search_`, and `calculate_` variants

| Category | Functions |
|----------|-----------|
| Appointments | `get_appointments`, `get_appointments_features`, `search_appointments` |
| Bloods | `get_current_pat_bloods`, `search_bloods_data` |
| BMI | `get_bmi_features`, `calculate_bmi_features`, `search_bmi_observations` |
| Core 02 | `get_core_02`, `calculate_core_o2_features`, `search_core_o2_observations` |
| Core Resus | `get_core_resus`, `calculate_core_resus_features`, `search_core_resus_observations` |
| Covid | `get_covid`, `calculate_covid_features`, `search_covid` |
| Demographics | `get_demo`, `get_demographics3`, `get_demographics_data`, `search_demographics` |
| Diagnostics | `get_current_pat_diagnostics`, `search_diagnostic_orders` |
| Drugs | `get_current_pat_drugs`, `create_drug_features_dataframe`, `search_drug_orders` |
| Deprivation Index | `get_deprivation_index`, `calculate_deprivation_features`, `search_deprivation` |
| Epic Clinical Notes | `get_epic_clinical_notes`, `search_epic_clinical_notes` |
| Epic Encounters | `get_epic_encounters`, `search_epic_encounters` |
| Epic Imaging Reports | `get_epic_imaging_reports`, `search_epic_imaging_reports` |
| Epic Lab Results | `get_epic_lab_results`, `search_epic_lab_results` |
| Epic Medical History | `get_epic_medical_history`, `search_epic_medical_history` |
| Epic Orders | `get_epic_orders`, `search_epic_orders` |
| Epic Patients | `get_epic_patients`, `search_epic_patients` |
| Height | `get_height_features`, `calculate_height_features`, `search_height_observations` |
| Hospital Site | `get_hosp_site`, `calculate_hospital_site_features`, `search_hospital_site` |
| NEWS | `get_news`, `get_news_features`, `compute_feature_stats`, `search_news_observations` |
| Observations | `get_current_pat_obs` |
| Smoking | `get_current_pat_smoking`, `calculate_smoking_features`, `search_smoking` |
| VTE Status | `get_vte_status`, `calculate_vte_features`, `search_vte` |
| Weight | `get_weight_features`, `calculate_weight_features`, `search_weight_observations` |

#### Batch Processing
| Function | Description |
|----------|-------------|
| `prefetch_batches()` | Pre-fetch data batches efficiently |
| `get_pat_batch_*` functions | Individual batch getters (e.g., `get_pat_batch_demo`, `get_pat_batch_bloods`) |
| `get_merged_pat_batch_*` functions | Merged batch processors for optimized memory usage |

#### Search & Cohort Functions
| Function | Description |
|----------|-------------|
| `cohort_searcher_with_terms_and_search()` | Full-text cohort search with terms and Elasticsearch queries |
| `cohort_searcher_no_terms()` | Cohort search without specific search terms |
| `cohort_searcher_with_terms_and_search_multi()` | Multi-threaded cohort search for large datasets |
| `iterative_multi_term_cohort_searcher_*` | Iterative searches with multiple search terms |
| `check_patients_existence()` | Verify patient IDs exist in database |

#### Utility Functions
| Function | Description |
|----------|-------------|
| `config_class` | Configuration class for pat2vec pipeline settings |
| `setup_logger()` | Initialize logging configuration |
| `get_start_end_year_month()` | Convert date parameters to year/month format |
| `validate_input_dates()` | Validate date range inputs |
| `anonymize_column()` / `deanonymize_column()` | Column-level data anonymization |
| `anonymize_dataframe_quick()` | Fast dataframe anonymization |
| `calculate_interval()` | Calculate time intervals between dates |

### Classes

#### Data Handling & Processing
| Class | Description |
|-------|-------------|
| `config_class` | Main configuration class for pipeline parameters |
| `PathsClass` | Manages file path operations for patient data |
| `BatchConfig` | Configuration for batch processing |
| `CogStack()` | Elasticsearch client wrapper |

#### Anonymization & Security
| Class | Description |
|-------|-------------|
| `DeIdAnonymizer` | Documents anonymization using DeID model |
| `ColumnAnonymizer` | Column-level anonymization with reversible hashing |

#### NLP & Annotation
| Class | Description |
|-------|-------------|
| `EthnicityAbstractor` | Abstract ethnicity from clinical text |
| `DocumentClassifier` | Supervised/zero-shot document classification |
| `DocumentClusterer` | Unsupervised document clustering (discovery) |
| `DocumentSimilarity` | Semantic similarity calculations |

#### Evaluation & Testing
| Class | Description |
|-------|-------------|
| `CohortProfile` | Cohort data profiling and statistics |
| `DataQualityChecker` | Data quality validation and anomaly detection |
| `FeatureSelector` | Feature selection for ML models |
| `TemporalConsistencyChecker` | Temporal data consistency validation |

### Configuration Constants

#### Search Term Constants
| Constant | Use Case |
|----------|----------|
| `SEARCH_TERM_ES`, `SEARCH_TERM_PLAIN` | COVID search terms (Elasticsearch and plain) |
| `VTE_TIME_FIELD` | VTEstatus field for time-based queries |
| `COLUMNS_TO_DROP` | Default columns to exclude from diagnostics processing |

#### Feature Field Definitions
Each data type has a `_FIELDS` constant defining Elasticsearch index fields:

- `APPOINTMENT_FIELDS`, `BLOODS_FIELDS`, `BMI_FIELDS`
- `CORE_O2_FIELDS`, `CORE_RESUS_FIELDS`, `COVID_FIELDS`
- `DEMOGRAPHICS_FIELDS`, `DIAGNOSTICS_FIELDS`, `DRUG_FIELDS`
- `EPIC_CLINICAL_NOTES_FIELDS`, `EPIC_ENCOUNTER_FIELDS`
- `EPIC_IMAGING_REPORTS_FIELDS`, `EPIC_LAB_RESULTS_FIELDS`
- `EPIC_MEDICAL_HISTORY_FIELDS`, `EPIC_ORDERS_FIELDS`
- `HOSP_SITE_FIELDS`, `NEWS_FIELDS`, `SMOKING_FIELDS`
- `VTE_FIELDS`, and more...

### Dummy Data Generation

#### Patient Cohort Generation
| Function | Description |
|----------|-------------|
| `generate_epic_patients_data()` | Generate synthetic patient demographics |
| `populate_elastic_with_dummy_data()` | Complete dummy data population pipeline |

#### Clinical Data Factories
| Category | Functions |
|----------|-----------|
| Appointments | `generate_appointments_data()` |
| Bloods/Labs | `generate_lab_value()`, `generate_lab_panel()` |
| Cohorts | `generate_control_list()`, `analyze_client_codes()` |
| Demographics | `generate_age_with_demographic_weighting()`, `generate_gender_population_balanced()` |
| Observations | `generate_news_data()`, `generate_bmi_data()`, `generate_smoking_data()` |

### Testing Utilities
| Function | Description |
|----------|-------------|
| `read_test_data()` | Load test fixtures for unit tests |

## Example Notebooks

The repository includes multiple notebooks organized by purpose. Choose based on your needs:

### Getting Started (Recommended New Users)
| Notebook | Purpose | Best For |
|----------|---------|----------|
| **`live_example_usage.ipynb`** | Complete pipeline walkthrough with Elasticsearch setup | **Real users with live data** - main production notebook |
| `example_usage.ipynb` | Complete pipeline walkthrough with Elasticsearch setup | **Developers/internal testing only** - synthetic dummy data reference |

### Core Functionality
| Notebook | Purpose | Key Features |
|----------|---------|--------------|
| `example_usage_simple.ipynb` | Simplified pipeline for basic extraction | Quickly extract treatment docs |
| `example_usage_simplified_api.ipynb` | Simplified API usage patterns | Users preferring concise syntax |

### Batch Processing & Cohorts

Note: For cohort building and large-scale studies, see:
- `example_usage.ipynb` - Full pipeline with batch processing examples
- `notebooks/cookbook/longitudinal_cohort.ipynb` - Time-series cohort construction
### Semantic Search & NLP
| Notebook | Purpose | Highlights |
|----------|---------|------------|
| `semantic/semantic_search_demo.ipynb` | Find similar documents by meaning | Medical concept discovery |
| `semantic/concept_search_demo.ipynb` | Search by clinical concepts (SNOMED CT) | ICD/SNOMED-based queries |
| `semantic/hybrid_search_test.ipynb` | Combine keyword + semantic search | Optimized retrieval |
| `semantic/document_type_discovery.ipynb` | Unsupervised document clustering | Unknown document type exploration |

### Specialized Tasks
| Notebook | Purpose | When to Use |
|----------|---------|-------------|
| `example_analysis_missingness.ipynb` | Analyze data quality and missing values | Data profiling |
| `example_ingestion.ipynb` | Ingest custom data into Elasticsearch | Data migration scenarios |
| `notebooks/regex_feature_demo.ipynb` | Regex-based feature extraction | Custom text pattern mining |

### Test Notebooks (Developer-Focused)
| Location | Purpose |
|----------|---------|
| `notebooks/test/*.ipynb` | Individual method validation tests (e.g., `test_bloods_get.ipynb`) |
| Use for: Verifying specific get methods work correctly, debugging data extraction |

### Important Usage Notes

**⚠️ `example_usage.ipynb` is for developers/internal testing only**
- Uses synthetic dummy data generated automatically
- NOT intended for production use with live Elasticsearch clusters
- NOT for users with real credentials
- Serves as a reference implementation and internal validation tool
- May contain hardcoded paths and test-specific configurations

**✅ `live_example_usage.ipynb` is for actual users**
- Designed for production use with real clinical data
- Accepts user-provided Elasticsearch credentials via `credentials.py`
- Supports live cluster connections
- Ships in production mode (`user_testing_bool = False`); set `user_testing_bool = True` and `dummy_medcat_model = True` to run with synthetic dummy data during setup
- For production, keep `user_testing_bool = False`, `dummy_medcat_model = False`, and `user_testing_elastic_bool = False`, and configure real credentials

**Template Usage**: The `example_usage_*.ipynb` notebooks can be used as templates. `quickstart_minimal.ipynb`, `example_usage.ipynb`, and `example_usage_simple.ipynb` set `testing=True`, which simulates your use with dummy data. Set `testing=False`, `dummy_medcat_model=False`, and `testing_elastic=False` to run against live clinical data.

### Testing Mode Configuration Guide

| Config flag (`config_class`) | Notebook variable (`live_example_usage.ipynb`) | Testing mode | Production |
|------------------------------|-----------------------------------------------|--------------|------------|
| `testing` | `user_testing_bool` | `True` | `False` |
| `dummy_medcat_model` | — | `True` | `False` |
| `testing_elastic` | `user_testing_elastic_bool` | `True` | `False` |
| `medcat` | `user_use_medcat_bool` | As needed | `True` (if using NLP) |

`config_class` ships with all testing flags set to `False`. The dummy-data notebooks (`quickstart_minimal.ipynb`, `example_usage.ipynb`, `example_usage_simple.ipynb`) set `testing=True` explicitly; `live_example_usage.ipynb` ships with `user_testing_bool = False`.

**Testing Mode Behavior**:
- Generates synthetic patient data automatically
- Uses a dummy MedCAT model (simulates NLP processing)
- Uses a dummy data searcher when `testing_elastic=False`, so no Elasticsearch connection is made; set `testing_elastic=True` only to run against a test Elasticsearch instance
- No real credentials required

**Production Mode Requirements**:
1. Set the testing flags above to their production values (`testing=False`, `testing_elastic=False`, `dummy_medcat_model=False`; `medcat=True` if using NLP)
2. Create valid `credentials.py` with Elasticsearch connection details
3. Place MedCAT model pack in `medcat_models/` directory (if using NLP)
4. Provide patient cohort CSV file

### Cookbook Examples
| Notebook | Focus Area |
|----------|------------|
| `cookbook/longitudinal_cohort.ipynb` | Time-series cohort construction |
| `cookbook/survival_analysis.ipynb` | Survival analysis workflows |
| `cookbook/case_control_study.ipynb` | Case-control study design |

## Usage

This guide outlines the steps to run a `pat2vec` analysis after completing the installation.

### 1. Finalise Project Setup

Before running an analysis, ensure your project directory is set up correctly. If you used the `install_pat2vec.sh` script, much of this is done for you.

1.  **Populate `credentials.py`**:
    - Copy `config/credentials_template.py` from the pat2vec repository to your project root (alongside the pat2vec and snomed_methods folders)
    - Rename it to `credentials.py`
    - Fill in your Elasticsearch credentials. The template supports two authentication methods; use one:
      ```python
      # Elasticsearch cluster hosts - list of URLs
      hosts = ["https://localhost:8000"]

      # Method 1: API key (uncomment and set)
      # api_key = "your_api_key_here"

      # Method 2: Basic auth (uncomment and fill in)
      # username = "your_username"
      # password = "your_password"
      ```

     Alternatively, authentication details can be supplied through environment variables (`ELASTIC_USERNAME`, `ELASTIC_PASSWORD`, `ELASTIC_API_KEY`, `UMLS_API_KEY`); the cluster `hosts` list must be set in `credentials.py`. See `env.example` for a template.
2.  **Add MedCAT Model**: Copy your MedCAT model pack (`.zip`) into the `medcat_models` directory.

Your final directory structure should look like this:

```
your_project_folder/
├── credentials.py              # <-- Populated with your credentials
├── medcat_models/
│   └── your_model.zip          # <-- Your MedCAT model pack
├── snomed_methods/             # <-- Cloned helper repository
└── pat2vec/                    # <-- This repository
    ├── notebooks/
    │   └── example_usage.ipynb
    └── ...
```

### 2. Prepare Input Data

Create a CSV file containing your patient cohort. This file must include:
- A column named `client_idcode` with unique patient identifiers.
- Any other relevant columns, such as a diagnosis date for aligning time series data.

Place this file in an accessible location, such as a new `data` folder inside `pat2vec/notebooks/`.

### 3. Configure and Run

The `live_example_usage.ipynb` notebook provides a template for running the pipeline.

1.  **Open the Notebook**: Navigate to `pat2vec/notebooks/` and open `live_example_usage.ipynb`.
2.  **Select the Kernel**: Ensure the `pat2vec_env` Jupyter kernel is active.
3.  **Configure the Analysis**: In the notebook, locate the configuration variables at the top. Set:
    - `user_credentials_path`: Path to your `credentials.py` file (e.g., `"../credentials.py"`)
    - Elasticsearch connection details in `credentials.py` (hostname, username, password)
    - Time windows for data extraction
    - Other parameters as needed

    **Testing Mode**: The notebook ships with `user_testing_bool = False` (production mode). For setup and learning, set `user_testing_bool = True` and `dummy_medcat_model = True` to run with synthetic dummy data without connecting to a live cluster. This is ideal for:
    - Initial setup verification
    - Learning the pipeline
    - Development and testing

    **Production Mode**: When ready for production (real clinical data):
    1. Set `user_testing_bool = False`
    2. Set `user_use_medcat_bool = True` and ensure a MedCAT model is available
    3. Ensure `credentials.py` contains valid Elasticsearch credentials
4.  **Run the Pipeline**: Execute the cells in the notebook to process your data.


### 4. Database Backend Configuration

By default, `pat2vec` uses a SQL database (e.g., PostgreSQL, SQLite) for storage.

If no connection string is provided, it defaults to a local SQLite database named `{proj_name}.db` inside your project folder (`{cwd}/{proj_name}/`). In testing mode (`testing=True`), an in-memory SQLite database is used instead.

To use a specific database (e.g. PostgreSQL):

```python
config_obj = config_class(
    # ... other options ...
    storage_backend="database",  # Default is 'database'
    db_connection_string="postgresql://user:password@localhost/pat2vec_db",  # SQLite used by default when not specified
)
```

**Note**: When `db_connection_string` is not provided, the system uses a local SQLite database named `{proj_name}.db` inside your project folder.

### 5. Customizing Elasticsearch Index Names

If your CogStack cluster uses different index names or aliases, you can override pat2vec's default Elasticsearch index mappings without changing code. Copy `index_mappings.yaml.example` to `index_mappings.yaml` and edit it, or set the `PAT2VEC_ELASTIC_INDEX_MAP` environment variable (JSON). See [INDEX_MAPPING_EXAMPLE.md](INDEX_MAPPING_EXAMPLE.md) for the full guide, including the list of overridable method names and their default indices.

### 6. Command-Line Tools

pat2vec includes command-line tools for configuration validation, dry runs, status checks, and CSV primary-key processing. See the [CLI Reference](docs/source/CLI-Reference.md) for usage and current limitations.

## Building the Documentation

This project uses Sphinx to generate documentation from the source code's docstrings.

1.  **Install development dependencies:**
    If you haven't already, run the installation script with the `--dev` flag to install Sphinx and its extensions.
    ```shell
    ./install_pat2vec.sh --dev
    ```

2.  **Activate the virtual environment:**
    ```shell
    source pat2vec_env/bin/activate
    ```

3.  **Build the HTML documentation:**
    Navigate to the `docs/` directory and use the provided `Makefile`.
    ```shell
    cd docs
    make html
    ```

4.  **View the documentation:**
    The generated files will be in `docs/build/html/`. Open `docs/build/html/index.html` in your browser.

## FAQ

For answers to common questions, troubleshooting tips, and more detailed explanations of project concepts, please see our Frequently Asked Questions page.
- [Frequently Asked Questions](./docs/source/Frequently-Asked-Questions.md)

## Citation

If you use `pat2vec` in your research, please cite it. This helps to credit the work and allows others to find the tool.

```bibtex
@software{hunter_pat2vec_2024,
  author = {Hunter, Samora},
  title = {pat2vec: A tool for transforming EHR data into feature vectors for machine learning},
  year = {2024},
  publisher = {GitHub},
  journal = {GitHub repository},
  howpublished = {\url{https://github.com/SamoraHunter/pat2vec}}
}
```

## Contributing

Contributions are welcome! Please see the [Contributing Guide](docs/source/Contributing.md) for development setup, testing instructions, and the pull request process. Bug reports and feature requests can be opened as [GitHub issues](https://github.com/SamoraHunter/pat2vec/issues).

## License
This project is licensed under the MIT License - see [LICENSE.md](LICENSE.md) for details.
