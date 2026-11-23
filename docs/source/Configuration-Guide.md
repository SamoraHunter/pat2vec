# Comprehensive Configuration Guide for pat2vec

Configuration for pat2vec is managed at multiple levels: during installation, through files in your project directory, and at runtime within your analysis notebooks. This guide provides a detailed overview of all configuration options.

## 1. Installation-Time Configuration

The `install_pat2vec.sh` script prepares your environment. You can customize its behavior with the following command-line flags:

| Flag | Alias | Description |
|------|-------|-------------|
| `--proxy` | `-p` | Configures pip to use a corporate proxy/mirror for installing Python packages. |
| `--dev` | | Installs development dependencies like pytest and nbmake, which are required for running tests and contributing to the project. |
| `--all` | `-a` | Installs all optional dependencies required for every feature extractor. The default "lite" installation only includes core dependencies. |
| `--force` | `-f` | Performs a clean installation by removing any existing pat2vec_env virtual environment. |
| `--no-clone` | | Skips cloning the snomed_methods helper repository. Use this if you already have it. |

### Example Usage

To set up a full development environment behind a corporate proxy, you would run:

```bash
./install_pat2vec.sh --proxy --dev --all
```

## 2. Environment and File-Based Configuration

The installation script sets up a specific directory structure and creates several configuration files that you must edit. The pipeline expects this layout to be in the parent directory of your pat2vec clone.

### Project Directory Structure

```
your_project_folder/
├── credentials.py              # <-- MUST EDIT: Your Elasticsearch credentials
├── medcat_models/
│   └── your_model.zip          # <-- MUST ADD: Your MedCAT model pack
├── snomed_methods/             # <-- Cloned automatically
└── pat2vec/                    # <-- This repository
    └── ...
```

> **Note:** The `install_pat2vec.sh` script also creates a `notebooks/paths.py` file, but it is now recommended to set the MedCAT model path directly in `config_class` using `override_medcat_model_path` for better clarity.

### Key Configuration Files

#### credentials.py

- **Location:** `your_project_folder/credentials.py`
- **Purpose:** Stores your sensitive Elasticsearch credentials (hosts, username, password, api_key).
- **Setup:** The `install_pat2vec.sh` script copies a template to this location. You must edit this file to add your actual credentials. The path to this file can be specified in `config_class` with the `credentials_path` argument.
- **Authentication Methods:** Supports both HTTP basic authentication (username/password) and API key authentication. For API key auth, set `api_key` instead of username/password.
- **Security:** This file is critical and should never be committed to version control.

#### medcat_models/ directory

- **Location:** `your_project_folder/medcat_models/`
- **Purpose:** Stores your pre-trained MedCAT model packs (.zip files) used for clinical text annotation.
- **Setup:** The installation script creates this directory. You must manually place your model pack(s) inside it.

## 3. Runtime Configuration (config_class)

The `config_class` is the central Python object used within your Jupyter notebook (e.g., `example_usage.ipynb`) to control the behavior of a pipeline run. It is highly detailed, allowing for fine-grained control over the entire process.

### Project and Path Configuration

These parameters define the project's file structure and I/O.

- **`proj_name` (str):** The name of your project. This is used to create a root directory for all outputs (e.g., `new_project/`).
- **`suffix` (str):** An optional suffix appended to output sub-folders, allowing you to distinguish between different runs within the same project (e.g., `_run1`).
- **`treatment_doc_filename` (str):** The path to your input CSV file containing the initial patient cohort. This file must contain a column with patient identifiers.
- **`patient_id_column_name` (str):** The name of the column in your cohort CSV that contains the unique patient identifiers (default: `'client_idcode'`).
- **`root_path` (str):** The absolute path to the project's root output directory. If not set, it defaults to `os.getcwd()/proj_name/`.
- **`override_medcat_model_path` (str):** The direct path to the MedCAT model pack (.zip) you want to use. This is the recommended way to specify the model.

### Execution and Operational Control

These flags control how the pipeline runs, its verbosity, and its behavior for testing and performance.

- **`testing` (bool):** Set to `True` to run in testing mode, which uses dummy data generators for rapid debugging. Set to `False` for production runs.
- **`strip_list` (bool):** If `True` (default), the pipeline checks for already processed patients and skips them to avoid redundant work.
- **`verbosity` (int):** Sets the logging level (0-9). A higher number provides more detailed output. 3 is a good default.
- **`random_seed_val` (int):** A seed for random operations to ensure reproducibility.
- **`calculate_vectors` (bool):** If `True` (default), the pipeline generates the final feature vector CSVs. If `False`, it only pre-fetches and saves the raw data batches, which can be useful for debugging the data extraction step.
- **`prefetch_pat_batches` (bool):** If `True`, all raw data for the entire cohort is fetched and stored in memory before processing begins. This can speed up processing but requires significant RAM. It is not compatible with `individual_patient_window`.
- **`merged_batch_processing` (bool):** When enabled, optimizes large cohort runs by merging batches to reduce overhead and improve throughput. Recommended for production environments with very large patient lists.

### Temporal Window Configuration

This is one of the most critical parts of the configuration, defining how patient data is sliced over time.

#### Global Time Windows
Used when all patients are analyzed over the same fixed time period.

- **`start_date` (datetime):** The anchor date for the time window calculation.
- **`years`, `months`, `days` (int):** The total duration of the time window relative to `start_date`.
- **`lookback` (bool):** Determines the direction of the window. If `True` (default), the window extends backward from `start_date`. If `False`, it extends forward.
- **`time_window_interval_delta` (relativedelta):** The step size for each time slice. For example, `relativedelta(months=1)` creates one feature vector per patient per month.

#### Individual Patient Windows (IPW)
Used for patient-specific time windows, typically anchored to a clinical event (e.g., diagnosis date).

- **`individual_patient_window` (bool):** Set to `True` to enable IPW mode.
- **`individual_patient_window_df` (pd.DataFrame):** A DataFrame containing patient IDs and their corresponding event dates.
- **`individual_patient_id_column_name` (str):** The name of the patient ID column in the `individual_patient_window_df`.
- **`individual_patient_window_start_column_name` (str):** The name of the column containing the anchor dates in the `individual_patient_window_df`.

#### Global Data Boundaries
These parameters set the absolute earliest and latest dates for any data retrieval from Elasticsearch, acting as a hard filter.

- **`global_start_year`, `global_start_month`, `global_start_day` (int/str)**
- **`global_end_year`, `global_end_month`, `global_end_day` (int/str)**

### Feature Selection (main_options)

You can precisely control which features are extracted by creating a dictionary and passing it to the `config_class`. Set a feature to `True` to enable it or `False` to disable it.

```python
# 1. Define your feature set
main_options_dict = {
    "demo": True,  # Demographic information
    "bmi": True,  # BMI information
    "bloods": True,  # Blood-related information
    "drugs": True,  # Drug-related information
    "diagnostics": True,  # Diagnostic information
    "core_02": True,  # core_02 information
    "bed": True,  # Bed information
    "vte_status": True,  # VTE status information
    "hosp_site": True,  # Hospital site information
    "core_resus": True,  # Core resuscitation information
    "news": True,  # NEWS (National Early Warning Score)
    "smoking": True,  # Smoking-related information
    "height": True,  # Patient height
    "weight": True,  # Patient weight
    "annotations": True,  # EPR document annotations via MedCAT
    "annotations_mrc": True,  # MRC annotations via MedCAT
    "negated_presence_annotations": False,  # Negated presence annotations
    "appointments": False,  # Appointments information
    "annotations_reports": False,  # Reports information
    "covid": False,  # COVID-19 test results
    "textual_obs": False,  # Textual observations
    "ascribe_translog": True,  # Ascribe translog data from Epic
}
```

### Cohort and Sampling

- **`use_controls` (bool):** If `True`, generates a control group for a case-control study.
- **`treatment_control_ratio_n` (int):** The ratio of control patients to treatment patients (e.g., 2 for a 2:1 ratio).
- **`all_epr_patient_list_path` (str):** Path to a CSV file containing a master list of all possible patient IDs, used for sampling controls.
- **`sample_treatment_docs` (int):** If set to a number greater than 0, a random sample of that size will be taken from the initial cohort. Useful for quick tests.
- **`shuffle_pat_list` (bool):** If `True`, shuffles the final patient list before processing.

### Advanced and Technical Parameters

- **`split_clinical_notes` (bool):** If `True`, the pipeline attempts to parse dates within long clinical notes and split them into smaller, date-stamped documents for more accurate temporal analysis.
- **`add_icd10` / `add_opc4s` (bool):** If `True`, appends linked ICD-10 or OPCS-4 codes to the MedCAT annotation outputs.
### Annotation Filtering Options

The `annot_filter_options` parameter controls how MedCAT annotations are filtered after extraction. This is critical for ensuring high-quality clinical concept data.

#### Complete Filter Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `acc_thresh` (or `Accuracy`) | float | 0.8 | Minimum accuracy score for MedCAT concepts. Lower values include more concepts but may add noise. Higher values filter out uncertain extractions. |
| `types` | list of strings | See defaults below | Filter annotations by MedCAT semantic types. Common types: `"disorder"`, `"substance"`, `"finding"`, `"procedure"`. Use empty list `[]` for no type filtering. |
| `Time_Value` | list of strings | `["Recent", "Past"]` | Filter by temporal context. Valid values: `"Recent"` (within 6 months), `"Past"` (before recent period). Use empty list `[]` for no time filtering. |
| `Presence_Value` | list of strings | `["True"]` | Filter by negation status. `"True"` = concept is present, `"False"` = concept is absent/negated. **Important:** Set to `["True", "False"]` if you want both positive and negative findings. |
| `Subject_Value` | list of strings | `["Patient"]` | Filter by subject. `"Patient"` = patient's condition, `"Family"` = family history. Usually keep as `["Patient"]`. |
| `time_confidence` (or `Time_Confidence`) | float | 0.8 | Minimum confidence that time value extraction is correct. Only increase if you need very high temporal accuracy. |
| `presence_confidence` (or `Presence_Confidence`) | float | 0.8 | Minimum confidence that presence value extraction is correct. |
| `subject_confidence` (or `Subject_Value`) | float | 0.8 | Minimum confidence that subject extraction is correct. |

#### Default Filter Types

If you don't specify `types`, these are the default MedCAT semantic types included:

```python
types = [
    "qualifier value",
    "procedure",
    "substance",
    "finding",
    "environment",
    "disorder",
    "observable entity",
]
```

#### Common Filtering Patterns

**Strict filtering for research (high confidence only):**
```python
config = config_class(
    annot_filter_options={
        "acc_thresh": 0.9,  # Only top 10% most confident extractions
        "types": ["disorder"],  # Only clinical disorders
        "Presence_Value": ["True"],  # Only positive findings
    }
)
```

**Balanced filtering for general analysis:**
```python
config = config_class(
    annot_filter_options={
        "acc_thresh": 0.85,  # Good balance of quality and coverage
        "types": ["disorder", "substance"],  # Disorders + medications
        "Presence_Value": ["True", "False"],  # Include negatives too
    }
)
```

**No temporal filtering (include all time contexts):**
```python
config = config_class(
    annot_filter_options={
        "acc_thresh": 0.8,
        "Time_Value": [],  # No time-based filtering
    }
)
```

Include only negative findings:
```python
config = config_class(
    annot_filter_options={
        "acc_thresh": 0.8,
        "Presence_Value": ["False"],  # Only negated/absent concepts
    }
)
```

**Filter by specific Clinical Terms (CUI codes):**
After initial filtering, you can further filter annotations by specific Concept Unique Identifiers:

```python
from pat2vec import get_annotations_by_cui

annotations_df = get_current_pat_annotations(
    patient_id="PAT001",
    config=config,
)

# Filter for specific clinical concepts
diabetes_concepts = get_annotations_by_cui(
    annot_dataframe=annotations_df,
    cuiList=["E11", " diabetes"],
)
```

- **`annot_filter_options` (dict):** A dictionary to fine-tune MedCAT annotation filtering. See the Annotation Filtering Options section above for complete parameter definitions and usage examples.
### Data Type Filtering

The `data_type_filter_dict` parameter allows you to filter raw data during extraction, reducing memory usage and speeding up processing by loading only the data types you need.

#### Complete Filter Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `filter_term_lists` (or `filter`) | dict per data type | See below | Dictionary mapping data type names to lists of filter terms. Each term list restricts which records are extracted for that data type. |

#### Supported Data Types with Filter Options

**Blood Tests (lab results):**
```python
data_type_filter_dict = {
    "bloods": {
        "filter": ["glucose", "creatinine", "hba1c", "lipid"]  # Only these tests
    }
}
```

**Drugs/Medications:**
```python
data_type_filter_dict = {
    "drugs": {
        "filter": ["metformin", "simvastatin", "ramipril"]  # Only specific drugs
    }
}
```

**Diagnostics/Conditions:**
```python
data_type_filter_dict = {
    "diagnostics": {
        "filter": ["I10", "E11", "J45"]  # ICD-10 codes to include
    }
}
```

**Appointments:**
```python
data_type_filter_dict = {
    "appointments": {
        " ConsultantCode ": ["G2379", "F2481"]  # consultant specialties
    }
}
```

#### Complete Filter Functionality

All data types support filtering by:
1. **Term lists:** Include only records containing specific terms (e.g., drug names, test codes)
2. **Date ranges:** Each data type has associated time fields that can be constrained via the main `start_date` and temporal window parameters
3. **Data-specific filters:** Some data types have additional filtering options:

**Bloods-specific:**
- `test_name`: Filter by specific lab tests
- `lab_code`: Filter by laboratory system codes

**Drugs-specific:**
- `drug_name`: Filter by proprietary/generic drug names
- `drug_category`: Filter by therapeutic category (e.g., "antidiabetics", "statins")

**Diagnostics-specific:**
- `diag_code`: Filter by diagnosis code (ICD-10, OPCS)
- `diag_type`: Filter by diagnostic order type

#### Example Configuration with Data Type Filtering

```python
config = config_class(
    proj_name="diabetes_study",
    # Extract only relevant feature types
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
    },
    # Filter blood tests to diabetes-relevantpanel
    data_type_filter_dict={
        "bloods": {"filter": ["glucose", "hba1c", "creatinine", "egfr", "lipid"]},
        "drugs": {"filter": ["metformin", "empagliflozin", "semaglutide", "insulin"]},
    },
)
```

#### Performance Benefits

Using `data_type_filter_dict` provides significant performance improvements:
- **Memory reduction:** Load only 20-40% of the data when filtering to specific domains
- **Processing speed:** Extracting filtered batches is 3-5x faster for large cohorts
- **Output size:** Feature vectors are smaller and more focused

> **Note:** Data type filters apply at the batch loading stage. They do not affect which features are calculated—only which raw records are loaded into memory.

- **`data_type_filter_dict` (dict):** A dictionary to apply term-based filtering on raw data before feature extraction. See the Data Type Filtering section above for complete parameter definitions and usage examples.
- **`gpu_mem_threshold` (int):** The minimum free GPU memory (in MB) required for MedCAT to be loaded onto a specific GPU.
- **`remote_dump` (bool):** If `True`, saves output files to a remote server via SFTP. Requires hostname, username, and password to be set.

## Advanced Usage: Annotation Functions

### Filtering Annotations by CUI Codes

The `get_annotations_by_cui` function enables efficient filtering of annotations by Concept Unique Identifiers (CUIs) without loading full merged data into RAM:

```python
from pat2vec import get_annotations_by_cui

# Filter annotations for specific clinical concepts
cui_list = ["C0012345", "C0023456"]  # Example CUI codes
merged_df = load_your_merged_data()  # Your merged annotation dataframe

filtered_annots = get_annotations_by_cui(
    annot_dataframe=merged_df,
    cuiList=cui_list,
)
```

### Joining Annotations with Source Documents

The `get_docs_for_annotations` function joins annotations with their source documents for context-aware analysis:

```python
from pat2vec import get_docs_for_annotations

# Get source documents for your annotations
annot_with_docs = get_docs_for_annotations(
    annots=your_annotations_df,
    docs=source_documents_df,
)
```

These advanced functions support targeted retrieval of specific clinical concepts and their corresponding documents, enabling efficient downstream analysis without full data ingestion.

## Common Configuration Examples

### Example 1: Diabetes Management Study

```python
from pat2vec import config_class
import pandas as pd

config = config_class(
    # Project identification
    proj_name="diabetes_management_2024",
    # Cohort input file containing patient IDs and diagnosis dates
    treatment_doc_filename="cohort/diabetes_patients.csv",
    patient_id_column_name="client_idcode",  # Patient ID column name
    # Enable only relevant features for diabetes study
    main_options={
        "demo": True,  # Age, gender, ethnicity
        "bmi": True,  # BMI tracking over time
        "bloods": True,  # Glucose, HbA1c, lipids
        "drugs": True,  # Diabetes medications
        "diagnostics": True,  # Diagnosis codes
        "appointments": True,  # Clinician visits
    },
    # Focus on high-quality annotations for comorbidities
    annot_filter_options={
        "acc_thresh": 0.85,
        "types": ["disorder"],
        "Presence_Value": ["True", "False"],  # Include negatives to track absence
    },
    # Filter blood tests to diabetes-relevant panel only
    data_type_filter_dict={
        "bloods": {
            "filter": [
                "glucose",
                "hba1c",
                "creatinine",
                "egfr",
                "cholesterol",
                "triglycerides",
            ]
        },
        "drugs": {
            "filter": [
                "metformin",
                "empagliflozin",
                "semaglutide",
                "insulin",
                "gliclazide",
            ]
        },
    },
    # Time window: 5 years before to 1 year after diagnosis
    start_date=pd.Timestamp(
        "2019-01-01"
    ),  # Will be overridden by individual patient dates
    years=5,
    lookback=True,  # Look backward from diagnosis date
)
```

### Example 2: Cardiology Outcomes Cohort Study

```python
config = config_class(
    proj_name="cardiology_outcomes",
    # Use a master cohort file
    treatment_doc_filename="cohort/cardiology_cohort.csv",
    # Enable comprehensive cardiovascular feature set
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,  # Lipids, cardiac markers
        "drugs": True,  # Cardiac medications
        "diagnostics": True,  # ICD-10 codes for heart conditions
        "news": True,  # Clinical early warning scores
        "core_02": True,  # Oxygen saturation
        "hosp_site": True,  # Hospital site tracking
    },
    # Broader annotation filtering for comorbidities
    annot_filter_options={
        "acc_thresh": 0.8,
        "types": ["disorder", "substance", "procedure"],
        "Time_Value": [],  # No time filtering - include all historical data
    },
    # Filter to cardiovascular drugs and tests
    data_type_filter_dict={
        "drugs": {
            "filter": [
                "aspirin",
                "clopidogrel",
                "warfarin",
                "atorvastatin",
                "simvastatin",
                "lisinopril",
                "ramipril",
                " carvedilol",
            ]
        },
        "bloods": {"filter": ["troponin", "bnp", "ntproBNP", "cholesterol", "lipid"]},
    },
    # 10-year observation window
    years=10,
)
```

### Example 3: Rapid Prototyping / Quick Test

```python
# Minimal configuration for initial testing
config = config_class(
    proj_name="quick_test",
    treatment_doc_filename="cohort/small_cohort.csv",
    # Only enable fastest features to verify setup
    main_options={
        "demo": True,
        "bmi": False,  # Skip BMI calculations
        "bloods": False,
        "drugs": False,
        "diagnostics": False,
    },
    # Use dummy data generator for instant feedback
    testing=True,  # Generates synthetic patient data
    # Small sample size
    sample_treatment_docs=10,  # Only process first 10 patients
)

# This configuration will:
# - Generate synthetic patients automatically (no Elasticsearch needed)
# - Process only age/gender features (fastest possible extraction)
# - Complete in seconds for instant feedback on setup
```

### Example 4: Large Cohort Production Run

```python
config = config_class(
    proj_name="national_cohort_2024",
    # Large cohort input
    treatment_doc_filename="cohort/national_patients.csv",
    # Enable all features for comprehensive analysis
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
        "annotations": True,  # Full text annotation
        "appointments": True,
        "news": True,
        "smoking": True,
    },
    # High-quality filtering for production research
    annot_filter_options={
        "acc_thresh": 0.9,  # Very strict confidence threshold
        "types": ["disorder", "substance"],
        "Presence_Value": ["True"],  # Positive findings only
        "Time_Value": ["Recent"],  # Most recent clinical concepts only
    },
    # Batch processing optimization for large cohorts
    prefetch_pat_batches=True,  # Fetch all data upfront for speed
    merged_batch_processing=True,  # Merge batches to reduce overhead
    # Set hard boundaries on data range
    global_start_year=2018,
    global_end_year=2024,
    # Longitudinal analysis with monthly steps
    start_date=pd.Timestamp("2023-01-01"),
    years=1,
)
```

### Example 5: Individual Patient Window (IPW) - Diagnosis Anchored

```python
config = config_class(
    proj_name="diagnosis_analysis",
    # Enable individual patient windows mode
    individual_patient_window=True,
    # DataFrame with patient IDs and diagnosis dates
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
    individual_patient_id_column_name="patient_id",
    individual_patient_window_start_column_name="diagnosis_date",
    # Extract features for 6 months before and 2 years after diagnosis
    start_date=pd.Timestamp("2023-01-01"),  # Not used in IPW mode
    years=2,
    lookback=False,  # Look forward from diagnosis
    # 3-month time steps
    time_window_interval_delta=pd.DateOffset(months=3),
    # Enable only needed features for focused analysis
    main_options={
        "demo": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
    },
)
```

## Next Steps

After setting up your configuration:

1. **Validate your config**: Run with `testing=True` and small sample to verify setup
2. **Review logs**: Check verbosity output for any warnings or errors
3. **Scale up**: Increase sample size gradually once validation passes
4. **Monitor resources**: Large cohorts may require increasing RAM allocation

For detailed configuration reference, see the full documentation on all parameters.
