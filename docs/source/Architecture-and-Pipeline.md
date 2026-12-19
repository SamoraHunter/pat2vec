# pat2vec Architecture & Data Processing Pipeline

## Overview

pat2vec transforms raw electronic health record (EHR) data from Elasticsearch into structured, time-series patient vectors suitable for machine learning. The system processes clinical data through multiple stages: extraction → batching → annotation → feature aggregation → output matrix.

```mermaid
flowchart TB
    subgraph INPUT["Input Layer"]
        A[Elasticsearch<br/>EHR Data] --> B[CogStack Client]
        C[Patient Cohort CSV<br/>client_idcode list] --> D[Cohort Definition]
    end

    subgraph EXTRACTION["Data Extraction Layer"]
        B --> E[get_* Methods<br/>Raw data retrieval]
        D --> E
    end

    subgraph BATCHING["Batch Processing Layer"]
        E --> F[pat_batch_*<br/>Patient-specific batches]
        F --> G[merged_pat_batch_*<br/>Optimized memory usage]
    end

    subgraph ANNOTATION["Annotation & NLP Layer"]
        G --> H[MedCAT Annotation<br/>SNOMED CT concepts]
        H --> I[Annotation Filtering<br/>confidence, types, temporal]
    end

    subgraph AGGREGATION["Feature Aggregation Layer"]
        I --> J[extract_*Features<br/>Clinical features]
        J --> K[Merge Methods<br/>build_merged_*]
        K --> L[Database Storage<br/>SQLite/PostgreSQL]
    end

    subgraph OUTPUT["Output Layer"]
        L --> M[Patient Feature Matrix<br/>CSV for ML]
        L --> N[Raw Data Bundles<br/>per patient]
        L --> O[Anonymized Datasets]
    end

    style INPUT fill:#e1f5ff
    style EXTRACTION fill:#fff3e0
    style BATCHING fill:#fff9c4
    style ANNOTATION fill:#f3e5f5
    style AGGREGATION fill:#e8f5e9
    style OUTPUT fill:#fce4ec
```

---

## Core Components

### 1. Data Extraction Layer (`pat2vec_get_methods/`)

The extraction layer provides `get_*`, `search_*`, and `calculate_*` method families for each clinical data type:

| Method Pattern | Purpose | Example |
|----------------|---------|---------|
| `get_<data_type>()` | Extract raw records for patient | `get_current_pat_bloods()` |
| `search_<data_type>()` | Elasticsearch search | `search_bloods_data()` |
| `calculate_<data_type>_features()` | Aggregate into features | `calculate_bmi_features()` |

**Implemented Data Types (45+)**:
- **Demographics**: `demo`, `demographics`
- **Vital Signs**: `bmi`, `height`, `weight`, `core_02`, `news`
- **Laboratory**: `bloods`, `diagnostics`, `epic_lab_results`
- **Medications**: `drugs`, `epic_orders`
- **Clinical Notes**: `epr_docs`, `mct_docs`, `epic_clinical_notes`
- **Events**: `appointments`, `epic_encounters`, `covid`, `vte_status`

### 2. Batch Processing Layer (`patvec_get_batch_methods/`)

Batch processing handles patient cohorts efficiently:

| Method | Purpose |
|--------|---------|
| `get_pat_batch_<data_type>()` | Extract single patient's data for one type |
| `get_merged_pat_batch_<data_type>()` | Optimized memory usage with pandas operations |
| `prefetch_batches()` | Pre-fetch all batches (memory-intensive) |

**Key Design Patterns**:
- Each patient has unique batch folder: `{proj_name}/current_pat_batches/{patient_id}/`
- Data stored as CSV: `{data_type}.csv`
- Annotations stored separately: `{data_type}_annotations.csv`

### 3. Annotation Layer (MedCAT Integration)

pat2vec integrates MedCAT for clinical concept extraction:

**Annotation Process**:
1. Clinical text extracted from documents
2. MedCAT identifies concepts with SNOMED CT codes
3. Meta-annotations captured: `acc`, `types`, `Time_Value`, `Presence_Value`, `Subject_Value`
4. Filtering applies confidence thresholds

**Filtering Parameters**:
```python
annot_filter_arguments = {
    "acc": 0.8,  # Minimum accuracy (0-1)
    "types": ["disorder", "substance", "procedure"],
    "Time_Value": ["Recent", "Past"],
    "Time_Confidence": 0.8,
    "Presence_Value": ["True"],
    "Presence_Confidence": 0.8,
}
```

### 4. Aggregation Layer (`pat2vec_patients/`)

Feature aggregation transforms batches into analytical features:

| Method | Purpose |
|--------|---------|
| `patient_aggregation.py` | Aggregate time-series to patient level |
| `post_processing_build_methods.py` | Merge batches across patients |
| `helper_functions.py` | Database-backed feature extraction |

**Output Formats**:
- **Patient Vectors**: One row per time window (e.g., one row = 1 year)
- **Longitudinal Data**: Multiple rows per patient with temporal alignment
- **Raw Batches**: Unaggregated clinical records per patient

---

## Data Flow: Step-by-Step

### Scenario: Extract diabetic patients' blood test data

#### Step 1: Define Cohort
```python
# Create patient list CSV
client_idcode,dx_date
PAT001,2020-03-15
PAT002,2020-06-20
```

#### Step 2: Configure Extraction
```python
config = config_class(
    proj_name="diabetes_study",
    treatment_doc_filename="cohort.csv",
    main_options={
        "bloods": True,
        "annotations": True,  # MedCAT
    },
    start_date=datetime(2018, 1, 1),
    years=5,
)
```

#### Step 3: Extract Raw Data
```python
pat2vec_obj = main(config_obj=config)

# Internal process:
# - For PAT001: get_pat_batch_bloods() → bloods.csv
# - For PAT001: get_pat_batch_epr_docs() → epr_docs.csv
# - MedCAT annotates documents → epr_docs_annotations.csv
```

#### Step 4: Aggregate to Features
```python
# Internal process:
# - calculate_bmi_features(bloods_df) → bloods_features.csv
# - merge_bloods_csv(all_patients) → merged_bloods.csv

feature_df = get_all_features(config)
# Output: patient_idcode, time_window_start, time_window_end, avg_glucose, ...
```

---

## Configuration Layer (`config_class`)

The `config_class` centralizes all pipeline parameters:

### Core Sections

#### 1. Feature Selection (`main_options`)
```python
main_options = {
    "demo": True,
    "bloods": True,
    "drugs": True,
    "annotations": True,
}
```

#### 2. Time Windowing
```python
# Global window (all patients same date range)
global_start_year=2018, global_end_year=2023

# Individual patient windows (patient-specific anchor dates)
individual_patient_window=True,
individual_patient_window_df=pd.read_csv("ipw_dates.csv"),
```

#### 3. Storage Backend
```python
storage_backend = ("database",)  # SQLite or PostgreSQL
db_connection_string = "sqlite:///output.db"
```

#### 4. Annotation Filtering
```python
annot_filter_options = {
    "acc": 0.8,
    "types": ["disorder"],
}
```

---

## Database Backend Architecture

pat2vec supports SQLite/PostgreSQL for large-scale processing:

### Schema Design

**Main Tables**:
- `features.features`: Aggregated feature vectors
- `raw_data.raw_bloods`, `raw_data.raw_drugs`, `raw_data.raw_diagnostics`, etc.: Original clinical records (one table per data type)
- `annotations.ann_epr_docs`, `annotations.ann_mct_docs`: MedCAT concepts with metadata
- `processing_state`: Track processed patients

### Workflow

```mermaid
sequenceDiagram
    participant PatientList as Patient CSV
    participant Main as main_pat2vec.py
    participant Batch as get_pat_batch_*
    participant DB as Database Backend
    participant Features as feature aggregation

    PatientList->>Main: Load patient list
    Main->>Batch: Process PAT001 bloods
    Batch->>DB: Save to raw_data tables
    DB-->>Batch: Confirmation

    Note right of Batch: Repeat for all patients

    Batch->>Features: Query from database
    Features->>DB: Aggregate features
    Features-->>Main: Feature matrix ready
```

---

## Key Classes

### `config_class`
- Pipeline configuration container
- Validates parameter combinations
- Generates output paths

### `CogStack`
- Elasticsearch client wrapper
- Handles authentication
- Provides search methods

### `main`
- Main pipeline orchestrator
- Manages patient list processing
- Coordinates batch extraction

### `PathsClass`
- Patient file path management
- Creates project directory structure
- Tracks batch locations

---

## Performance Considerations

| Optimization | Impact |
|--------------|--------|
| `strip_list=True` | Skip already processed patients (recovery) |
| `prefetch_pat_batches=False` | Avoid memory issues with large cohorts |
| Database backend | Handle 1000+ patients efficiently |
| Merged batches | Reduce I/O operations |

---

## Next Steps

- **Tutorial**: [Your First pat2vec Analysis](tutorials/first-steps.md)
- **Configuration**: See [Configuration Guide](Configuration-Guide.md)
- **API Reference**: Check available methods in [api.rst](api.rst)
