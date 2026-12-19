# What is pat2vec?

** pat2vec ** ( Patient-to-Vector ) is a comprehensive Python framework for healthcare data engineering and clinical feature extraction. It transforms raw electronic health record (EHR) data from Elasticsearch into structured, time-series patient vectors suitable for machine learning, statistical analysis, and clinical research.

## Core Capabilities

### 1. Multi-Source Data Integration
Extract clinical data from multiple EHR sources including:
- **Epic EPR**: Clinical notes, orders, encounters, imaging reports, lab results, medical history
- **Basic Observations**: Vital signs, observations,NEWS scores
- **Orders**: Drug orders, diagnostic orders
- **Appointment Records**: Clinic visits and appointments
- **Translog Data**: Ascribe clinical transcriptions

### 2. Clinical NLP with MedCAT
Integrate advanced natural language processing for:
- Medical concept extraction using SNOMED CT codes
- Confidence scoring and semantic type filtering
- Negation detection (identifying "no history of" patterns)
- Temporal annotations (recent vs past findings)

### 3. Flexible Time Windowing
Define temporal boundaries for data extraction:
- **Global windows**: Constant date ranges for all patients (e.g., Jan 2020 - Dec 2023)
- **Individual Patient Windows (IPW)**: Patient-specific anchor dates (e.g., 1 year before diagnosis for each patient)
- **Look-back/look-forward**: Specify time direction relative to anchor events

### 4. Batch Processing at Scale
Handle cohorts of any size with:
- Automatic batching and memory optimization
- Database-backed storage (SQLite/PostgreSQL support)
- Parallel processing capabilities
- Resume/recovery patterns for interrupted runs

### 5. Comprehensive Feature Engineering
Build analytical datasets from raw clinical data:
- Demographics (age, gender, ethnicity_mapped_to_UK_census_categories)
- Clinical observations (BMI, blood pressure, vital signs)
- Laboratory results (blood tests, chemistry panels)
- Diagnoses and procedures (ICD-10, SNOMED CT)
- Medications (drug orders with timing and dosage)
- Clinical text annotations (MedCAT-derived concepts)

### 6. Data Quality & Anonymization
Ensure research-grade data standards:
- Missing data pattern analysis
- Data imputation strategies
- Column-level anonymization
- Document-level DeID processing
- NHS number conversion utilities

---

## Architecture Overview

```mermaid
graph TB
    subgraph Input["Input Layer"]
        A[Elasticsearch] --> B[CogStack Client]
        C[Patient Cohort CSV] --> D[Cohort Definition]
    end

    subgraph Processing["Processing Layer"]
        B --> E[Data Extraction<br/>get_* methods]
        D --> E
        E --> F[Batch Processing<br/>pat_batch_* methods]
        F --> G[Annotation & NLP<br/>MedCAT integration]
        G --> H[Feature Aggregation<br/>merge_* methods]
    end

    subgraph Output["Output Layer"]
        H --> I[Patient Feature Matrix]
        H --> J[Raw Data Bundles<br/>per patient]
        H --> K[Anonymized Datasets]
    end

    style Input fill:#e1f5ff
    style Processing fill:#fff3e0
    style Output fill:#f3e5f5
```

---

## Key Concepts

### Patient Vector
A structured representation of a patient's clinical history, typically:
- **One row per time window** (e.g., one row = 1 year of data)
- **Columns = features** (age, BMI, WBC count, etc.)
- **Temporal alignment** to anchor events (diagnosis date, treatment start)

### Feature Extractor
Functions that transform raw clinical records into analytical features:
```python
# Example: Calculate BMI features from observations
calculate_bmi_features(bmi_observations_df)
# Returns: patient-level BMI statistics (mean, latest, etc.)
```

### Annotation Filtering
MedCAT produces concepts with metadata. pat2vec filters by:
- **Accuracy** (`acc`): Confidence threshold (0-1)
- **Semantic types**: disorder, substance, procedure, etc.
- **Temporal values**: Recent, Past
- **Presence/Absence**: True/False flags

---

## Typical Workflows

### Workflow 1: Simple Cohort Extraction
```python
from pat2vec import config_class, main

# Configure extraction
config = config_class(
    proj_name="my_analysis",
    treatment_doc_filename="my_cohort.csv",  # CSV with a client_idcode column
    storage_backend="database",
    testing=True,  # Synthetic data; set to False for real Elasticsearch data
)

# Run the pipeline, then process each patient
pipeline = main(config_obj=config, cogstack=True)
for i in range(len(pipeline.all_patient_list)):
    pipeline.pat_maker(i)
```

### Workflow 2: Clinical Feature Engineering
```python
from pat2vec import config_class, main

# Configure with specific features needed
config = config_class(
    proj_name="feature_engineering",
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        "annotations": True,  # MedCAT concepts
    },
)

# Extract features for each patient in the cohort
pat2vec_obj = main(config_obj=config)
for i in range(len(pat2vec_obj.all_patient_list)):
    pat2vec_obj.pat_maker(i)
```

### Workflow 3: Longitudinal Analysis
```python
import pandas as pd
from dateutil.relativedelta import relativedelta

from pat2vec import config_class

# Define patient-specific time windows
config = config_class(
    proj_name="longitudinal_study",
    individual_patient_window=True,
    individual_patient_window_df=pd.read_csv("ipw_dates.csv"),
    individual_patient_window_start_column_name="diagnosis_date",
    time_window_interval_delta=relativedelta(months=1),  # Monthly slices
)
```

---

## When to Use pat2vec

| Scenario | pat2vec Solution |
|----------|------------------|
| Building predictive models from EHR data | Feature matrix generation with clinical relevance |
| Cohort definition for research studies | Flexible search + cohort matching |
| Temporal pattern analysis | Longitudinal windowing with anchor dates |
| Large-scale data extraction (1000+ patients) | Batch processing with database storage |
| NLP enrichment of structured records | MedCAT concept extraction & filtering |

---

## Next Steps

- **Getting Started**: See [Installation Guide](../Installation.md)
- **First Tutorial**: [Your First pat2vec Analysis](../tutorials/first-steps.md)
- **API Reference**: Check available methods in the [PAT2VEC API docs](../api.rst#api-reference).
