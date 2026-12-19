# pat2vec Architecture Overview

## Core Principles

pat2vec is designed around these fundamental principles:

- **Modular Extraction**: Each clinical data type (demographics, bloods, medications, notes) has dedicated extraction methods with consistent interfaces
- **Batch-Oriented Processing**: Patient cohorts are processed in batches with optional pre-fetching for memory efficiency
- **Time-Sliced Vectors**: Patient state is represented as time-series vectors spanning configurable windows (e.g., yearly slices)
- **Database-Backed Storage**: Supports SQLite and PostgreSQL for scalable processing of 1000+ patients
- **NLP-Enhanced Analytics**: Integrated MedCAT for clinical concept extraction with confidence-based filtering
- **Anonymization Built-In**: DeID integration for processing protected health information

## Key Components

### Main Entry Points

| Function | Purpose |
|----------|---------|
| `main(config_obj)` | Single patient or cohort processor. Orchestrates the entire pipeline from Elasticsearch → extraction → aggregation → output. Creates time-sliced feature vectors automatically. |
| `main_batch(current_pat_client_id_code, target_date_range, batches, config_obj, ...)` | Internal function that processes one patient for one time window. Called repeatedly by `main()` or via multiprocessing. Returns a single feature vector DataFrame with all enabled features concatenated as columns. |

**Workflow:**
```python
# Single patient analysis (all time windows)
pat2vec_obj = main(config_obj=config)

# Batch processing pipeline runs:
# 1. Load patient list from CSV
# 2. For each patient:
#    - For each time window:
#      - Extract raw batches (batches dict)
#      - Call main_batch() → feature vector DataFrame
#      - Save to database or CSV
# 3. Build merged output files for analysis
```

### Data Extraction Module (`pat2vec_get_methods`)

**45+ methods** organized into three patterns:

| Pattern | Purpose | Example |
|---------|---------|---------|
| `get_*()` | Extract raw records for single patient | `get_current_pat_bloods()`, `get_demo()` |
| `search_*()` | Elasticsearch queries without patient filter | `search_bloods_data()` |
| `calculate_*_features()` | Aggregate raw data to clinical features | `calculate_bmi_features()` |

**Implemented Data Types (45+):**

**Demographics & Patient Info:**
- `demo`, `demographics3` – Patient demographic data
- `epic_patients` – Epic.patient system records

**Vital Signs & Obs:**
- `bmi`, `height`, `weight` – Body measurements with feature engineering
- `core_02`, `core_resus` – Critical care oxygen/resuscitation obs
- `news` – National Early Warning Score observations
- `bed` – Ward/bed assignment
- `vte_status` – Venous thromboembolism risk assessment

**Laboratory & Diagnostics:**
- `bloods` – Biochemistry and haematology lab results
- `diagnostics` – Diagnostic orders (imaging, tests)
- `epic_lab_results` – Epic lab result records

**Medications:**
- `drugs`, `epic_orders` – Medication orders with timestamps

**Clinical Notes & Documents:**
- `epr_docs`, `mct_docs` – Free text clinical documents (EPR/MedCAT)
- `epic_clinical_notes` – Epic clinical notes
- `epic_imaging_reports` – Radiology/imaging reports
- `epic_medical_history` – Medical history documentation

**Events & Appointments:**
- `appointments`, `epic_encounters` – Outpatient appointments and inpatient encounters
- `covid`, `vte_status` – Condition-specific status flags

**Annotation Methods (MedCAT-dependent):**
- `get_current_pat_annotations()` – EPR document annotations
- `get_current_pat_epic_clinical_notes_annotations()` – Epic clinical notes annotations
- `get_current_pat_textual_obs_annotations()` – Textual observation annotations

### Processing & Feature Engineering Module (`pat2vec_main_methods`)

**`main_batch()`** orchestrates feature extraction for one patient in one time window:

```python
def main_batch(
    current_pat_client_id_code,
    target_date_range,  # e.g. (start_year, start_month, start_day)
    batches=None,
    config_obj=None,
    stripped_list_start=None,
    t=None,  # tqdm iterator
    cohort_searcher_with_terms_and_search=None,
    cat=None,  # MedCAT model
):
```

**Internal Process Flow:**

1. **Validation**: Check all required arguments and MedCAT availability when annotations enabled
2. **Feature Configuration**: Iterate through `config_obj.main_options` dictionary
3. **Batch Retrieval**: For each enabled feature, retrieve data from pre-fetched batches dict
4. **Special Argument Handling**:
   - Functions requiring Elasticsearch: pass `cohort_searcher_with_terms_and_search`
   - Annotation functions: pass MedCAT model `cat`
   - Progress bars: pass tqdm iterator `t`
5. **Feature Concatenation**: Combine all feature DataFrames horizontally (column-wise)
6. **Output**: Drop duplicate columns, insert `client_idcode`, save to output path

**Feature Configuration Structure:**

Each enabled feature is described by an entry in a `feature_configs` list
(the `option` key selects from `config_obj.main_options`):

```python
feature_configs = [
    {
        "option": "demo",
        "pbar": "demo",
        "func": get_demo,
        "batch_arg": "pat_batch",
        "batch_key": "batch_demo",
    },
    {
        "option": "bmi",
        "pbar": "bmi",
        "func": get_bmi_features,
        "batch_arg": "pat_batch",
        "batch_key": "batch_bmi",
    },
    # ... all enabled features
]
```

A separate `SUBTYPE_FUNCTIONS` dict maps subtype names to their getter
functions (`get_smoking`, `get_core_02`, `get_bed`, `get_vte_status`,
`get_hosp_site`, `get_core_resus`).

### Search & Cohort Management (`pat2vec_search`)

**CogStack Class**: Elasticsearch client wrapper

```python
class CogStack:
    def __init__(self, hosts: list[str], username=None, password=None, api=True, api_key=None)

    def cogstack2df(query: dict, index: str) -> pd.DataFrame
    def get_docs_generator(index: list, query: dict) -> Generator[dict]
```

**Cohort Searcher Functions:**

| Function | Use Case |
|----------|----------|
| `cohort_searcher_with_terms_and_search()` | Combined terms filter + full-text search (e.g., patients with diabetes AND "hypertension" in notes) |
| `cohort_searcher_no_terms_fuzzy()` | Fuzzy text matching for typos/variants (method: 'fuzzy', 'exact', 'phrase') |
| `iterative_multi_term_cohort_searcher_*()` | Multi-term document collection with incremental CSV saving |

**Search Method Examples:**
```python
# Find patients with diabetes code in demographics + keywords in documents
results = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    fields_list=["client_idcode", "body_analysed"],
    term_name="diagnosis_code",
    entered_list=["E11"],  # Diabetes type 2 codes
    search_string='"hypertension" OR "high blood pressure"',
    config_obj=config,
)
```

### Advanced Features

**MedCAT NLP Integration**

The MedCAT annotation workflow involves:

```python
# MedCAT annotation workflow:
cat = get_cat(config_obj)  # Load MedCAT model (local or download)
annot_df = get_current_pat_annotations(
    current_pat_client_id_code="PAT001",
    target_date_range=(2023, 1, 1),
    batch_epr_docs_annotations=None,  # pre-fetched batch, or None
    config_obj=config,
    cat=cat,
)

# Annotation DataFrame columns (see EMPTY_ANNOT_COLS):
# - cui: Concept Unique Identifier (UMLS CUI)
# - pretty_name: Preferred term for the concept
# - start/end: Character positions in document
# - acc: Accuracy score (0-1)
# - types: UMLS semantic type array
# - Meta-annotations: Time_Value, Presence_Value, Subject_Value
#   with matching *_Confidence columns
```

**Annotation Filtering Configuration:**

> **Known Issue:** the `annot_filter_options` parameter is currently not wired
> into the annotation getters — passing it has no effect (see
> [Configuration Guide](Configuration-Guide.md)). Build a filter dict and apply
> it yourself with `filter_annot_dataframe()` instead.

```python
filter_args = {
    "acc": 0.8,  # Minimum accuracy threshold
    "types": ["disorder", "substance"],  # Include only these semantic types
    "Time_Value": ["Recent", "Past"],
    "Time_Confidence": 0.8,
    "Presence_Value": ["True"],
    "Presence_Confidence": 0.8,
}

from pat2vec import filter_annot_dataframe

filtered_df = filter_annot_dataframe(annot_df, filter_args)
```

**Semantic Search & Document Classification (`pat2vec_semantic`)**

| Module | Component | Purpose |
|--------|-----------|---------|
| `semantic_search.py` | `SemanticSearch` | Embedding-based document retrieval using sentence-transformers |
| `document_classification.py` | `DocumentClassifier` | Classify documents by type (consultation, discharge summary) |
| `document_discovery.py` | `DocumentClusterer` | Unsupervised clustering of similar documents |
| `document_similarity.py` | `DocumentSimilarity` | Compute similarity between patient documents |

**Example:** Semantic document search:
```python
semantic_search = SemanticSearch(
    documents_df=epic_notes_df,
    text_column="body_analysed",
    model_name="all-MiniLM-L6-v2",
)

# Find documents about "heart failure" in the corpus
results = semantic_search.search("heart failure symptoms", top_k=10)
```

**Performance Profiling (`performance`)**

```python
from pat2vec.performance.profiler import PerformanceProfiler

profiler = PerformanceProfiler(output_dir="profile_results")


@profiler.profile_function("feature_extraction")
def extract_features(patient_id):
    # ... extraction logic ...
    pass


result = profiler.get_profile("feature_extraction")
logger.info(f"Time per call: {result.per_call_time_seconds:.4f}s")
```

## Data Flow

### End-to-End Pipeline: Patient Cohort Processing

```mermaid
flowchart TD
    A[Patient Cohort CSV<br/>client_idcode, anchor_dates] --> B[main config_class]

    subgraph INIT["Pipeline Initialization"]
        B --> C[Initialize CogStack]
        B --> D[Load Patient List]
        B --> E[Load MedCAT Model<br/>if annotations enabled]
        B --> F[Create Output Paths]
    end

    C --> G[Patient Loop Start]
    D --> G
    E --> I

    subgraph PER_PATIENT["Per-Patient Processing"]
        direction TB

        G[H patient 123] --> H{Prefetch Enabled?}
        H -- Yes --> I[Fetch All Raw Data<br/>all batches to dict]
        H -- No --> J[On-Demand Extraction<br/>batch by batch]

        I --> K[Time Window Loop]
        J --> K

        K[L time window 2023-01-01] --> L[main_batch]

        subgraph MAIN_BATCH["main_batch()"]
            direction LR

            L --> M[Feature Config Loop]
            M --> N{{Enabled?}}

            N -- Yes --> O[Get Batch Data<br/>e.g., batch_bloods]
            O --> P[Call get_* Method<br/>get_current_pat_bloods]
            P --> Q[Transform to Features<br/>avg, max, trend]
            Q --> R[Append Column Vector]

            N -- No --> S[Skip Feature]
        end

        R --> T{More Time Windows?}
        S --> T
        T -- Yes --> K
        T -- No --> U[Concat Columns<br/>patient vector]

        U --> V{{Storage Backend}}
        V -- Database --> W[Save to SQLite/PostgreSQL]
        V -- File --> X[Save CSV per patient]
    end

    G --> Y{More Patients?}
    Y -- Yes --> G
    Y -- No --> Z[Build Merged Outputs<br/>build_merged_* methods]

    Z --> AA[Final Feature Matrix<br/>CSV ready for ML]

    style INIT fill:#e1f5ff
    style PER_PATIENT fill:#fff3e0
    style MAIN_BATCH fill:#fff9c4
```

### Batch Processing Architecture

```mermaid
graph TD
    A[Elasticsearch Index] --> B[cohort_searcher_with_terms_and_search]

    subgraph "Batch Extraction Layer"
        direction TB

        B --> C[get_pat_batch_bloods<br/>per patient]
        B --> D[get_pat_batch_demo]
        B --> E[get_pat_batch_epr_docs]

        C --> F[patient_123/batches/<br/>bloods.csv]
        D --> G[patient_123/batches/<br/>demo.csv]
        E --> H[patient_123/batches/<br/>epr_docs.csv]
    end

    E --> I[MedCAT Annotation<br/>get_pat_doc_batch]
    I --> J[patient_123/batches/<br/>epr_docs_annotations.csv]

    subgraph "Merged Output Layer"
        F --> K[build_merged_bloods<br/>all patients]
        G --> L[build_merged_demo]
        H --> M[build_merged_epr_docs]

        K --> N[merged_batches/<br/>merged_bloods.csv]
        L --> O[merged_batches/<br/>merged_demo.csv]
        M --> P[merged_batches/<br/>merged_epr_docs.csv]
    end

    style "Batch Extraction Layer" fill:#e6f7ff
    style "Merged Output Layer" fill:#f9f0dc
```

### Feature Aggregation Process

```mermaid
graph LR
    A[Raw Data DataFrame] --> B[Data Cleaning]

    subgraph "Clinical Transformation"
        direction TB

        B --> C1[Bloods: Calculate stats<br/>avg, max, min, trend slopes]
        B --> C2[Vitals: Compute deviations<br/>from reference ranges]
        B --> C3[BMI/Height/Weight:<br/>compute Z-scores by age/gender]

        C1 --> D[Normalized Features]
        C2 --> D
        C3 --> D

        D --> E[Time Window Aggregation]
    end

    subgraph "Annotation Features"
        F[EPR Documents] --> G[MedCAT Annotation]
        G --> H[Extract: CUI counts,<br/>semantic types, time patterns]
        H --> I[Annotated Feature Vector]
    end

    D --> J[Final Patient Vector<br/>one row per time window]
    I --> J
```

### Configuration Object Hierarchy

```mermaid
graph TD
    A[config_class] --> B[Path Configuration]
    A --> C[Feature Selection]
    A --> D[Time Window Config]
    A --> E[Storage Backend]
    A --> F[Annotation Settings]

    B --> B1[proj_name<br/>root_path]
    B --> B2[batch_paths<br/>pre_annotation_path]
    B --> B3[current_pat_lines_path]

    C --> C1[main_options dict<br/>demo:True, bloods:False...]
    C --> C2[SUBTYPE_FUNCTIONS<br/>smoking, core_02, bed, vte_status]
    C --> C3[feature_engineering_arg_dict]

    D --> D1[start_date]
    D --> D2[years/months/days]
    D --> D3[individual_patient_window<br/>IPW mode with DataFrame]
    D --> D4[time_window_interval_delta]

    E --> E1[storage_backend<br/>database or file]
    E --> E2[db_connection_string<br/>sqlite:///path.db]

    F --> F1[annot_filter_options<br/>acc:0.8, types:[...]]
    F --> F2[medcat flag<br/>dummy_medcat_model]
    F --> F3[anonymize_documents]
```

**Configuration Example:**
```python
from datetime import datetime
from pat2vec.util.config_pat2vec import config_class

config = config_class(
    proj_name="diabetes_study_2024",
    treatment_doc_filename="cohort_diabetes.csv",
    # Feature selection
    main_options={
        "demo": True,
        "bloods": True,
        "drugs": True,
        "annotations": True,  # Enable MedCAT
        "epic_clinical_notes_annotations": True,
    },
    # Time window: 5 years lookback from anchor date
    start_date=datetime(2023, 1, 1),
    years=5,
    months=0,
    days=0,
    # Use SQLite database for storage
    storage_backend="database",
    db_connection_string="sqlite:///diabetes_study_2024.db",
    # Annotation filtering
    # Known Issue: annot_filter_options is not currently wired into the
    # annotation getters (see Configuration-Guide.md); apply filters
    # manually with filter_annot_dataframe() instead
    annot_filter_options={
        "acc": 0.8,
        "types": ["disorder", "substance"],
        "Time_Value": ["Recent", "Past"],
        "Presence_Value": ["True"],
    },
)
```

## Extensibility

### Adding Custom Extractors

**Step 1: Create extractor method in `pat2vec_get_methods/`**

```python
# pat2vec/pat2vec_get_methods/get_method_custom_feature.py


def search_custom_data(
    cs: CogStack,
    term_name: str,
    entered_list: list[str],
) -> pd.DataFrame:
    """Search Elasticsearch for custom data type."""
    query = {"query": {"bool": {"terms": {term_name: entered_list}}}}
    return cs.cogstack2df(query=query, index="custom_index")


def get_current_pat_custom_features(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    config_obj: config_class,
) -> pd.DataFrame:
    """Extract and transform custom features for one patient."""
    # Implement extraction logic
    df = search_custom_data(...)

    # Transform to feature vector
    features_df = calculate_custom_features(df)

    return features_df


def calculate_custom_features(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate raw data into analytical features."""
    # Feature engineering logic
    result = pd.DataFrame(
        {
            "custom_feature_1": [df["value"].mean()],
            "custom_feature_2": [df["count"].sum()],
        }
    )
    return result
```

**Step 2: Register in main_batch**

Add to feature configs in `pat2vec_main_methods/main_batch.py`:

```python
feature_configs = [
    # Existing features...
    # Add custom feature
    {
        "option": "custom_feature",
        "pbar": "custom",
        "func": get_current_pat_custom_features,
        "batch_arg": "pat_batch",  # or None if uses cohort_searcher directly
        "batch_key": None,
    },
]
```

**Step 3: Enable in config**

```python
config.main_options["custom_feature"] = True
```

### Database Backend Extension

The database schema is defined in `util/migrate_to_db.py` as a list of
`(batch_directory_attribute, schema, table, patient_id_column, index_columns, filter)` tuples:

```python
MAPPINGS = [
    # (batch directory attribute, schema, table, patient ID column, index columns, filter)
    (
        "pre_bloods_batch_path",
        "raw_data",
        "raw_bloods",
        "client_idcode",
        ["client_idcode", "basicobs_entered"],
        None,
    ),
    (
        "pre_drugs_batch_path",
        "raw_data",
        "raw_drugs",
        "client_idcode",
        ["client_idcode", "order_entered"],
        None,
    ),
    # ... other data types (raw_news, raw_bmi, raw_smoking, ...)
]
```

Add new data types by extending the `MAPPINGS` list with a tuple that maps
the batch directory attribute to its schema, table, and index columns.

### MedCAT Model Customization

Override the default MedCAT model:

```python
config = config_class(
    medcat=True,
    override_medcat_model_path="/path/to/your/medcat_model_pack",
)
```

Custom CUI filters via annotation filtering:

```python
config.annot_filter_options["cuis"] = ["C0011849", "C0023956"]  # diabetes, hypertension
```

## Version Information

- **Package version**: 0.3.4 (see `pat2vec/__init__.py`)
- **Semantic module version**: 0.1.0
- **Python compatibility**: Python ≥3.10 (enforced via `requires-python` in `pyproject.toml`)
