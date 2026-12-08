# Data Searching and Cohort Building

The `pat2vec` library provides comprehensive functionality for searching and retrieving clinical data from records, ranging from structured laboratory results to unstructured clinical text using semantic discovery. This section explains how to use these search methods to extract data for your patient cohorts.

## Overview

The searching functionality allows you to:
- Retrieve laboratory results (e.g., blood tests) for specific patients or patient cohorts.
- Perform keyword-based searches on clinical text.
- Execute **Semantic Search** using local embeddings to find documents based on meaning rather than exact keywords.
- Discover document families via **Clustering** and perform supervised/zero-shot **Classification**.

## 1. Structured Data Search (e.g., Blood Tests)

The blood test search functionality allows you to:
- Retrieve laboratory results for specific patients or patient cohorts.
- Filter results by date ranges.
- Extract standardized blood test measurements.

### Basic Usage
First, set up your `pat2vec` configuration and initialize the main object:

```python
import pat2vec
from pat2vec.util.config_pat2vec import config_class
from pat2vec.main_pat2vec import main

# Configure pat2vec
config_obj = config_class(
    testing=False,  # Set to False for production use
    verbosity=9,
    proj_name="blood_analysis_project",
)

# Initialize pat2vec object
pat2vec_obj = main(config_obj=config_obj, cogstack=True)
```

Search for blood test data:

```python
from pat2vec import search_bloods_data

# Define patient IDs
patient_ids = ["PATIENT001", "PATIENT002", "PATIENT003"]

# Search for blood test data
df_bloods = search_bloods_data(
    cohort_searcher_with_terms_and_search=pat2vec_obj.cohort_searcher_with_terms_and_search,
    client_id_codes=patient_ids,
)
```

### Advanced Parameters
- **Date Range Filtering**: Use `start_year`, `start_month`, `start_day`, etc., to refine the time window.
- **Custom Search Filters**: use `additional_custom_search_string` for specific Elasticsearch queries (e.g., `'AND basicobs_itemname_analysed:("Hemoglobin")'`).

## 2. Clinical Text & Semantic Discovery

`pat2vec` provides specialized searchers for clinical text across multiple indices (EPR documents, MCT notes). Beyond keyword matching, it includes a powerful semantic discovery suite.

### Keyword Search
When performing text searches, you can specify the matching logic:
- **`fuzzy`** (Default): Tolerates typos and spelling variations.
- **`exact`**: Requires a perfect match against keyword fields.
- **`phrase`**: Matches the exact sequence of words.

### Semantic Search & Similarity
Semantic search uses local sentence-transformers embeddings to find documents with similar meanings, even if they don't share keywords.

```python
from pat2vec.pat2vec_semantic import SemanticSearch

# Initialize semantic searcher with a dataframe of documents
searcher = SemanticSearch(docs_df)

# Perform a meaning-based search
results = searcher.search("patients with chronic kidney disease", top_k=10)
```

### Document Clustering & Classification
You can group similar documents without labels or classify them into predefined categories:

- **Clustering**: Use `DocumentClusterer` to discover natural groupings of clinical notes.
- **Classification**: Use `DocumentClassifier` for supervised or zero-shot classification of text.
- **Similarity Matrix**: Compute pairwise similarity between all documents in a cohort using `DocumentSimilarity`.

### Hybrid Search
Combine keyword (BM25) and semantic search with configurable weights to maximize both precision and recall:

```python
from pat2vec.pat2vec_semantic import HybridSearch

hybrid_searcher = HybridSearch(docs_df)
results = hybrid_searcher.search(
    "diabetes treatment",
    methods=["keyword", "semantic"],
    weights={"keyword": 0.3, "semantic": 0.7},
)
```

## Cohort Validation

Use the `check_patients_existence` function to verify which IDs from a candidate list actually have records in your indices before starting extraction jobs.

```python
from pat2vec.pat2vec_search.cogstack_search_methods import check_patients_existence

found_ids = check_patients_existence(
    patient_ids=["ID1", "ID2"], index_name="epr_documents", config_obj=config
)
```

## Troubleshooting & Best Practices

- **Date Range Optimization**: Use appropriate date ranges to avoid retrieving unnecessary data.
- **Batch Processing**: For large cohorts, use `prefetch_pat_batches=True` for faster processing (requires ample RAM).
- **Semantic Model Path**: If using a custom embedding model, specify it via the config or environment variables.
- **Memory Management**: When computing large similarity matrices, consider sampling your cohort first.
