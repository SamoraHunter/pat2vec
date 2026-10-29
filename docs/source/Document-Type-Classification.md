# Document Type Classification

The `doctype` module provides query-driven document classification for clinical text data. It enables you to identify specific document types (e.g., microbiology reports, MDT notes) from large batches of extracted clinical documents.

## Overview

This system uses a **cascade classification pipeline** that balances speed and accuracy:

| Stage | Description | Latency |
|-------|-------------|---------|
| 1. Rules | Text cue matching + regex patterns | Instant (ms) |
| 2. Embeddings | Semantic similarity via local AI model | Fast (seconds) |
| 3. LLM Judge* | Yes/No classification with evidence | Slow (minutes, only for uncertain docs) |

**\*Optional**: Only runs on documents with ambiguous scores (default: 0.25-0.75 range)

## Key Features

- **Query-based**: Define document types with natural language descriptions, no training data required
- **Cascade scoring**: Fast rules first, embeddings second, LLM only when needed
- **Template deduplication**: Hash-based clustering achieves 5-10x speedup on highly templated clinical text
- **Embedding caching**: Re-runs skip embedding computation for cached documents
- **Local-first**: Checks `models/` directory first, never requires external APIs by default
- **PHI-safe**: Embeddings cache stores only vectors (no raw text) for privacy

## Quick Start

### Simple Dict Syntax (Recommended)

```python
from pat2vec.pat2vec_semantic.doctype.queries import classify_batch

results, _ = classify_batch(
    df=dfd,  # Your document batch from ElasticSearch
    queries={
        "transfusion_results": "Transfusion records with G-numbers for blood/platelet units",
        "full_blood_count": "Blood test results including FBC and biochemistry"
    }
)

# Filter results
micro_reports = results[results["doctype_pred__transfusion_results"] == True]
```

### DocTypeQuery Objects (Advanced)

```python
from pat2vec.pat2vec_semantic.doctype import DocTypeQuery, classify_documents

query = DocTypeQuery(
    name="microbiology_report",
    definition="Laboratory report with microbial culture or PCR results",
    aliases=["culture result", "MC&S"],
    text_cues=["organism", "sensitivities", "growth", "specimen"]
)

result_df, report = classify_documents(
    df=dfd,
    queries=[query],
    text_col="body_analysed"
)
```

## Configuration Options

```python
result_df, _ = classify_documents(
    df=dfd,
    queries=queries,
    config={
        "embed_model": "all-MiniLM-L6-v2",      # Local model name (must exist in models/)
        "judge_mode": "none",                   # "none" | "cross_encoder" | "llm"
        "cache_dir": "/tmp/pat2vec_cache",     # Cache directory
        "uncertain_band": [0.25, 0.75],        # Score band that triggers LLM judge
        "verbosity": 1,                         # 0=silent, 1=summary, 2+=progress bars
    }
)
```

## Output Columns

| Column | Type | Description |
|--------|------|-------------|
| `doctype_score__<name>` | float [0-1] | Classification score for this query type |
| `doctype_pred__<name>` | bool | True if score >= 0.5 (default threshold) |
| `doctype_stage__<name>` | string | "fused" or "llm_judge" depending on what decided |
| `doctype_evidence__<name>` | string | Quote from document supporting classification |

## Document Type Fields Explained

```python
query = DocTypeQuery(
    name="query_name",          # Required: snake_case identifier (column suffix)

    definition="Description",   # Required-ish: Natural language description
                                # Used by embeddings for semantic understanding

    text_cues=["word1", "word2"],  # Required-ish: Keywords to search in documents
                                   # Fast, works offline, provides explainability

    aliases=["alt term 1"],     # Optional: Alternative terms/users might search for
)
```

**Why multiple fields?**
- `text_cues`: Fast keyword matching (milliseconds per doc)
- `definition`: Semantic understanding via embeddings
- `aliases`: Expand recall with alternative terminology

## Performance Expectations

| Documents | Time (rules only) | Time (with embeddings) |
|-----------|-------------------|------------------------|
| 100 | < 1 second | ~2 seconds |
| 1,000 | ~5 seconds | ~15 seconds |
| 10,000 | ~30 seconds | ~2 minutes |
| 50,000 (with dedup) | ~1-2 minutes | ~3-5 minutes |

**Deduplication impact**: Clinical documents are 60-80% templated duplicates → only score unique templates

## Examples per Document Type

See `notebooks/examples/doctype_classification_demo.ipynb` for working code samples.

### KCH Transfusion-Related Documents

```python
from pat2vec.pat2vec_semantic.doctype.queries import classify_batch

results, _ = classify_batch(
    df=dfd,
    queries={
        "transfusion_results": (
            "Transfusion records with G-numbers for blood/platelet units. "
            "Identified by G-number unit identifiers and transfusion context."
        ),
        "full_blood_count": (
            "Full blood count and biochemistry results. "
            "Contains FBC, CBC, haemoglobin, electrolytes, liver/kidney function tests."
        ),
        "comorbidities": (
            "Co-morbidities list including sickle cell, thalassaemia, other haematological diagnoses."
        )
    }
)
```

### Clinical Document Types

```python
# Microbiology reports
DocTypeQuery(
    name="microbiology_report",
    definition="Laboratory report with microbial culture or PCR results",
    text_cues=["organism", "sensitivities", "growth", "specimen", "PCR", "culture"]
)

# MDT meeting notes
DocTypeQuery(
    name="mdt_note",
    definition="Multidisciplinary team discussion notes",
    text_cues=["MDT", "multidisciplinary", "team meeting", "recommendation"]
)

# Radiology reports
DocTypeQuery(
    name="radiology_report",
    definition="Imaging study results (CT, MRI, X-ray)",
    text_cues=["CT", "MRI", "X-ray", "finding", "impression", "radiology"]
)
```

## Troubleshooting

### Issue: "Cannot load embedding model"
**Cause**: Local model not found at expected path.

**Solution**: Ensure model exists in `models/` directory:
```bash
ls /workspaces/pat2vec/models/
# Should show: all-MiniLM-L6-v2, medcat_deid_trained_...
```

### Issue: Too many false positives
**Cause**: Query definition too broad.

**Solution**: Add negative cues to exclude certain document types:
```python
query = DocTypeQuery(
    name="microbiology",
    text_cues=["organism", "culture"],
    negative_cues=["discharge summary", "admission note"]
)
```

### Issue: Low scores for documents that should match
**Cause**: Text cues missing key terms.

**Solution**: Expand text_cues based on domain knowledge:
```python
# For microbiology reports, add more specific terms
text_cues=[
    # Common test types
    "microbiology", "bacteriology", "virology",
    # Results indicators
    "positive", "negative", "detected", "not detected"
]
```

## Advanced Usage

### Manual Pipeline Control

```python
from pat2vec.pat2vec_semantic.doctype.queries import DocTypeQuery, classify_batch

# Stage 1: Rule-based only (fastest)
query = DocTypeQuery(name="test", text_cues=["organism"])
results_rules, _ = classify_batch(df=dfd, queries=[query])

# Stage 2: Rules + embeddings
from pat2vec.pat2vec_semantic.doctype import classify_documents

result_df, _ = classify_documents(
    df=dfd,
    queries=[query],
    config={"judge_mode": "none"}  # No LLM judge
)

# Stage 3: Full pipeline with LLM
result_df_llm, report = classify_documents(
    df=dfd,
    queries=[query],
    config={"judge_mode": "llm"}
)
```

### Checkpointing & Resume

The system automatically creates checkpoints at `/tmp/pat2vec_cache/doctype_checkpoint.pickle`. Re-runs skip already-computed work.

### Top1 Classification (Best Match)

```python
from pat2vec.pat2vec_semantic.doctype import top1_classification

top1_df = top1_classification(
    scored_df=result_df,
    query_names=["transfusion", "fbc", "comorbidities"]
)

# Each document gets its best-matching type
print(top1_df["doctype_top1"].value_counts())
```

## Documentation Files

- **User Guide**: `notebooks/examples/doctype_user_guide.md` - Detailed usage guide
- **Demo Notebook**: `notebooks/examples/doctype_classification_demo.ipynb` - Interactive examples
- **Code Help**: Run `help(classify_batch)` for function documentation
