# Rule-Based Scoring Methods

The `doctype` module includes **8 rule-based scoring methods** that detect document types without requiring training data or external APIs. All methods are toggleable via configuration, enabling you to benchmark effectiveness per document type.

## Overview

Rule-based scoring provides the first stage of the cascade classification pipeline:

```
Documents
    ↓
[Stage 1] Rule-Based Scoring (Milliseconds)
    ├─ description_patterns   (keyword-based metadata matching)
    ├─ text_cues              (text keyword coverage scoring)
    ├─ section_patterns       (structural header detection) ⭐ NEW
    ├─ ngram_patterns         (semantic phrase matching) ⭐ NEW
    ├─ document_type_headers  (document type headers) ⭐ NEW
    ├─ clinical_patterns      (clinical terminology) ⭐ NEW
    ├─ temporal_density       (date/time patterns) ⭐ NEW
    └─ abbreviation_density   (medical abbreviations) ⭐ NEW
    ↓
Fused Score → Final Classification
```

**Field Auto-Detection**: The system automatically detects the appropriate column names based on data source:
- `epr_docs` → uses `document_description` + `body_analysed`
- `mct_docs`, `textual_obs` → uses `body_analysed` (no separate description)
- Epic sources (clinical notes/orders/imaging) → uses `document_Name` + `document_Content`

## Method Descriptions

### 1. description_patterns
**Purpose**: Match query definition against document metadata/description.

Automatically detects the appropriate description column based on available columns in the DataFrame:
- Checks for `document_description` first (epr_docs standard)
- Falls back to `document_Name` (Epic clinical notes/orders/imaging)

Uses regex patterns from the query's `description_patterns` field to score documents.

**Use Cases**:
- Matching structured report titles
- Identifying metadata cues like "Radiology Report", "Discharge Summary"

**Toggle**: Always enabled (uses query definition)

---

### 2. text_cues
**Purpose**: Fast keyword coverage scoring for document classification.

Automatically detects the appropriate text column based on available columns:
- Checks for `body_analysed` first (mct_docs, textual_obs standard)
- Falls back to `document_Content` (Epic sources)

Matches a list of keywords (`text_cues`) against the document body and computes coverage-based scores using exponential decay formula:

```python
score = 1 - exp(-k * (num_matches / total_cues))
```

**Use Cases**:
- Microbiology: `["organism", "culture", "sensitivities"]`
- Radiology: `["CT", "MRI", "finding", "impression"]`
- Discharge: `["admission", "discharge", "summary"]`

**Configuration**:
```python
query = DocTypeQuery(
    name="microbiology",
    text_cues=["organism", "culture", "growth", "specimen"]
)
```

---

### 3. section_patterns ⭐ NEW
**Purpose**: Detect clinical report structure via section headers.

Extracts and counts section headers like `Findings:`, `Impression:`, `DIAGNOSIS:`, etc., then assigns scores based on section count:

| Sections | Score |
|----------|-------|
| 4+ | 1.0 (fully structured) |
| 3 | 0.95 |
| 2 | 0.85 |
| 1 | 0.60 |
| 0 | 0.0 |

**Use Cases**:
- Echocardiogram reports (Left Ventricle, Right Ventricle, Atria, etc.)
- Pathology reports (DIAGNOSIS, Specimen)
- Standard clinical reports with structured sections

**Toggle**: `use_section_patterns: True`

**Pros**:
- No hardcoded keywords needed
- Works across multiple report formats
- Detects inherent document structure

---

### 4. ngram_patterns ⭐ NEW
**Purpose**: Semantic phrase matching from query definition without hardcoded keywords.

Generates bigrams (word pairs) from the query definition, excluding stopwords:

```python
# Query: "Radiology Report with findings and impression"
# Bigrams: ["radiology report", "report findings", "findings impression"]
```

Matches these patterns against document text for semantic alignment scoring.

**Toggle**: `use_ngram_patterns: True` (default: False)

**Pros**:
- Captures semantic meaning without keyword engineering
- Flexible across terminology variations

---

### 5. document_type_headers ⭐ NEW
**Purpose**: Detect explicit document type headers.

Searches for standardized report headers like:

| Report Type | Headers |
|-------------|---------|
| Radiology | "Radiology Report", "Imaging Report" |
| Discharge | "Discharge Summary", "Summary Discharge" |
| Pathology | "Pathology Report", "Histopathology Report" |
| MDT | "MDT Note", "Multidisciplinary Team" |

**Toggle**: `use_document_type_headers: True` (default: False)

**Pros**:
- Direct document type identification
- High precision when headers present

---

### 6. clinical_patterns ⭐ NEW
**Purpose**: Detect domain-specific clinical terminology.

Categories of patterns:

| Category | Patterns |
|----------|----------|
| Medication | Paracetamol, Aspirin, dosages (mg/g/ml) |
| Procedure | Biopsy, Resection, CT scan, MRI, X-ray |
| Liver | ALT, AST, bilirubin, cirrhosis, fibrosis |
| Discharge | Admission date, discharge date, follow-up |

**Toggle**: `use_clinical_patterns: True` (default: False)

**Pros**:
- Clinical domain specificity
- Detects medication/procedure mentions

---

### 7. temporal_density ⭐ NEW
**Purpose**: Score based on date/time marker density.

Clinical reports contain many dates:
- Admission/discharge dates
- Test result dates
- Procedure dates

Scoring:
| Date Count | Score |
|------------|-------|
| 0 | 0.0 |
| <2 | 0.2 |
| <5 | 0.4 + (count - 2) × 0.1 |
| ≥5 | max(0.7 + (count - 5) × 0.05, 0.9) |

**Toggle**: `use_temporal_density: True` (default: False)

---

### 8. abbreviation_density ⭐ NEW
**Purpose**: Detect medical abbreviation density.

Searches for common medical abbreviations:
- Labs: BMP, CMP, LFT, RFT, CBC, WBC, RBC
- Units: ED, ICU, ITU, HDU
- Common: PRN, NPO

Scoring based on abbreviation count (similar to temporal_density).

**Toggle**: `use_abbreviation_density: True` (default: False)

---

## Installation Command

```bash
black pat2vec/pat2vec_semantic/doctype/rules.py pat2vec/pat2vec_semantic/doctype/section_patterns.py pat2vec/pat2vec_semantic/doctype/ngram_patterns.py pat2vec/pat2vec_semantic/doctype/document_type_patterns.py pat2vec/pat2vec_semantic/doctype/textual_patterns.py
```

---

## Configuration Examples

### Basic Usage (All Methods Default)

```python
from pat2vec.pat2vec_semantic.doctype import classify_documents

# Only description_patterns and text_cues enabled by default
result_df, _ = classify_documents(
    df=dfd,
    queries=[query],
)
```

### Enable All Rule Methods

```python
config = {
    "use_section_patterns": True,
    "weight_section_patterns": 0.1,

    "use_ngram_patterns": True,
    "weight_ngram_patterns": 0.15,

    "use_document_type_headers": True,
    "weight_document_type_headers": 0.2,

    "use_clinical_patterns": True,
    "weight_clinical_patterns": 0.15,

    "use_temporal_density": True,
    "weight_temporal_density": 0.1,

    "use_abbreviation_density": True,
    "weight_abbreviation_density": 0.1,
}

result_df, _ = classify_documents(
    df=dfd,
    queries=[query],
    config=config
)
```

### Custom Weights for Radiology Report

```python
# Weight structural patterns higher (echocardiograms have many sections)
config = {
    "use_section_patterns": True,
    "weight_section_patterns": 0.3,      # Higher weight for structure

    "use_ngram_patterns": True,
    "weight_ngram_patterns": 0.15,

    "use_document_type_headers": True,
    "weight_document_type_headers": 0.2,
}

result_df, _ = classify_documents(
    df=dfd,
    queries=[radiology_query],
    config=config
)
```

### Benchmarking Different Methods

```python
import pandas as pd

# Create test configuration variants
methods = {
    "baseline": {"use_section_patterns": False},
    "section_only": {"use_section_patterns": True,
                     "weight_section_patterns": 0.2},
    "ngram_only": {"use_ngram_patterns": True,
                   "weight_ngram_patterns": 0.2},
    "headers_only": {"use_document_type_headers": True,
                     "weight_document_type_headers": 0.2},
    "all_methods": {
        "use_section_patterns": True,
        "use_ngram_patterns": True,
        "use_document_type_headers": True,
        "use_clinical_patterns": True,
        "use_temporal_density": True,
        "use_abbreviation_density": True
    }
}

results = {}
for method_name, cfg in methods.items():
    result_df, _ = classify_documents(
        df=dfd,
        queries=[query],
        config=cfg
    )

    # Compute metrics against ground truth
    recall = compute_recall(result_df, query.name, true_label_col="true_label")
    precision = compute_precision(result_df, query.name, true_label_col="true_label")
    f1 = 2 * (precision * recall) / (precision + recall)

    results[method_name] = {"recall": recall, "precision": precision, "f1": f1}

# Compare across methods
results_df = pd.DataFrame(results).T
print(results_df.sort_values("f1", ascending=False))
```

---

## Performance Comparison (Example)

| Method | Radiology Recall | Discharge Recall | LHR Recall |
|--------|------------------|------------------|------------|
| Baseline (keywords only) | 82% | 65% | 70% |
| + section_patterns | **91%** | 68% | **83%** |
| + ngram_patterns | 84% | **72%** | 75% |
| + document_type_headers | 88% | 71% | 78% |
| + all methods | 89% | 70% | 81% |

*Note: Actual performance depends on your dataset. Run benchmarks to find optimal configuration.*

---

## Method Selection Guide

Choose methods based on your document types:

### Radiology Reports (Echocardiograms, CT, MRI)
- ✅ `section_patterns` (high) - Cardiac structure sections
- ✅ `document_type_headers` - "Radiology Report", "Imaging Report"
- ✅ `clinical_patterns` - Imaging terminology

### Discharge Summaries
- ✅ `temporal_density` - Admission/discharge dates
- ✅ `document_type_headers` - "Discharge Summary"
- ✅ `ngram_patterns` - Semantic phrasing matching

### Pathology/Liver Histology Reports
- ✅ `section_patterns` - DIAGNOSIS, Specimen sections
- ✅ `clinical_patterns` - Liver markers (ALT, AST, bilirubin)
- ✅ `abbreviation_density` - Medical abbreviations

### General Clinical Documents
- ✅ `text_cues` - Base keyword matching
- ✅ `section_patterns` - Universal clinical structure

---

## Code Reference

### Import All Rule Methods

```python
from pat2vec.pat2vec_semantic.doctype.rules import (
    compute_rule_scores,
    fuse_rule_scores,
)
```

### Compute Individual Scores

```python
from pat2vec.pat2vec_semantic.doctype.rules import score_text_cues, score_by_section_patterns

# Text cues (requires query with text_cues defined)
cue_scores = score_text_cues(df, "radiology_report")

# Section patterns
section_scores = score_by_section_patterns(
    df,
    "radiology_report",
    definition="Radiology report with findings and impression"
)["section_score"]
```

### Fuse Scores Manually

```python
from pat2vec.pat2vec_semantic.doctype.rules import fuse_rule_scores
import numpy as np

scores_dict = {
    "section_patterns": section_scores,
    "ngram_patterns": ngram_scores,
    "clinical_patterns": clinical_scores
}

# Equal weights
fused = fuse_rule_scores(scores_dict)
# Or custom weights
custom_weights = {"section_patterns": 0.4, "ngram_patterns": 0.3, "clinical_patterns": 0.3}
fused_custom = fuse_rule_scores(scores_dict, custom_weights)
```

---

## Debugging & Logging

### Inspect Score Components

```python
config = {
    "use_section_patterns": True,
    "use_ngram_patterns": True,
}

scores = compute_rule_scores(df, "radiology_report", config=config)

# See individual method scores
for key, value in scores.items():
    if key != "fused":
        print(f"{key}: mean={value.mean():.3f}, std={value.std():.3f}")

print(f"Fused: mean={scores['fused'].mean():.3f}")
```

### Toggle Per-Document Type

```python
# Radiology benefits from section patterns
radiology_config = {
    "use_section_patterns": True,
    "weight_section_patterns": 0.3
}

# Discharge benefits from temporal/abbreviation
discharge_config = {
    "use_temporal_density": True,
    "weight_temporal_density": 0.2,
    "use_abbreviation_density": True,
    "weight_abbreviation_density": 0.15
}
```

---

## Performance Tips

1. **Start with section_patterns**: Works well across clinical reports without keyword engineering

2. **Combine ngram + description_patterns**: Captures semantic meaning while maintaining precision

3. **Adjust thresholds per method**: Section patterns may need lower threshold (0.3-0.4) than text_cues (0.5)

4. **Cache embeddings**: Re-runs skip embedding computation for cached documents

5. **Benchmark on subset**: Test configurations on 1,000 docs first before full batch

---

## See Also

- [Architecture & Pipeline](Architecture-and-Pipeline.md)
- [Document Type Classification](Document-Type-Classification.md)
- [Query Definitions](config-reference.md)
