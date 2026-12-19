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
    ├─ clinical_patterns      (clinical terminology) ⭐ NEW (not implemented yet)
    ├─ temporal_density       (date/time patterns) ⭐ NEW
    └─ abbreviation_density   (medical abbreviations) ⭐ NEW (not implemented yet)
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
    name="microbiology", text_cues=["organism", "culture", "growth", "specimen"]
)
```

---

### 3. section_patterns ⭐ NEW
**Purpose**: Detect clinical report structure via section headers.

Extracts section headers like `Findings:`, `Impression:`, `DIAGNOSIS:`, etc., and scores documents on how well the found headers cover the section terms derived from the query definition:

- If required section terms (query terms longer than 3 characters, stopwords excluded) are matched:
  `score = min(min(matched / required, 0.6) + min(found_headers × 0.05, 0.3), 1.0)`
- If no required terms are matched but headers exist:
  `score = min(found_headers × 0.1, 0.4)`
- Raw scores are percentile-normalized (5th–95th percentile) and clipped to [0, 1].

Custom section headers can be supplied via the `custom_sections` parameter of `score_by_section_patterns`.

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

Dynamically detects header-like lines (short lines whose first word is
capitalised, e.g. `Radiology Report`, `Discharge Summary`) — there are no
hard-coded report types. Documents are scored on the overlap between the
detected header words and the terms in the query name plus aliases:

- `score = min(matched_terms / required_terms, 0.95)` when at least one query
  term appears in a header, otherwise `0.0`

**Toggle**: `use_document_type_headers: True` (default: False)

**Pros**:
- Direct document type identification
- High precision when headers present
- Adapts to any query without hard-coded types

---

### 6. clinical_patterns ⭐ NEW
**Purpose**: Detect domain-specific clinical terminology.

Categories of patterns (intended design):

| Category | Patterns |
|----------|----------|
| Medication | Paracetamol, Aspirin, dosages (mg/g/ml) |
| Procedure | Biopsy, Resection, CT scan, MRI, X-ray |
| Liver | ALT, AST, bilirubin, cirrhosis, fibrosis |
| Discharge | Admission date, discharge date, follow-up |

**Toggle**: `use_clinical_patterns: True` (default: False)

> **Known Issue:** this toggle is not functional yet. `rules.py` imports
> `score_by_clinical_patterns` from `textual_patterns.py`, but that function
> is not implemented — enabling the toggle raises `ImportError`. The method
> is disabled by default, so the rest of the pipeline is unaffected.

**Pros** (once implemented):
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
| ≥5 | min(0.7 + (count - 5) × 0.05, 0.9) |

The raw scores are then percentile-normalized (5th-95th percentile) and
clipped to [0, 1]. If no custom `date_patterns` are supplied, defaults are
used (`DD/MM/YYYY` and `YYYY-MM-DD`).

**Toggle**: `use_temporal_density: True` (default: False)

---

### 8. abbreviation_density ⭐ NEW
**Purpose**: Detect medical abbreviation density.

Searches for common medical abbreviations (intended design):
- Labs: BMP, CMP, LFT, RFT, CBC, WBC, RBC
- Units: ED, ICU, ITU, HDU
- Common: PRN, NPO

Scoring based on abbreviation count (similar to temporal_density).

**Toggle**: `use_abbreviation_density: True` (default: False)

> **Known Issue:** this toggle is not functional yet. `rules.py` imports
> `score_by_medical_abbreviations` from `textual_patterns.py`, but that
> function is not implemented — enabling the toggle raises `ImportError`.
> The method is disabled by default, so the rest of the pipeline is
> unaffected.

---

## Developer Note: Formatting

The doctype rule modules are formatted with Black:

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
    # "use_clinical_patterns": True,  # not implemented yet (Known Issue)
    "use_temporal_density": True,
    "weight_temporal_density": 0.1,
    # "use_abbreviation_density": True,  # not implemented yet (Known Issue)
}

result_df, _ = classify_documents(df=dfd, queries=[query], config=config)
```

### Custom Weights for Radiology Report

```python
# Weight structural patterns higher (echocardiograms have many sections)
config = {
    "use_section_patterns": True,
    "weight_section_patterns": 0.3,  # Higher weight for structure
    "use_ngram_patterns": True,
    "weight_ngram_patterns": 0.15,
    "use_document_type_headers": True,
    "weight_document_type_headers": 0.2,
}

result_df, _ = classify_documents(df=dfd, queries=[radiology_query], config=config)
```

### Benchmarking Different Methods

```python
import pandas as pd

# Create test configuration variants
methods = {
    "baseline": {"use_section_patterns": False},
    "section_only": {"use_section_patterns": True, "weight_section_patterns": 0.2},
    "ngram_only": {"use_ngram_patterns": True, "weight_ngram_patterns": 0.2},
    "headers_only": {
        "use_document_type_headers": True,
        "weight_document_type_headers": 0.2,
    },
    "all_methods": {
        "use_section_patterns": True,
        "use_ngram_patterns": True,
        "use_document_type_headers": True,
        "use_temporal_density": True,
        # "use_clinical_patterns": True,  # not implemented yet (Known Issue)
        # "use_abbreviation_density": True,  # not implemented yet
    },
}

results = {}
for method_name, cfg in methods.items():
    result_df, _ = classify_documents(df=dfd, queries=[query], config=cfg)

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

*Note: illustrative example only — actual performance depends on your dataset. Run the benchmark scripts in `pat2vec/pat2vec_semantic/benchmarks/` to find an optimal configuration. Note that `use_clinical_patterns` and `use_abbreviation_density` are not functional yet (see Known Issues above), so exclude them from "all methods" runs.*

---

## Method Selection Guide

Choose methods based on your document types:

### Radiology Reports (Echocardiograms, CT, MRI)
- ✅ `section_patterns` (high) - Cardiac structure sections
- ✅ `document_type_headers` - "Radiology Report", "Imaging Report"
- ⚠️ `clinical_patterns` - Imaging terminology (not implemented yet)

### Discharge Summaries
- ✅ `temporal_density` - Admission/discharge dates
- ✅ `document_type_headers` - "Discharge Summary"
- ✅ `ngram_patterns` - Semantic phrasing matching

### Pathology/Liver Histology Reports
- ✅ `section_patterns` - DIAGNOSIS, Specimen sections
- ⚠️ `clinical_patterns` - Liver markers (ALT, AST, bilirubin) (not implemented yet)
- ⚠️ `abbreviation_density` - Medical abbreviations (not implemented yet)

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
from pat2vec.pat2vec_semantic.doctype.rules import (
    score_text_cues,
    score_by_section_patterns,
)

# Text cues (requires query with text_cues defined)
cue_scores = score_text_cues(df, "radiology_report")

# Section patterns
section_scores = score_by_section_patterns(
    df, "radiology_report", definition="Radiology report with findings and impression"
)["section_score"]
```

### Fuse Scores Manually

```python
from pat2vec.pat2vec_semantic.doctype.rules import fuse_rule_scores
import numpy as np

scores_dict = {
    "section_patterns": section_scores,
    "ngram_patterns": ngram_scores,
    "clinical_patterns": clinical_scores,
}

# Equal weights
fused = fuse_rule_scores(scores_dict)
# Or custom weights
custom_weights = {
    "section_patterns": 0.4,
    "ngram_patterns": 0.3,
    "clinical_patterns": 0.3,
}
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
radiology_config = {"use_section_patterns": True, "weight_section_patterns": 0.3}

# Discharge benefits from temporal/abbreviation
discharge_config = {
    "use_temporal_density": True,
    "weight_temporal_density": 0.2,
    # "use_abbreviation_density": True,  # not implemented yet (Known Issue)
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
- [Query Definitions](Document-Type-Classification.md#doctypequery-objects-advanced)
