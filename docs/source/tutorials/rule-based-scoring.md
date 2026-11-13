# Tutorial: Rule-Based Scoring Methods

This tutorial demonstrates how to use the 8 rule-based scoring methods for document type classification.

## Setup

```python
import pandas as pd
from pat2vec.pat2vec_semantic.doctype import DocTypeQuery, classify_documents
```

### Sample Data

```python
# Create sample documents for testing
df = pd.DataFrame({
    "document_guid": ["doc1", "doc2", "doc3", "doc4", "doc5"],
    "client_idcode": ["P001", "P002", "P003", "P004", "P005"],
    "body_analysed": [
        # echocardiogram report (many sections)
        """
        Study ID: 162846

        Interpretation Summary
        A two-dimensional transthoracic echocardiogram was performed.

        Left Ventricle
        The left ventricle is normal in size. Normal left ventricular function (EF >=55%).

        Right Ventricle
        The right ventricle is normal size and function.

        Atria
        The left atrial size is normal. Right atrial size is normal.

        Mitral Valve
        The mitral valve leaflets appear normal with trace regurgitation.

        Findings
        No regional wall motion abnormalities noted.

        Impression
        Normal echocardiogram.
        """,

        # discharge summary (dates, summary headers)
        """
        Admission Date: 2021-01-01
        Discharge Date: 2021-01-05

        Final Diagnosis: Acute bronchitis

       Discharge Medications:
        - Paracetamol 1g Oral Daily
        - Amoxicillin 500mg Oral TDS

        Follow-up in 7 days outpatient clinic.
        """,

        # liver histology (clinical terms, abbreviations)
        """
        Specimen: Liver biopsy

        DIAGNOSIS:
        Moderate steatosis (30%)
        Mildportal inflammation
        No significant fibrosis

        Laboratory:
        ALT: 85 U/L (normal 5-35)
        AST: 72 U/L (normal 10-40)
        ALP: 120 U/L (normal 40-130)
        GGT: 45 U/L (normal <60)

        Comment:
        Findings consistent with non-alcoholic fatty liver disease.
        """,

        # MRI report
        """
        Radiology Report

        Indication: Left knee pain

        Findings:
        - Mild cartilage thinning medially
        - No meniscal tear
        - No osteophytes

        Impression:
        Mild degenerative changes of the medial compartment.
        """,

        # clinical note (few sections)
        """
        Patient presented with chest pain.
        History of hypertension and diabetes.
        ECG: NSR. Troponin T: 15 ng/L.
        Diagnosed with unstable angina.
        Admitted for further investigation.
        """
    ],
    "document_description": [
        "Cardiac Echo Report",
        "Discharge Summary",
        "Liver Histology Report",
        "Radiology MRI Report",
        "Clinical Note"
    ]
})

print(f"Documents: {len(df)}")
```

---

## Method 1: Section Patterns (Document Structure)

Detect clinical report structure via section headers.

```python
config = {
    "use_section_patterns": True,
    "weight_section_patterns": 0.2,
}

# Define query
radiology_query = DocTypeQuery(
    name="radiology_report",
    definition="Medical imaging report with findings and impression sections"
)

result_df, _ = classify_documents(
    df=df,
    queries=[radiology_query],
    config=config
)

print("\n=== Section Patterns Scores ===")
for _, row in result_df.iterrows():
    print(f"{row['document_description']}: {row['doctype_score__radiology_report']:.3f}")
```

**Expected**: Echocardiogram report > MRI report > others (due to section count).

---

## Method 2: N-Gram Patterns (Semantic Phrases)

captures semantic meaning from query definition without hardcoded keywords.

```python
config = {
    "use_ngram_patterns": True,
    "weight_ngram_patterns": 0.15,
}

result_df, _ = classify_documents(
    df=df,
    queries=[radiology_query],
    config=config
)

# N-grams from "Medical imaging report with findings and impression sections":
# ["medical", "imaging", "report", "findings", "impression", "sections"]
```

---

## Method 3: Document Type Headers

Detect explicit document type headers like "Radiology Report".

```python
config = {
    "use_document_type_headers": True,
    "weight_document_type_headers": 0.2,
}

result_df, _ = classify_documents(
    df=df,
    queries=[radiology_query],
    config=config
)
```

---

## Method 4: Clinical Patterns

Detect clinical terminology (medications, procedures, liver markers).

```python
liver_query = DocTypeQuery(
    name="liver_histology",
    definition="Liver histopathology report with tissue examination findings"
)

config = {
    "use_clinical_patterns": True,
    "weight_clinical_patterns": 0.2,
}

result_df, _ = classify_documents(
    df=df,
    queries=[liver_query],
    config=config
)
```

**Patterns matched**: ALT, AST, bilirubin, cirrhosis, fibrosis, etc.

---

## Method 5: Temporal Density

Score based on date/time marker density (clinical reports have many dates).

```python
config = {
    "use_temporal_density": True,
    "weight_temporal_density": 0.2,
}

result_df, _ = classify_documents(
    df=df,
    queries=[radiology_query],
    config=config
)
```

---

## Method 6: Abbreviation Density

Detect medical abbreviation usage.

```python
config = {
    "use_abbreviation_density": True,
    "weight_abbreviation_density": 0.2,
}

result_df, _ = classify_documents(
    df=df,
    queries=[radiology_query],
    config=config
)
```

**Abbreviations detected**: ALT, AST, ALP, GGT, CBC, WBC, etc.

---

## Comprehensive Configuration

Enable all methods with custom weights:

```python
config = {
    # Base methods (always on)
    "description_patterns": True,
    "text_cues": True,

    # New methods (toggle as needed)
    "use_section_patterns": True,
    "weight_section_patterns": 0.25,      # Structured headers

    "use_ngram_patterns": True,
    "weight_ngram_patterns": 0.15,        # Semantic phrases

    "use_document_type_headers": True,
    "weight_document_type_headers": 0.2,  # Document type markers

    "use_clinical_patterns": True,
    "weight_clinical_patterns": 0.15,     # Clinical terminology

    "use_temporal_density": True,
    "weight_temporal_density": 0.15,      # Date patterns

    "use_abbreviation_density": True,
    "weight_abbreviation_density": 0.1,   # Medical abbreviations
}

result_df, _ = classify_documents(
    df=df,
    queries=[radiology_query, liver_query],
    config=config
)

# View all scores
print("\n=== All Scores ===")
score_cols = [c for c in result_df.columns if "doctype_score" in c]
for _, row in result_df.iterrows():
    print(f"\n{row['document_description']}:")
    for col in score_cols:
        print(f"  {col}: {row[col]:.3f}")
```

---

## Benchmark Different Configurations

```python
import numpy as np

# Define configuration variants
configs = {
    "baseline": {},

    "structural_only": {
        "use_section_patterns": True,
        "weight_section_patterns": 0.3,
    },

    "semantic_only": {
        "use_ngram_patterns": True,
        "weight_ngram_patterns": 0.25,
    },

    "headers_only": {
        "use_document_type_headers": True,
        "weight_document_type_headers": 0.3,
    },

    "clinical_only": {
        "use_clinical_patterns": True,
        "weight_clinical_patterns": 0.3,
    },

    "all_methods": {
        "use_section_patterns": True,
        "use_ngram_patterns": True,
        "use_document_type_headers": True,
        "use_clinical_patterns": True,
        "use_temporal_density": True,
        "use_abbreviation_density": True,
        # Custom weights
        "weight_section_patterns": 0.25,
        "weight_ngram_patterns": 0.15,
        "weight_document_type_headers": 0.2,
        "weight_clinical_patterns": 0.15,
        "weight_temporal_density": 0.15,
        "weight_abbreviation_density": 0.1,
    }
}

# Run comparisons
import pandas as pd

def compute_metrics(result_df, query_name):
    """Compute simple recall/precision metrics."""
    score_col = f"doctype_score__{query_name}"

    # Assume top 3 docs are positives for demo
    n_positive = 3
    results = result_df.nlargest(n_positive, score_col)

    precision = n_positive / len(results) if len(results) > 0 else 0
    recall = min(n_positive / 8, 1.0)  # assume 8 total positives in dataset

    f1 = 2 * (precision * recall) / (precision + recall) if (precision + recall) > 0 else 0

    return {
        "precision": precision,
        "recall": recall,
        "f1": f1
    }

results_df = pd.DataFrame()

for method_name, config in configs.items():
    result_df, _ = classify_documents(
        df=df,
        queries=[radiology_query],
        config=config
    )

    metrics = compute_metrics(result_df, radiology_query.name)
    results_df[method_name] = metrics

print("\n=== Method Comparison (Radiology Report Query) ===")
print(results_df.T.sort_values("f1", ascending=False))
```

---

## Inspect Score Components

Debug individual method contributions:

```python
config = {
    "use_section_patterns": True,
    "use_ngram_patterns": True,
    "use_document_type_headers": True,
}

# Compute scores directly
from pat2vec.pat2vec_semantic.doctype.rules import compute_rule_scores

scores = compute_rule_scores(df, radiology_query.name, config=config)

print("\n=== Score Components for Radiology Report ===")
for key, value in scores.items():
    if key != "fused":
        mean_score = np.mean(value)
        print(f"{key}: {mean_score:.3f}")

print(f"Fused score: {np.mean(scores['fused']):.3f}")
```

---

## Custom Weights by Document Type

Different document types benefit from different methods:

```python
# Radiology reports (structural)
radiology_config = {
    "use_section_patterns": True,
    "weight_section_patterns": 0.35,      # echocardiograms have many sections

    "use_document_type_headers": True,
    "weight_document_type_headers": 0.2,  # "Radiology Report" headers

    "use_ngram_patterns": True,
    "weight_ngram_patterns": 0.15,
}

# Discharge summaries (temporal)
discharge_config = {
    "use_temporal_density": True,
    "weight_temporal_density": 0.3,        # many admission/discharge dates

    "use_abbreviation_density": True,
    "weight_abbreviation_density": 0.15,   # medical abbreviations

    "use_document_type_headers": True,
    "weight_document_type_headers": 0.2,  # "Discharge Summary" headers
}

# Pathology reports (clinical patterns)
pathology_config = {
    "use_clinical_patterns": True,
    "weight_clinical_patterns": 0.3,       # liver markers, procedures

    "use_section_patterns": True,
    "weight_section_patterns": 0.25,       # DIAGNOSIS sections

    "use_abbreviation_density": True,
    "weight_abbreviation_density": 0.15,
}
```

---

## Threshold Optimization

```python
# Test different thresholds for optimal performance
thresholds = [0.2, 0.3, 0.35, 0.4, 0.5]

for threshold in thresholds:
    config = {
        "use_section_patterns": True,
        "weight_section_patterns": 0.25,
        "prediction_threshold": threshold
    }

    result_df, _ = classify_documents(
        df=df,
        queries=[radiology_query],
        config=config
    )

    predictions = (result_df["doctype_score__radiology_report"] >= threshold).sum()
    print(f"Threshold {threshold}: {predictions} docs classified as radiology")
```

---

## Advanced: Manual Score Fusion

Combine scores manually for custom logic:

```python
from pat2vec.pat2vec_semantic.doctype.rules import fuse_rule_scores

# Get individual score arrays
section_scores = scores["section_patterns"]
ngram_scores = scores["ngram_patterns"]

# Custom fusion: weight structural more than semantic
custom_weights = {
    "section_patterns": 0.6,
    "ngram_patterns": 0.4
}

fused_scores = fuse_rule_scores(
    {"section_patterns": section_scores, "ngram_patterns": ngram_scores},
    custom_weights
)

print("\n=== Custom Fused Scores ===")
for i, score in enumerate(fused_scores):
    print(f"Doc {i}: {score:.3f}")
```

---

## See Also

- [Rule-Based Scoring Methods](Rule-Based-Scoring-Methods.md) - Method descriptions and specifications
- [Document Type Classification](Document-Type-Classification.md) - Full API documentation
- [Architecture & Pipeline](Architecture-and-Pipeline.md) - System design details
