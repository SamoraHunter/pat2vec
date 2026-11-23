# Query-Driven Document Classification - User Guide

This guide explains how to use pat2vec's query-driven document classification to find specific document types (like microbiology reports) across large collections of clinical documents.

## The Problem

You have a large dataframe of clinical documents and want to:
1. Find all microbiology reports
2. Identify MDT (Multidisciplinary Team) notes
3. Locate radiology reports or discharge summaries
4. Discover unknown document types in your data

Without this tool, you'd need to manually read through thousands of documents - or build a custom classifier from scratch.

## The Solution

pat2vec's **doctype module** provides a cascade classification system that:
- Uses natural language definitions (no training required)
- Runs in milliseconds per document
- Scales to 100k+ documents via template deduplication
- Provides explainability with evidence quotes

---

## Quick Start: Find Microbiology Reports

### Step 1: Load Your Data

```python
import pandas as pd

# Your large dataframe of clinical documents
dfd = pd.read_csv("your_clinical_documents.csv")

print(f"Loaded {len(dfd):,} documents")
print(dfh.head())
```

Your dataframe should have columns like:
- `document_guid`: Unique document ID
- `client_idcode`: Patient ID
- `document_description`: Title/summary of the document
- `body_analysed`: Full text content

### Step 2: Define What "Microbiology Report" Means

```python
from pat2vec.pat2vec_semantic.doctype import DocTypeQuery

# Define your document type by natural language description
microbiology_query = DocTypeQuery(
    name="microbiology_report",
    definition="Laboratory report containing microbial culture, sensitivity testing, or PCR results from clinical specimens",
    aliases=["culture result", "MC&S", "lab microbiology"],
    text_cues=[
        "organism",  # Indicates microbes are described
        "sensitivities",  # Sensitivity testing pattern
        "growth",  # Culture growth patterns
        "no growth",  # Control verification
        "specimen",  # Clinical specimen type
    ],
)
```

**Why this works:** The algorithm searches for these keywords and phrases in documents, scoring how well each matches your definition.

### Step 3: Run the Classification Pipeline

```python
from pat2vec.pat2vec_semantic.doctype import classify_documents

# Run classification on all documents
result_df, report = classify_documents(
    df=dfd,
    queries=[microbiology_query],
    text_col="body_analysed",  # Column with document text
    desc_col="document_description",  # Column with titles
)

print(f"Processed {report['total_docs']:,} documents")
```

### Step 4: View the Results

The pipeline adds new columns to your dataframe:

| Column | Description |
|--------|-------------|
| `doctype_score__microbiology_report` | Score [0,1] indicating how well document matches microbiology report definition |
| `doctype_pred__microbiology_report` | Boolean prediction (True if score ≥ 0.5) |

```python
# Show all documents that are likely microbiology reports
positive_scores = result_df["doctype_score__microbiology_report"] >= 0.5

print(f"Found {positive_scores.sum()} potential microbiology reports")

# View high-confidence matches
high_confidence = result_df[positive_scores].nlargest(
    10, "doctype_score__microbiology_report"
)
high_confidence[
    ["document_guid", "document_description", "doctype_score__microbiology_report"]
]
```

### Step 5: Get Top Classification

If you have multiple query types defined:

```python
from pat2vec.pat2vec_semantic.doctype import top1_classification

# Define more queries
mdt_query = DocTypeQuery(
    name="mdt_note",
    definition="Multidisciplinary team meeting discussion notes",
    text_cues=["MDT", "multidisciplinary", "team meeting"]
)

# Classify against multiple types
queries = [microbiology_query, mdt_query]
result_df, _ = classify_documents(df=dfd, queries=queries, ...)

# Get best match per document
top1_df = top1_classification(result_df, ["microbiology_report", "mdt_note"])

# Show most likely type for each document
top1_df[["document_guid", "doctype_top1", "doctype_top1_confidence"]].head()
```

---

## How It Works (The Cascade Pipeline)

### Stage 1: Rule-Based Scoring (Fast - milliseconds)

The system looks for text cues in your query definition:

```python
# Example rule match
text_cues = ["organism", "sensitivities", "growth"]
document_text = (
    "Organism identified: E. coli. Sensitivities show resistance to amoxicillin."
)

score = 0.7  # Matches multiple keywords
```

**Advantage:** No heavy computations, works offline immediately

### Stage 2: Embedding-Based Scoring (Fast - seconds)

Documents and query definition are converted to vectors using a local AI model:
- Checks `models/all-MiniLM-L6-v2` for the embedding model
- Falls back to HuggingFace Hub only if not found (which will fail in your environment)
- Caches embeddings so re-runs are instant

```python
# Conceptually (not actual code):
query_vector = embed("Laboratory report of microbial culture...")
doc_vector = embed(document_text)

similarity = cosine_similarity(query_vector, doc_vector)  # Score [0,1]
```

**Advantage:** Understands semantic meaning beyond keywords

### Stage 3: LLM Judge (Optional - minutes for uncertain docs)

Documents in the "uncertain band" (score between 0.25-0.75) go to an LLM:

```python
# If judge_mode="llm", prompts like this are sent:
prompt = """
Definition: Laboratory report of microbial culture or PCR results

Document Text (first 3500 chars):
{full_document}

Instructions:
1. Does this document match the definition?
2. Answer ONLY "YES" or "NO"

Response:
"""

# LLM returns YES/NO, which is converted to score [0,1]
```

**Advantage:** Highest accuracy for ambiguous cases

---

## Template Deduplication (The Key to Scale)

Clinical documents are highly templated - 80%+ may be near-identical duplicates.

```python
from pat2vec.pat2vec_semantic.doctype.preprocessing import DeduplicationManager

# The system automatically:
# 1. Hashes the first 200 characters of each document
# 2. Groups identical templates together
# 3. Scores ONE representative per template cluster
# 4. Propagates scores to all duplicates in the cluster

manager = DeduplicationManager()
manager.build_index(df, text_col="body_analysed")

print(f"Unique clusters: {manager.num_clusters:,}")
print(f"Dedupe ratio: {len(df) / manager.num_clusters:.1f}x compression")
```

**Performance impact:**
- 50,000 documents → 10,000 unique templates = **5x faster**
- Only representatives get scored with embeddings/LLM

---

## Performance Expectations

| Scenario | Time Estimate |
|----------|---------------|
| 50 documents (rules only) | < 1 second |
| 50 documents (with embeddings) | ~2 seconds |
| 5,000 documents (rules only) | ~10 seconds |
| 5,000 documents (with embeddings) | ~2 minutes |
| 50,000 documents with deduplication | ~3-5 minutes |

**Caching:** First run builds embedding cache; re-runs skip embedding computation

---

## Configuration Options

```python
result_df, report = classify_documents(
    df=dfd,
    queries=queries,
    text_col="body_analysed",
    desc_col="document_description",
    config={
        # Change embedding model (must exist locally in models/)
        "embed_model": "all-MiniLM-L6-v2",  # Default
        # Enable LLM judge for uncertain documents
        "judge_mode": "none",  # Options: "none", "llm"
        # Adjust the uncertainty band that triggers LLM review
        "uncertain_band": [0.25, 0.75],  # Documents in this range go to LLM
        # Custom cache directory
        "cache_dir": "/path/to/cache",
    },
)
```

---

## Finding Multiple Document Types

```python
# Define queries for different document types
microbiology = DocTypeQuery(
    name="microbiology_report",
    definition="Microbiology test results from clinical specimens",
    text_cues=["organism", "culture", "sensitivity", "specimen"],
)

mdt_note = DocTypeQuery(
    name="mdt_note",
    definition="Multidisciplinary team meeting discussion notes",
    text_cues=["MDT", "multidisciplinary", "team meeting", "recommendation"],
)

radiology = DocTypeQuery(
    name="radiology_report",
    definition="Imaging study results with findings and impression",
    text_cues=["CT", "MRI", "finding", "impression", "radiology"],
)

discharge = DocTypeQuery(
    name="discharge_summary",
    definition="Hospital discharge summary with final diagnosis and medications",
    text_cues=["discharge", "diagnosis", "medications", "summary"],
)

# Classify against all types
results, report = classify_documents(
    df=dfd, queries=[microbiology, mdt_note, radiology, discharge]
)

# Get counts per type
for query_name in ["microbiology_report", "mdt_note", "radiology_report"]:
    count = (results[f"doctype_pred__{query_name}"] == True).sum()
    print(f"{query_name}: {count:,}")
```

---

## Working with Results

### Filter documents by score threshold

```python
# Find high-confidence matches (score >= 0.7)
high_confidence = result_df[result_df["doctype_score__microbiology_report"] >= 0.7]

# Get uncertain documents that may need manual review
uncertain = result_df[
    (result_df["doctype_score__microbiology_report"] >= 0.3)
    & (result_df["doctype_score__microbiology_report"] <= 0.7)
]
```

### Export results for downstream analysis

```python
# Save scored documents
result_df.to_csv("documents_with_scores.csv", index=False)

# Extract only high-confidence matches
high_matches = result_df[result_df["doctype_pred__microbiology_report"]]
high_matches.to_csv("microbiology_reports_confirmed.csv", index=False)
```

### Combine with other data

```python
# Join with demographics or other patient data
patients = pd.read_csv("patient_demographics.csv")
combined = results.merge(patients, on="client_idcode")

# Analyze by patient demographics
analysis = combined.groupby("doctype_top1")["age"].mean()
```

---

## Troubleshooting

### Issue: "Cannot load embedding model"

**Cause:** The local model path doesn't exist.

**Solution:** Ensure the model is in `models/` directory:
```bash
ls /workspaces/pat2vec/models/
# Should show: all-MiniLM-L6-v2, medcat_deid_trained_...

# If missing, copy your model:
cp -r /path/to/your/model /workspaces/pat2vec/models/all-MiniLM-L6-v2
```

### Issue: Low scores for documents that should match

**Cause:** Query definition may be too narrow or text cues missing.

**Solution:** Expand your query definition:
```python
# More comprehensive query
query = DocTypeQuery(
    name="microbiology_report",
    definition="Laboratory report containing microbial culture, sensitivity testing, PCR results, OR microbiology notes",
    aliases=["culture result", "MC&S", "lab microbiology"],
    text_cues=[
        # Positive indicators
        "organism",
        "bacteria",
        "fungus",
        "yeast",
        "mold",
        "sensitivity",
        "sensitive",
        "resistant",
        "MIC",
        "growth",
        "no growth",
        "positive culture",
        "negative culture",
        # Clinical context
        "specimen",
        "clinical specimen",
        "inoculation",
        "incubation",
    ],
)
```

### Issue: Too many false positives

**Cause:** Query is too broad or negative cues needed.

**Solution:** Add negative cues to exclude certain document types:
```python
query = DocTypeQuery(
    name="microbiology_report",
    definition="...",
    text_cues=["organism", "culture"],
    negative_cues=[
        "discharge summary",  # Exclude discharge docs even if they mention organisms
        "admission note",
        "consultation",
    ],
)
```

---

## Next Steps

1. **Discover unknown types:** Use `discover_types()` to find clusters of similar documents you hadn't named

2. **Export for labeling:** Use `export_for_labelling()` to sample uncertain documents for human review

3. **Calibrate scores:** After labeling 50-100 documents, use `calibration_models` to improve score accuracy

4. **Supervised classification:** Train a model on labeled examples for better performance
