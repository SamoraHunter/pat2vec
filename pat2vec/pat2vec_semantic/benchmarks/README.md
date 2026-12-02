# ModernBERT Document Classification Benchmark

This script runs a benchmark on synthetic clinical data to evaluate ModernBERT's document classification performance using zero-shot learning.

## Overview

The benchmark:
1. Loads documents from a CSV file
2. Normalizes and filters document descriptions
3. Selects top K labels by frequency for classification
4. Splits data into train/test sets (80/20 by default)
5. Initializes the ModernBERT service
6. Classifies test documents using zero-shot learning
7. Computes accuracy, precision, recall, F1 scores

## Usage

```bash
cd /workspaces/pat2vec

# Basic usage with defaults (synthetic data, 10 labels, 80/20 split)
./pat2vec_env_0/bin/python pat2vec/pat2vec_semantic/benchmarks/modernbert_benchmark.py

# Custom parameters
./pat2vec_env_0/bin/python pat2vec/pat2vec_semantic/benchmarks/modernbert_benchmark.py \
    --csv-path pat2vec/pat2vec_semantic/util/synthetic_clinical_data.csv \
    --output /tmp/modernbert_results.json \
    --n-labels 10 \
    --test-size 0.2 \
    --random-state 42
```

## Arguments

| Argument | Default | Description |
|----------|---------|-------------|
| `csv_path` | `util/synthetic_clinical_data.csv` | Path to CSV with synthetic clinical data |
| `output` | `/tmp/modernbert_results.json` | Output path for results JSON |
| `text_col` | `body_analysed` | Column containing document text |
| `desc_col` | `document_description` | Column containing document descriptions as labels |
| `n_labels` | 10 | Number of top labels to select for classification |
| `test_size` | 0.2 | Test split ratio |
| `random_state` | 42 | Random seed for reproducibility |

## Output

The benchmark produces:
- Console output with accuracy, precision, recall, F1 scores
- Per-class metrics (when sufficient samples available)
- JSON file with full results including classification report

Example console output:
```
===========================================================================
RESULTS
===========================================================================

Accuracy:       25.00%
Precision (W):  6.25%
Recall (W):     25.00%
F1-Score (W):   10.00%

Majority class baseline: 3.70%
```

## Notes

- The synthetic dataset is small (20 documents, 2 per class), so metrics may vary significantly
- For more reliable benchmarks, use a larger dataset with at least 10+ samples per class
- The benchmark automatically detects small datasets and switches from stratified to random splitting
- All ModernBERT processing runs on CPU (`force_cpu=True`)

## Integration

This benchmark uses the same methods as pat2vec's document classification system:
- `ModernBertService`: Main service for zero-shot classification
- `classify_single_with_descriptions`: Single-label classifier with label descriptions
- Document embeddings and similarity matching
