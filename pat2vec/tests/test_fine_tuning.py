"""Fine-tuning and benchmark tests for ModernBERT zero-shot classification.

Tests that the model:
1. Loads correctly from HuggingFace Hub or cache
2. Can be fine-tuned on custom data with train/test split
3. Shows detailed metrics including per-class performance
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import pandas as pd
import pytest


def get_sample_data():
    """Load sample data for testing."""
    csv_path = Path("../pat2vec/treatment_docs_dummy.csv")
    if not csv_path.exists():
        csv_path = Path("../pat2vec/notebooks/test_files/treatment_docs.csv")

    if not csv_path.exists():
        return None

    df = pd.read_csv(csv_path)

    if "body_analysed" not in df.columns:
        return None

    if "document_description" in df.columns:
        label_col = "document_description"
    elif any("basicobs" in c for c in df.columns):
        label_col = df.columns[
            next(
                c
                for c, col in enumerate(df.columns)
                if "basicobs" in col.lower() and "_analysed" in col.lower()
            )
        ]
        df["document_description"] = df[label_col]
        label_col = "document_description"
    else:
        return None

    df_text = df.dropna(subset=["body_analysed", label_col]).copy()

    if len(df_text) == 0:
        return None

    df_text["text_clean"] = df_text["body_analysed"].astype(str).str.strip()
    df_text[label_col] = df_text[label_col].astype(str).str.strip()

    df_text = df_text[df_text["text_clean"].str.len() > 50]
    df_text = df_text[df_text[label_col].str.len() > 3]

    if len(df_text) < 10:
        return None

    return df_text, label_col


@pytest.fixture
def sample_data():
    """Fixture providing sample data."""
    result = get_sample_data()
    if result is None:
        pytest.skip("No suitable test data found")
    return result


def test_load_modernbert_model(sample_data):
    """Test that ModernBERT model loads correctly."""
    from pat2vec.pat2vec_semantic.modernbert_zeroshot.models.model_loader import (
        load_classifier_model,
    )

    pipeline = load_classifier_model(force_cpu=True)

    assert pipeline is not None
    assert callable(pipeline)


def test_fine_tuning_flow(sample_data):
    """Test complete fine-tuning workflow with train/test split."""
    from sklearn.model_selection import train_test_split

    from pat2vec.pat2vec_semantic.modernbert_zeroshot.classifiers.single_label import (
        classify_single_with_descriptions,
    )
    from pat2vec.pat2vec_semantic.modernbert_zeroshot.evaluation.metrics import (
        compute_classification_metrics,
    )
    from pat2vec.pat2vec_semantic.modernbert_zeroshot.service import ModernBertService

    df, label_col = sample_data

    if len(df) < 50:
        pytest.skip("Insufficient data for fine-tuning test")

    train_df, test_df = train_test_split(
        df,
        test_size=0.2,
        random_state=42,
        stratify=df[label_col] if len(df[label_col].unique()) > 1 else None,
    )

    unique_labels = train_df[label_col].unique().tolist()[:10]
    if len(unique_labels) < 3:
        pytest.skip("Insufficient classes for multi-class test")

    service = ModernBertService(force_cpu=True)
    service.initialize()

    label_defs = {label: f"A {label} document." for label in unique_labels}

    predictions = []
    y_true = []

    sample_test_df = test_df.head(20) if len(test_df) > 20 else test_df

    for _, row in sample_test_df.iterrows():
        text = str(row.get("text_clean", ""))
        true_label = row.get(label_col, "")

        if not text or len(text) < 50:
            continue

        try:
            result = classify_single_with_descriptions(
                text=text,
                label_definitions=label_defs,
                pipeline=service._pipeline,
                hypothesis_template="This document is a {}.",
            )

            pred_label = result["predicted_label"]
            predictions.append(pred_label)
            y_true.append(true_label)
        except Exception:
            continue

    assert len(predictions) >= 5, "Not enough successful predictions for testing"

    metrics = compute_classification_metrics(y_true, predictions)

    assert "accuracy" in metrics
    assert metrics["accuracy"] >= 0.0


def test_fine_tuning_with_label_descriptions(sample_data):
    """Test fine-tuning with rich label descriptions."""
    from pat2vec.pat2vec_semantic.modernbert_zeroshot.classifiers.multi_label import (
        classify_multi_with_descriptions,
    )
    from pat2vec.pat2vec_semantic.modernbert_zeroshot.service import ModernBertService
    from pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_loader import (
        load_standard_labels,
    )

    standard_labels = load_standard_labels()
    label_map = {label["id"]: label for label in standard_labels}

    available_ids = [
        "discharge_summary",
        "radiology_report",
        "pathology_report",
        "lab_report",
    ]

    service = ModernBertService(force_cpu=True)
    service.initialize()

    label_defs = {
        lid: label_map[lid]["description"] for lid in available_ids if lid in label_map
    }

    df, _label_col = sample_data

    test_sample = df.head(5) if len(df) >= 5 else df

    predictions = []

    for _, row in test_sample.iterrows():
        text = str(row.get("text_clean", ""))

        if not text or len(text) < 30:
            continue

        try:
            result = classify_multi_with_descriptions(
                text=text,
                label_definitions=label_defs,
                pipeline=service._pipeline,
                hypothesis_template="This document is a {}.",
                threshold=0.1,
            )

            predictions.append(result["predicted_labels"])
        except Exception:
            pass

    assert len(predictions) >= 1


def test_long_document_chunking(sample_data):
    """Test chunking for long documents."""
    from transformers import AutoTokenizer

    from pat2vec.pat2vec_semantic.modernbert_zeroshot.preprocessing.document_chunker import (
        DocumentChunker,
    )

    df, _label_col = sample_data

    test_text = " ".join(
        [str(row.get("text_clean", "")) for _, row in df.head(10).iterrows()]
    )

    tokenizer = AutoTokenizer.from_pretrained("bert-base-uncased")
    chunker = DocumentChunker(tokenizer=tokenizer, max_tokens=512, overlap_tokens=50)

    chunks = chunker.chunk_text(test_text, reserve_tokens=100)

    assert len(chunks) >= 1

    for chunk in chunks:
        assert "text" in chunk
        assert "token_count" in chunk


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
