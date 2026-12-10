#!/usr/bin/env python3
r"""ModernBERT zero-shot document classification benchmark.

This script runs a benchmark on synthetic clinical data to evaluate
ModernBERT's document classification performance using zero-shot learning.

Usage:
    python pat2vec/pat2vec_semantic/benchmarks/modernbert_benchmark.py

Optional arguments:
    --csv-path PATH        Path to CSV with synthetic data (default: synthetic_clinical_data.csv)
    --output PATH          Path to save results JSON (default: modernbert_results.json)
    --text-col NAME        Column containing document text (default: body_analysed)
    --desc-col NAME        Column containing document descriptions (default: document_description)
    --n-labels N           Number of labels to classify (default: 10, top by frequency)
    --test-size FLOAT      Test split ratio (default: 0.2)
    --random-state INT     Random seed for reproducibility (default: 42)

Example:
    python pat2vec/pat2vec_semantic/benchmarks/modernbert_benchmark.py \\
        --csv-path pat2vec/pat2vec_semantic/util/synthetic_clinical_data.csv \\
        --output modernbert_results.json \\
        --n-labels 10

"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

script_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(script_dir))

try:
    import pandas as pd
except ImportError:
    print("Warning: pandas not available")
    sys.exit(1)

try:
    from sklearn.metrics import (
        accuracy_score,
        classification_report,
        f1_score,
        precision_score,
        recall_score,
    )
    from sklearn.model_selection import train_test_split

    SKLEARN_AVAILABLE = True
except ImportError:
    print("Warning: sklearn not available")
    SKLEARN_AVAILABLE = False

from modernbert_zeroshot.classifiers.single_label import (
    classify_single_with_descriptions,
)
from modernbert_zeroshot.service import ModernBertService


def normalize_document_description(desc: str) -> str:
    """Normalize document descriptions to canonical forms."""
    if not isinstance(desc, str) or desc is None:
        return desc

    desc_lower = desc.lower().strip()

    clinical_note_variants = [
        "clinical note",
        "clinical note chunk",
        "clinical notes",
        "clinical note chunks",
    ]

    for variant in clinical_note_variants:
        if desc_lower == variant or desc_lower.startswith(variant + " "):
            return "clinical note"

    return desc


def run_modernbert_benchmark(
    csv_path: str | Path,
    output_path: str | Path = Path(__file__).resolve().parent
    / "modernbert_results.json",
    text_column: str = "body_analysed",
    description_column: str = "document_description",
    test_size: float = 0.2,
    random_state: int = 42,
    n_selected_labels: int = 10,
) -> dict:
    """Run ModernBERT document classification benchmark on synthetic data.

    Args:
        csv_path: Path to CSV file with synthetic clinical data
        output_path: Path to save results JSON
        text_column: Column containing document text for classification
        description_column: Column containing document descriptions as labels
        test_size: Fraction of data to use for testing (default 0.2)
        random_state: Random seed for reproducibility (default 42)
        n_selected_labels: Number of top labels to select for classification

    Returns:
        Dict with metrics and results

    """
    csv_path = Path(csv_path)

    if not csv_path.exists():
        print(f"ERROR: CSV file not found: {csv_path}")
        sys.exit(1)

    output_path = Path(output_path).resolve()

    print("=" * 75)
    print("MODERNBERT DOCUMENT CLASSIFICATION BENCHMARK")
    print("=" * 75)

    # Load data
    print(f"\nLoading CSV from: {csv_path}")
    df = pd.read_csv(csv_path)
    print(f"Loaded {len(df):,} documents with columns: {list(df.columns)}")

    # Create working copy
    df = df.copy()

    # Step 1: Normalize document descriptions
    print("\nNormalize document descriptions...")
    df[description_column] = df[description_column].apply(
        normalize_document_description,
    )

    # Step 2: Filter valid documents
    initial_len = len(df)
    df = df[
        df[text_column].notna()
        & (df[text_column].astype(str).str.strip() != "")
        & df[description_column].notna()
        & (df[description_column].astype(str).str.strip() != "")
    ].copy()

    dropped_count = initial_len - len(df)
    print(f"Dropped {dropped_count:,} documents with invalid data")
    print(f"Remaining: {len(df):,} documents")

    if len(df) == 0:
        print("ERROR: No valid documents remaining after preprocessing")
        sys.exit(1)

    # Extract unique labels
    unique_descriptions = (
        df[description_column].dropna().astype(str).str.strip().unique()
    )
    n_classes_total = len(unique_descriptions)

    print(f"\nTotal unique document types found: {n_classes_total}")

    # Select top N labels by frequency
    label_counts = df[description_column].value_counts()
    selected_labels = label_counts.head(n_selected_labels).index.tolist()
    print(f"Selected {len(selected_labels)} labels for classification:")
    for label in selected_labels:
        print(f"  - {label}: {label_counts[label]:,} documents")

    # Create train/test split
    print(f"\nTrain/test split: {int((1 - test_size) * 100)}/{int(test_size * 100)}")

    clean_df = df[df[text_column].notna() & df[description_column].notna()].copy()
    label_counts_clean = clean_df[description_column].value_counts()
    rare_classes = (label_counts_clean <= 1).sum()

    if rare_classes > 0:
        print(f"Warning: {rare_classes} classes have only 1 sample")
        stratify_var = None
    elif len(clean_df) < n_selected_labels * 5:
        # For very small datasets, use non-stratified split
        print("Warning: Dataset too small for stratified split, using random split")
        stratify_var = None
    else:
        stratify_var = clean_df[description_column]

    train_df, test_df = train_test_split(
        clean_df,
        test_size=test_size,
        random_state=random_state,
        stratify=stratify_var,
    )

    print(f"Training set: {len(train_df):,} documents")
    print(f"Test set: {len(test_df):,} documents")

    # Build label definitions for classification
    print("\nBuilding label definitions...")
    templates = {
        "discharge summary": "A clinical document prepared when a patient leaves hospital.",
        "radiology report": "A report documenting the findings of a diagnostic imaging examination.",
        "pathology report": "A report documenting the examination of tissue samples to diagnose disease.",
        "lab report": "A report documenting laboratory test results including blood counts and chemistry panels.",
        "referral letter": "A letter from a primary care provider to a specialist requesting consultation.",
        "consultation note": "A note documenting a specialist consultation with patient assessment.",
        "prescription": "A written or electronic order for medication with drug name, dose, and frequency.",
        "operative report": "A detailed account of a surgical procedure including pre-operative diagnosis.",
    }

    label_definitions = {}
    for label in selected_labels:
        if pd.isna(label) or not isinstance(label, str) or not label.strip():
            continue
        clean_label = label.strip().lower()

        desc = None
        for key, value in templates.items():
            if key in clean_label or clean_label in key:
                desc = value
                break

        if desc is None:
            desc = f"A medical document of type {label}."

        label_definitions[label] = desc

    print(f"Built label definitions for {len(label_definitions)} labels")

    # Initialize ModernBERT service
    print("\nInitializing ModernBERT service...")

    service = ModernBertService(force_cpu=True)
    service.initialize()
    print("ModernBERT service initialized successfully")

    # Run classification
    print(f"\nRunning classification on {len(test_df):,} test documents...")
    predictions = []
    true_labels = []

    for idx, row in test_df.iterrows():
        text = str(row.get(text_column, ""))
        true_label = str(row.get(description_column, ""))

        if not text or len(text) < 30:
            continue

        try:
            result = classify_single_with_descriptions(
                text=text,
                label_definitions=label_definitions,
                pipeline=service._pipeline,
                hypothesis_template="This document is a {}.",
            )

            predictions.append(result["predicted_label"])
            true_labels.append(true_label)

        except Exception as e:
            print(f"Error classifying row {idx}: {e}")
            continue

    print(f"Classified {len(predictions)} test documents")

    if len(predictions) < 1:
        print("ERROR: Insufficient predictions for metrics computation")
        sys.exit(1)

    # Compute metrics
    print("\nComputing metrics...")
    y_true = true_labels
    y_pred = predictions

    accuracy = accuracy_score(y_true, y_pred)
    precision = precision_score(y_true, y_pred, average="weighted", zero_division=0)
    recall = recall_score(y_true, y_pred, average="weighted", zero_division=0)
    f1 = f1_score(y_true, y_pred, average="weighted", zero_division=0)

    print("\n" + "=" * 75)
    print("RESULTS")
    print("=" * 75)
    print(f"\nAccuracy:       {accuracy * 100:.2f}%")
    print(f"Precision (W):  {precision * 100:.2f}%")
    print(f"Recall (W):     {recall * 100:.2f}%")
    print(f"F1-Score (W):   {f1 * 100:.2f}%")

    unique_classes = sorted([str(desc) for desc in selected_labels if pd.notna(desc)])

    # Handle case where we have too few samples per class
    if len(y_true) < 5:
        print(f"\nWarning: Only {len(y_true)} test samples - per-class metrics limited")
        report_dict = classification_report(
            y_true,
            y_pred,
            output_dict=True,
            labels=unique_classes,
            zero_division=0,
        )
    else:
        random_baseline = 100.0 / len(selected_labels)
        majority_class_pct = (
            clean_df[description_column].value_counts().head(1).iloc[0]
            / len(clean_df)
            * 100
        )

        report_dict = classification_report(
            y_true,
            y_pred,
            output_dict=True,
            labels=unique_classes,
            zero_division=0,
        )

        print(
            f"\nAccuracy:       {accuracy * 100:.2f}% (random baseline: {random_baseline:.2f}%)",
        )
        print(f"Precision (W):  {precision * 100:.2f}%")
        print(f"Recall (W):     {recall * 100:.2f}%")
        print(f"F1-Score (W):   {f1 * 100:.2f}%")
        print(f"\nMajority class baseline: {majority_class_pct:.2f}%")

        print("\nPer-class metrics:")
        for label in sorted(unique_classes):
            if label in report_dict and label not in [
                "accuracy",
                "macro avg",
                "weighted avg",
            ]:
                p = report_dict[label]["precision"] * 100
                r = report_dict[label]["recall"] * 100
                f = report_dict[label]["f1-score"] * 100
                support = report_dict[label]["support"]
                print(
                    f"  {label[:40]:<40s}: P={p:.1f}% R={r:.1f}% F1={f:.1f}% (n={support})",
                )

        metrics = {
            "accuracy": float(accuracy),
            "precision_weighted": float(precision),
            "recall_weighted": float(recall),
            "f1_weighted": float(f1),
            "random_baseline": float(random_baseline),
            "majority_class_pct": float(majority_class_pct),
            "n_classes": len(selected_labels),
            "n_train": len(train_df),
            "n_test": len(test_df),
            "n_classified_samples": len(predictions),
        }

    results = {
        "timestamp": datetime.now().isoformat(),
        "csv_path": str(csv_path.resolve()),
        "text_column": text_column,
        "description_column": description_column,
        "test_size": test_size,
        "random_state": random_state,
        "n_selected_labels": n_selected_labels,
        "metrics": metrics,
        "classification_report": report_dict,
        "unique_labels": selected_labels,
        "label_definitions": label_definitions,
    }

    # Save results
    print(f"\nSaving results to: {output_path}")
    with open(output_path, "w") as f:
        json.dump(results, f, indent=2)

    print("\n" + "=" * 75)
    print("BENCHMARK COMPLETE")
    print("=" * 75)

    return results


def main():
    parser = argparse.ArgumentParser(
        description="ModernBERT Document Classification Benchmark with Synthetic Data",
    )
    parser.add_argument(
        "--csv-path",
        default=Path(__file__).resolve().parent.parent
        / "util"
        / "synthetic_clinical_data.csv",
        help="Path to CSV file with synthetic clinical data (default: util/synthetic_clinical_data.csv)",
    )
    parser.add_argument(
        "--output",
        default=Path(__file__).resolve().parent / "modernbert_results.json",
        help="Output path for results JSON (default: modernbert_results.json in same directory)",
    )
    parser.add_argument(
        "--text-col",
        default="body_analysed",
        help="Column containing document text (default: body_analysed)",
    )
    parser.add_argument(
        "--desc-col",
        default="document_description",
        help="Column containing document descriptions (default: document_description)",
    )
    parser.add_argument(
        "--n-labels",
        type=int,
        default=10,
        help="Number of labels to select for classification (default: 10)",
    )
    parser.add_argument(
        "--test-size",
        type=float,
        default=0.2,
        help="Test split size (default: 0.2)",
    )
    parser.add_argument(
        "--random-state",
        type=int,
        default=42,
        help="Random state for reproducibility (default: 42)",
    )

    args = parser.parse_args()

    results = run_modernbert_benchmark(
        csv_path=args.csv_path,
        output_path=args.output,
        text_column=args.text_col,
        description_column=args.desc_col,
        test_size=args.test_size,
        random_state=args.random_state,
        n_selected_labels=args.n_labels,
    )

    print("\nFinal Metrics:")
    print(f"  Accuracy: {results['metrics']['accuracy'] * 100:.2f}%")
    print(
        f"  Precision (weighted): {results['metrics']['precision_weighted'] * 100:.2f}%",
    )
    print(f"  Recall (weighted): {results['metrics']['recall_weighted'] * 100:.2f}%")
    print(f"  F1-Score (weighted): {results['metrics']['f1_weighted'] * 100:.2f}%")


if __name__ == "__main__":
    main()
