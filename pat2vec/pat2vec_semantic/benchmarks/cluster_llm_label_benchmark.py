#!/usr/bin/env python3
r"""Cluster-based LLM document labelling benchmark using synthetic clinical data.

This script benchmarks the document labelling pipeline which:
1. Clusters documents using K-Means or HDBSCAN (auto-k detection)
2. Samples from each cluster for labeling
3. Uses LLM to generate cluster labels
4. Benchmarks accuracy against ground truth

Usage:
    python pat2vec/pat2vec_semantic/benchmarks/cluster_llm_label_benchmark.py

Optional arguments:
    --csv-path PATH        Path to CSV with synthetic data (default: synthetic_clinical_data.csv)
    --output PATH          Path to save results JSON (default: /tmp/cluster_labeller_results.json)
    --text-col NAME        Column containing document text (default: body_analysed)
    --desc-col NAME        Column containing document descriptions (default: document_description)
    --n-clusters N         Number of clusters (auto-detect if not specified)
    --use-llm              Use LLM for labeling (requires Ollama endpoint)
    --no-llm               Use majority vote instead of LLM (default for small datasets)

Example:
    python pat2vec/pat2vec_semantic/benchmarks/cluster_llm_label_benchmark.py \\
        --csv-path pat2vec/pat2vec_semantic/util/synthetic_clinical_data.csv

"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

try:
    import pandas as pd
except ImportError:
    print("Error: pandas is required for this benchmark")
    sys.exit(1)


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


def run_cluster_llm_label_benchmark(
    csv_path: str | Path,
    output_path: str | Path = "/tmp/cluster_labeller_results.json",
    text_column: str = "body_analysed",
    description_column: str = "document_description",
    n_clusters: int | None = None,
    use_llm: bool = False,
) -> dict:
    """Run cluster-based LLM document labelling benchmark.

    Args:
        csv_path: Path to CSV file with synthetic clinical data
        output_path: Path to save results JSON
        text_column: Column containing document text for clustering
        description_column: Column containing document descriptions as labels
        n_clusters: Number of clusters (auto-detect if None)
        use_llm: Use LLM for labelling instead of majority vote

    Returns:
        Dict with metrics and results

    """
    csv_path = Path(csv_path)

    if not csv_path.exists():
        print(f"ERROR: CSV file not found: {csv_path}")
        sys.exit(1)

    output_path = Path(output_path).resolve()
    output_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        from pat2vec.pat2vec_semantic.document_labeller import Config, DocLabeler
    except ImportError as e:
        print("ERROR: Cannot import document_labeller module")
        print("Please ensure pat2vec package dependencies are installed.")
        print(f"Import error details: {e}")
        sys.exit(1)

    print("=" * 75)
    print("CLUSTER-BASED LLM DOCUMENT LABELLING BENCHMARK")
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

    # Create config
    config = Config()
    if n_clusters is not None:
        config.n_clusters = n_clusters

    # Initialize DocLabeler
    labeler = DocLabeler(config=config.to_dict())

    print("\n" + "=" * 75)
    print("RUNNING DOCUMENT LABELLING PIPELINE")
    print("=" * 75)

    try:
        results = labeler.label_documents(
            csv_path=str(csv_path),
            text_column=text_column,
            true_label_column=description_column,
        )

        # Compute metrics from results
        metrics = results.get("metrics", {})

        accuracy = metrics.get("accuracy", 0)
        precision = metrics.get("precision_weighted", 0)
        recall = metrics.get("recall_weighted", 0)
        f1 = metrics.get("f1_weighted", 0)

        # Display results
        print("\n" + "=" * 75)
        print("RESULTS")
        print("=" * 75)

        print(f"\nAccuracy:       {accuracy * 100:.2f}%")
        print(f"Precision (W):  {precision * 100:.2f}%")
        print(f"Recall (W):     {recall * 100:.2f}%")
        print(f"F1-Score (W):   {f1 * 100:.2f}%")

        # Per-class metrics if available
        if "classification_report" in results:
            report_dict = results["classification_report"]
            unique_labels = results.get("unique_labels", [])

            print("\nPer-class metrics:")
            for label in sorted(unique_labels):
                if label in report_dict and label not in [
                    "accuracy",
                    "macro avg",
                    "weighted avg",
                ]:
                    p = report_dict[label].get("precision", 0) * 100
                    r = report_dict[label].get("recall", 0) * 100
                    f = report_dict[label].get("f1-score", 0) * 100
                    support = report_dict[label].get("support", 0)
                    print(
                        f"  {label[:40]:<40s}: P={p:.1f}% R={r:.1f}% F1={f:.1f}% (n={support})",
                    )

        # Prepare final results
        unique_descriptions = (
            df[description_column].dropna().astype(str).str.strip().unique()
        )
        n_classes = len(unique_descriptions)

        metrics_output = {
            "accuracy": float(accuracy),
            "precision_weighted": float(precision),
            "recall_weighted": float(recall),
            "f1_weighted": float(f1),
            "n_clusters": results.get("n_clusters", 0),
            "n_classes": n_classes,
            "n_documents": len(df),
        }

        output_results = {
            "timestamp": datetime.now().isoformat(),
            "csv_path": str(csv_path.resolve()),
            "text_column": text_column,
            "description_column": description_column,
            "use_llm": use_llm,
            "metrics": metrics_output,
            "classification_report": results.get("classification_report", {}),
            "unique_labels": list(unique_descriptions),
        }

    except Exception as e:
        print(f"ERROR during labelling: {e}")
        import traceback

        traceback.print_exc()
        sys.exit(1)

    # Save results
    print(f"\nSaving results to: {output_path}")
    with open(output_path, "w") as f:
        json.dump(output_results, f, indent=2)

    print("\n" + "=" * 75)
    print("BENCHMARK COMPLETE")
    print("=" * 75)

    return output_results


def main():
    parser = argparse.ArgumentParser(
        description="Cluster-based LLM Document Labelling Benchmark",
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
        default="/tmp/cluster_labeller_results.json",
        help="Output path for results JSON",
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
        "--n-clusters",
        type=int,
        default=None,
        help="Number of clusters (auto-detect if not specified)",
    )
    parser.add_argument(
        "--use-llm",
        action="store_true",
        help="Use LLM for labelling (requires Ollama endpoint)",
    )
    parser.add_argument(
        "--no-llm",
        action="store_false",
        dest="use_llm",
        help="Use majority vote instead of LLM (default)",
    )

    args = parser.parse_args()

    results = run_cluster_llm_label_benchmark(
        csv_path=args.csv_path,
        output_path=args.output,
        text_column=args.text_col,
        description_column=args.desc_col,
        n_clusters=args.n_clusters,
        use_llm=args.use_llm,
    )

    print("\nFinal Metrics:")
    print(f"  Accuracy: {results['metrics']['accuracy'] * 100:.2f}%")
    print(
        f"  Precision (weighted): {results['metrics']['precision_weighted'] * 100:.2f}%",
    )
    print(
        f"  Recall (weighted): {results['metrics']['recall_weighted'] * 100:.2f}%",
    )
    print(f"  F1-Score (weighted): {results['metrics']['f1_weighted'] * 100:.2f}%")


if __name__ == "__main__":
    main()
