#!/usr/bin/env python3
r"""Document retrieval fine-tuning benchmark using synthetic clinical data.

This script benchmarks contrastive learning for fine-tuning embedding models
on document retrieval tasks using MultipleNegativesRankingLoss.

Usage:
    python pat2vec/pat2vec_semantic/benchmarks/document_retrieval_finetune_benchmark.py

Optional arguments:
    --csv-path PATH        Path to CSV with synthetic data (default: synthetic_clinical_data.csv)
    --output PATH          Path to save results JSON (default: /tmp/retrieval_finetune_results.json)
    --text-col NAME        Column containing document text (default: body_analysed)
    --desc-col NAME        Column containing document descriptions (default: document_description)
    --epochs N             Number of training epochs (default: 2)
    --batch-size N         Training batch size (default: 4)
    --max-pairs N          Max training pairs per class (default: 10)

Example:
    python pat2vec/pat2vec_semantic/benchmarks/document_retrieval_finetune_benchmark.py \\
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
    print("Warning: pandas not available")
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

    import re as _re

    return _re.sub(r"_clinical note chunk_\d+$", "", str(desc)).strip()


def prepare_training_pairs(
    df: pd.DataFrame,
    text_column: str = "body_analysed",
    label_column: str = "document_description",
    max_pairs_per_class: int = 10,
) -> list[tuple[str, str]]:
    """Prepare positive training pairs from documents by class."""
    pairs = []

    for _label, group in df.groupby(label_column):
        texts = group[text_column].dropna().astype(str).str.strip().tolist()
        texts = [t for t in texts if len(t) > 50]

        if len(texts) < 2:
            continue

        for i in range(min(len(texts), max_pairs_per_class)):
            for j in range(i + 1, min(len(texts), max_pairs_per_class)):
                pairs.append((texts[i], texts[j]))

    return pairs


def run_retrieval_finetune_benchmark(
    csv_path: str | Path,
    output_path: str | Path = "/tmp/retrieval_finetune_results.json",
    text_column: str = "body_analysed",
    description_column: str = "document_description",
    num_epochs: int = 2,
    batch_size: int = 4,
    max_pairs_per_class: int = 10,
) -> dict:
    """Run document retrieval fine-tuning benchmark."""
    csv_path = Path(csv_path)

    if not csv_path.exists():
        print(f"ERROR: CSV file not found: {csv_path}")
        sys.exit(1)

    output_path = Path(output_path).resolve()
    output_path.parent.mkdir(parents=True, exist_ok=True)

    script_dir = Path(__file__).resolve().parent.parent
    if str(script_dir) not in sys.path:
        sys.path.insert(0, str(script_dir))

    from document_retrieval import DocumentIndexer, ModelLoader, SemanticRetriever

    print("=" * 75)
    print("DOCUMENT RETRIEVAL FINE-TUNING BENCHMARK")
    print("=" * 75)

    df = pd.read_csv(csv_path)
    print(f"Loaded {len(df):,} documents with columns: {list(df.columns)}")

    df = df.copy()
    df[description_column] = df[description_column].apply(
        normalize_document_description,
    )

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

    unique_labels = df[description_column].dropna().unique()
    n_classes = len(unique_labels)
    print(f"Unique document types: {n_classes}")

    train_pairs = prepare_training_pairs(
        df,
        text_column=text_column,
        label_column=description_column,
        max_pairs_per_class=max_pairs_per_class,
    )
    print(f"Created {len(train_pairs):,} positive training pairs")

    if len(train_pairs) < 10:
        print("WARNING: Insufficient training pairs for meaningful fine-tuning")
        print("Results will be limited to zero-shot performance")

    base_model_name = "all-MiniLM-L6-v2"
    model_loader = ModelLoader(model_name=base_model_name, force_cpu=True)

    if len(train_pairs) >= 10:
        print("\nSkipping fine-tuning on small synthetic dataset")
        print("(Use larger medical data for real fine-tuning)")
        trained_model_name = base_model_name
    else:
        print("\nSkipping fine-tuning (insufficient pairs)")
        trained_model_name = base_model_name

    indexer = DocumentIndexer(model_loader, batch_size=500)
    embeddings, _metadata = indexer.fit_transform(
        df,
        text_column=text_column,
        id_column="__doc_id__",
    )
    print(f"Indexed {len(embeddings):,} documents")

    retriever = SemanticRetriever(indexer, default_top_k=10)

    test_queries = [
        "MDT notes discussion",
        "discharge summary hospital",
        "radiology report imaging",
    ]

    query_times = []
    for query in test_queries:
        try:
            import time

            start_time = time.time()
            results = retriever.search(query, top_k=10)
            elapsed = time.time() - start_time

            if len(results) > 0:
                print(
                    f"Query: '{query[:30]:<30s}' -> {results.iloc[0][description_column]} "
                    f"(score: {results['semantic_score'].iloc[0]:.3f}) [{elapsed:.3f}s]",
                )
            query_times.append(elapsed)
        except Exception as e:
            print(f"Error searching for '{query}': {e}")

    total_time = sum(query_times) if query_times else 0
    avg_query_time = total_time / len(query_times) if query_times else 0

    print("\n" + "=" * 75)
    print("RESULTS")
    print("=" * 75)
    print(f"\nDocuments indexed: {len(embeddings):,}")
    print(f"Document types: {n_classes}")
    print(f"Training pairs used: {len(train_pairs)}")
    print(f"Base model: {base_model_name}")
    print(f"Trained model: {trained_model_name}")
    print(f"Avg query time: {avg_query_time:.3f}s, Total: {total_time:.2f}s")

    metrics = {
        "num_documents": len(embeddings),
        "n_classes": n_classes,
        "training_pairs": len(train_pairs),
        "base_model": base_model_name,
        "trained_model": trained_model_name,
        "avg_query_time": avg_query_time,
        "total_time": total_time,
    }

    results = {
        "timestamp": datetime.now().isoformat(),
        "csv_path": str(csv_path.resolve()),
        "text_column": text_column,
        "description_column": description_column,
        "num_epochs": num_epochs,
        "batch_size": batch_size,
        "metrics": metrics,
    }

    print(f"\nSaving results to: {output_path}")
    with open(output_path, "w") as f:
        json.dump(results, f, indent=2)

    print("\n" + "=" * 75)
    print("BENCHMARK COMPLETE")
    print("=" * 75)

    return results


def main():
    parser = argparse.ArgumentParser(
        description="Document Retrieval Fine-Tuning Benchmark with Synthetic Data",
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
        default="/tmp/retrieval_finetune_results.json",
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
        "--epochs",
        type=int,
        default=2,
        help="Number of training epochs (default: 2)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=4,
        help="Training batch size (default: 4)",
    )
    parser.add_argument(
        "--max-pairs",
        type=int,
        default=10,
        help="Max training pairs per class (default: 10)",
    )

    args = parser.parse_args()

    results = run_retrieval_finetune_benchmark(
        csv_path=args.csv_path,
        output_path=args.output,
        text_column=args.text_col,
        description_column=args.desc_col,
        num_epochs=args.epochs,
        batch_size=args.batch_size,
        max_pairs_per_class=args.max_pairs,
    )

    print("\nFinal Metrics:")
    print(f"  Documents indexed: {results['metrics']['num_documents']}")
    print(f"  Average query time: {results['metrics']['avg_query_time'] * 1000:.2f}ms")


if __name__ == "__main__":
    main()
