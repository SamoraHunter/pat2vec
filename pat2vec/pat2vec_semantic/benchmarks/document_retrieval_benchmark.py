#!/usr/bin/env python3
r"""Document retrieval benchmark using synthetic clinical data.

This script benchmarks document retrieval using the DocumentIndexer and
SemanticRetriever classes, supporting semantic search over indexed documents.

Usage:
    python pat2vec/pat2vec_semantic/benchmarks/document_retrieval_benchmark.py

Optional arguments:
    --csv-path PATH        Path to CSV with synthetic data (default: synthetic_clinical_data.csv)
    --text-col NAME        Column containing document text (default: body_analysed)
    --desc-col NAME        Column containing document descriptions (default: document_description)
    --top-k N              Number of results per query (default: 10)
    --batch-size N         Indexing batch size (default: 1000)

Example:
    python pat2vec/pat2vec_semantic/benchmarks/document_retrieval_benchmark.py \\
        --csv-path pat2vec/pat2vec_semantic/util/synthetic_clinical_data.csv

"""

from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path

try:
    import pandas as pd
except ImportError:
    print("Warning: pandas not available")
    sys.exit(1)


def normalize_document_description(desc):
    """Normalize document descriptions to canonical forms."""
    if pd.isna(desc) or not isinstance(desc, str):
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
    return re.sub(r"_clinical note chunk_\d+$", "", str(desc)).strip()


def remap_basicobs_to_description(df, description_column="document_description"):
    """Remap basicobs_itemname_analysed columns to document_description if empty."""
    basicobs_cols = [
        col
        for col in df.columns
        if "basicobs" in col.lower() and "_analysed" in col.lower()
    ]

    documents_remapped = 0
    for basicobs_col in basicobs_cols:
        item_name = (
            basicobs_col.replace("basicobs_", "")
            .replace("_analysed", "")
            .replace("_anonymized", "")
        )
        mask = (
            df[description_column].isna()
            | (df[description_column].astype(str).str.strip() == "")
        ) & df[basicobs_col].notna()
        if mask.any():
            new_desc = df.loc[mask, basicobs_col].astype(str).str.strip()
            df.loc[mask, description_column] = f"{item_name}: " + new_desc
            documents_remapped += mask.sum()
    return df, documents_remapped


def benchmark_from_csv(
    csv_path,
    text_column="body_analysed",
    label_column="document_description",
    top_k=10,
    batch_size=1000,
):
    """Run document retrieval benchmark on synthetic data.

    Args:
        csv_path: Path to CSV file with synthetic clinical data
        text_column: Column containing document text for indexing/retrieval
        label_column: Column containing document descriptions as labels
        top_k: Number of results per query
        batch_size: Batch size for indexing

    Returns:
        Dict with number of documents and classes indexed

    """
    start_time = time.time()
    print(f"\n{'=' * 60}\nLOADING DOCUMENTS\n{'=' * 60}")

    # Add pat2vec directory to path for imports
    script_dir = Path(__file__).resolve().parent.parent
    if str(script_dir) not in sys.path:
        sys.path.insert(0, str(script_dir))
    from document_retrieval import DocumentIndexer, ModelLoader, SemanticRetriever

    csv_path = Path(csv_path)
    if not csv_path.exists():
        print(f"ERROR: CSV file not found: {csv_path}")
        return {}

    df = pd.read_csv(csv_path)
    original_len = len(df)
    print(f"Loaded {original_len:,} documents")

    # Remap basicobs columns
    df, remapped_count = remap_basicobs_to_description(df, label_column)
    if remapped_count > 0:
        print(f"Documents remapped from basicobs columns: {remapped_count:,}")

    df[label_column] = df[label_column].apply(normalize_document_description)

    # Filter valid documents
    df = df[
        df[label_column].notna() & (df[label_column].astype(str).str.strip() != "")
    ].copy()
    print(f"Documents after dropping null labels: {len(df):,}")

    if text_column in df.columns:
        valid_text = df[text_column].notna() & (
            df[text_column].astype(str).str.strip() != ""
        )
        df = df[valid_text].copy()
    print(f"After filtering invalid text: {len(df):,} documents")

    if text_column not in df.columns:
        print(
            f"ERROR: Text column '{text_column}' missing. Available: {list(df.columns)}",
        )
        return {}

    valid_labels = df[label_column].notna() & (
        df[label_column].astype(str).str.strip() != ""
    )
    df_with_labels = df[valid_labels].copy()
    print(f"Documents with valid labels: {len(df_with_labels):,}")

    unique_labels = df_with_labels[label_column].dropna().unique()
    n_classes = len(unique_labels)
    print(f"Unique document types after normalization: {n_classes}")

    print(f"\n{'=' * 60}\nMODEL LOADING\n{'=' * 60}")
    model_loader = ModelLoader(model_name="all-MiniLM-L6-v2", force_cpu=True)
    print(f"Model: {model_loader.model_name}, Device: {model_loader.device}")

    print(f"\n{'=' * 60}\nINDEXING DOCUMENTS\n{'=' * 60}")
    indexer = DocumentIndexer(model_loader, batch_size=batch_size)
    embeddings, _metadata = indexer.fit_transform(
        df_with_labels,
        text_column=text_column,
        id_column="__doc_id__",
    )
    print(f"Indexed {len(embeddings):,} documents")

    retriever = SemanticRetriever(indexer, default_top_k=top_k)

    test_queries = [
        "MDT notes discussion",
        "discharge summary hospital",
        "radiology report imaging",
        "outpatient clinic letter",
        "multidisciplinary team meeting",
        "patient treatment plan",
    ]

    print(f"\n{'=' * 60}\nRETRIEVAL BENCHMARK\n{'=' * 60}")
    query_times = []
    for query in test_queries:
        search_start = time.time()
        results = retriever.search(query, top_k=top_k)
        elapsed = time.time() - search_start
        if len(results) > 0:
            print(
                f"Query: '{query}' -> {results.iloc[0][label_column]} (score: {results['semantic_score'].iloc[0]:.3f}) [{elapsed:.3f}s]",
            )
        query_times.append(elapsed)

    total_time = time.time() - start_time
    avg_query_time = sum(query_times) / len(query_times)
    print(f"\n{'=' * 60}\nSUMMARY\n{'=' * 60}")
    print(f"Documents: {len(df_with_labels):,}, Types: {n_classes}")
    print(f"Avg query time: {avg_query_time:.3f}s, Total: {total_time:.2f}s")

    print("\nTop 15 Document Types:")
    for label, count in df_with_labels[label_column].value_counts().head(15).items():
        print(f"  {label}: {count:,}")

    return {"num_documents": len(df_with_labels), "num_classes": n_classes}


def main():
    parser = argparse.ArgumentParser(
        description="Document Retrieval Benchmark with Synthetic Data",
    )
    parser.add_argument(
        "--csv-path",
        default=Path(__file__).resolve().parent.parent
        / "util"
        / "synthetic_clinical_data.csv",
        help="Path to CSV file with synthetic clinical data (default: util/synthetic_clinical_data.csv)",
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
        "--top-k",
        type=int,
        default=10,
        help="Number of results per query (default: 10)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Indexing batch size (default: 1000)",
    )

    args = parser.parse_args()

    csv_path = Path(args.csv_path)
    if not csv_path.exists():
        print(f"ERROR: CSV file not found: {csv_path}")
        return 1

    results = benchmark_from_csv(
        str(csv_path),
        text_column=args.text_col,
        label_column=args.desc_col,
        top_k=args.top_k,
        batch_size=args.batch_size,
    )
    if not results:
        print("Benchmark failed.")
        return 1
    print("\nBenchmark complete!")
    return None


if __name__ == "__main__":
    main()
