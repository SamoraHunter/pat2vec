"""Integration utilities for pat2vec document retrieval.

Provides convenient functions to:
- Load documents from merged batch CSV files
- Create evaluators using existing document types as queries
- Build complete retrieval pipeline from pat2vec data
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


def load_merged_batch_documents(
    csv_path: str | Path,
    text_column: str = "body_analysed",
    label_column: str = "document_description",
) -> pd.DataFrame:
    """Load documents from pat2vec merged batch output.

    Args:
        csv_path: Path to merged batch CSV (e.g., docs_mct_epr.csv).
        text_column: Column containing document text.
        label_column: Column containing document type labels.

    Returns:
        Document DataFrame ready for indexing/training.

    """
    csv_path = Path(csv_path)

    if not csv_path.exists():
        msg = f"CSV file not found: {csv_path}"
        raise FileNotFoundError(msg)

    df = pd.read_csv(csv_path)

    # Validate required columns
    required_cols = [text_column, label_column]

    for col in required_cols:
        if col not in df.columns:
            msg = f"Required column '{col}' not found. Available: {list(df.columns)}"
            raise ValueError(msg)

    return df


def create_evaluator_from_merged_output(
    csv_path: str | Path,
    text_column: str = "body_analysed",
    label_column: str = "document_description",
) -> tuple[list[str], dict[str, list[int]]]:
    """Create test queries and ground truth from merged batch output.

    Uses unique document types as query descriptions.
    Each document type's position in the dataset becomes its relevant documents.

    Args:
        csv_path: Path to merged batch CSV.
        text_column: Column containing document text.
        label_column: Column containing document type labels.

    Returns:
        Tuple of (list_of_query_types, query_to_relevant_indices).

    """
    df = load_merged_batch_documents(csv_path, text_column, label_column)

    # Get unique document types (sorted for determinism)
    unique_labels = sorted(df[label_column].dropna().unique().tolist())

    if len(unique_labels) == 0:
        msg = "No valid document labels found in CSV"
        raise ValueError(msg)

    # Create mapping: each label maps to indices of documents with that label
    query_to_relevant: dict[str, list[int]] = {}

    for idx, (_, row) in enumerate(df.iterrows()):
        label_row = row[label_column]

        if pd.isna(label_row):
            continue

        label = str(label_row)

        if label not in query_to_relevant:
            query_to_relevant[label] = []

        query_to_relevant[label].append(idx)

    return unique_labels, query_to_relevant


def build_pat2vec_retrieval_pipeline(
    csv_path: str | Path,
    model_name: str = "all-MiniLM-L6-v2",
    training_csv_path: str | Path | None = None,
) -> dict[str, Any]:
    """Build complete retrieval pipeline from pat2vec merged batch data.

    Steps:
        1. Load documents from CSV
        2. Split into training (if specified) and test sets
        3. Train embedding model on training set
        4. Index all documents
        5. Create retriever

    Args:
        csv_path: Path to merged batch CSV with all documents.
        model_name: Sentence-transformers model to use.
        training_csv_path: Optional separate training data (uses csv if None).

    Returns:
        Dictionary with 'model_loader', 'indexer', 'retriever', and metadata.

    """
    from .indexer import DocumentIndexer
    from .model_loader import ModelLoader
    from .retriever import SemanticRetriever
    from .training_pipeline import train_embedding_model

    # Load documents
    df = load_merged_batch_documents(csv_path)

    logger.info(f"Loaded {len(df):,} documents from {csv_path}")

    # Initialize model loader
    model_loader = ModelLoader(model_name=model_name)

    # Train model if training data provided or use as-is
    is_finetuned = False

    if training_csv_path:
        train_df = load_merged_batch_documents(training_csv_path)
        logger.info(f"Training on {len(train_df):,} documents")

        _, training_results = train_embedding_model(
            train_df,
            model_loader=model_loader,
        )
        is_finetuned = True
    else:
        # Use pretrained model as-is
        training_results = {}

    # Index documents
    indexer = DocumentIndexer(model_loader)
    embeddings, metadata = indexer.fit_transform(df)

    logger.info(f"Indexed {len(embeddings):,} document embeddings")

    # Create retriever
    retriever = SemanticRetriever(indexer)

    return {
        "model_loader": model_loader,
        "indexer": indexer,
        "retriever": retriever,
        "is_finetuned": is_finetuned,
        "num_documents": len(embeddings),
        "training_results": training_results,
        "document_metadata": metadata,
    }


def evaluate_retrieval_system(
    csv_path: str | Path,
    trained_retriever: SemanticRetriever,
    pretrained_retriever: SemanticRetriever | None = None,
) -> dict[str, Any]:
    """Evaluate retrieval system using existing document types as queries.

    Args:
        csv_path: Path to merged batch CSV (used for ground truth).
        trained_retriever: Retriever with fine-tuned model.
        pretrained_retriever: Optional Retriever with pretrained model for comparison.

    Returns:
        Dictionary with evaluation metrics and comparison results.

    """
    from .evaluation import RetrievalEvaluator, evaluate_model_comparison

    # Create evaluator
    query_types, query_to_relevant = create_evaluator_from_merged_output(csv_path)

    logger.info(f"Evaluating on {len(query_types)} document types")

    evaluator = RetrievalEvaluator(
        query_to_relevant,
        num_docs=sum(len(docs) for docs in query_to_relevant.values()),
    )

    # Evaluate trained model
    metrics_trained = evaluator.evaluate_retriever(
        trained_retriever,
        query_types[:10],  # Limit to first 10 queries for speed
    )

    results = {
        "trained_model_metrics": metrics_trained,
        "num_queries_evaluated": min(10, len(query_types)),
        "query_types": query_types[:5],  # Show first 5
    }

    # Compare with pretrained if available
    if pretrained_retriever is not None:
        comparison_df = evaluate_model_comparison(
            pretrained_retriever,
            trained_retriever,
            query_to_relevant,
            query_types[:10],
        )

        results["comparison_dataframe"] = comparison_df
        results["pretrained_vs_trained"] = {
            "improvement_count": (comparison_df["improvement_5"] > 0).sum(),
            "total queried": len(comparison_df),
        }

    return results
