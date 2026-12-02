"""Evaluation framework for document retrieval.

Implements evaluation methods to measure:
- Retrieval quality using standard metrics (Recall@K, Precision@K, nDCG)
- Comparison between pretrained and fine-tuned models
- Handling of held-out document types and unseen queries

The evaluation provides quantitative feedback on whether
fine-tuning actually improves semantic retrieval performance.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

if TYPE_CHECKING:
    from .retriever import SemanticRetriever

logger = logging.getLogger(__name__)


class RetrievalEvaluator:
    """Evaluates document retrieval quality.

    Measures how well the system retrieves relevant documents
    for queries representing different document types.

    Key metrics:
        - Recall@K: Proportion of relevant docs found in top K results
        - Precision@K: Proportion of retrieved docs that are relevant
        - Mean Reciprocal Rank (MRR): Average of reciprocal ranks of first relevant doc
        - nDCG@K: Normalized Discounted Cumulative Gain

    """

    def __init__(
        self,
        query_to_relevant_docs: dict[str, list[int]],
        num_docs: int,
        default_relevance: float = 1.0,
    ):
        """Initialize evaluator with ground truth mapping.

        Args:
            query_to_relevant_docs: Dictionary mapping query strings
                                  to lists of relevant document indices.
            num_docs: Total number of documents in corpus.
            default_relevance: Default relevance score for matching docs.

        """
        self.query_to_relevant_docs = query_to_relevant_docs
        self.num_docs = num_docs
        self.default_relevance = default_relevance

    def compute_recall_at_k(
        self,
        retrieved_indices: list[int],
        relevant_indices: list[int],
        k: int,
    ) -> float:
        """Compute Recall@K metric.

        Args:
            retrieved_indices: Indices of documents in retrieval order.
            relevant_indices: Indices of truly relevant documents.
            k: Number of results to consider.

        Returns:
            Recall score (0.0 to 1.0).

        """
        relevant_set = set(relevant_indices)
        retrieved_k = retrieved_indices[:k]

        if len(relevant_set) == 0:
            return 0.0

        hits = sum(1 for idx in retrieved_k if idx in relevant_set)

        return hits / len(relevant_set)

    def compute_precision_at_k(
        self,
        retrieved_indices: list[int],
        relevant_indices: list[int],
        k: int,
    ) -> float:
        """Compute Precision@K metric.

        Args:
            retrieved_indices: Indices of documents in retrieval order.
            relevant_indices: Indices of truly relevant documents.
            k: Number of results to consider.

        Returns:
            Precision score (0.0 to 1.0).

        """
        retrieved_k = retrieved_indices[:k]

        if len(retrieved_k) == 0:
            return 0.0

        relevant_set = set(relevant_indices)
        hits = sum(1 for idx in retrieved_k if idx in relevant_set)

        return hits / len(retrieved_k)

    def compute_reciprocal_rank(
        self,
        retrieved_indices: list[int],
        relevant_indices: list[int],
    ) -> float:
        """Compute Reciprocal Rank for a single query.

        Args:
            retrieved_indices: Indices of documents in retrieval order.
            relevant_indices: Indices of truly relevant documents.

        Returns:
            Reciprocal rank (1/rank) or 0.0 if no relevant docs found.

        """
        relevant_set = set(relevant_indices)

        for rank, idx in enumerate(retrieved_indices, start=1):
            if idx in relevant_set:
                return 1.0 / rank

        return 0.0

    def compute_ndcg_at_k(
        self,
        retrieved_indices: list[int],
        relevant_indices: list[int],
        k: int,
    ) -> float:
        """Compute nDCG@K metric.

        Args:
            retrieved_indices: Indices of documents in retrieval order.
            relevant_indices: Indices of truly relevant documents.
            k: Number of results to consider.

        Returns:
            nDCG score (0.0 to 1.0).

        """
        # Compute DCG
        dcg = 0.0
        for i, idx in enumerate(retrieved_indices[:k]):
            if idx in relevant_indices:
                relevance = self.default_relevance
                gain = (2**relevance - 1) / np.log2(i + 2)  # i+2 because log2(1)=0
                dcg += gain

        # Compute ideal DCG
        ideal_rels = [1] * min(len(relevant_indices), k)
        idcg = sum((2**rel - 1) / np.log2(i + 2) for i, rel in enumerate(ideal_rels))

        if idcg == 0:
            return 0.0

        return dcg / idcg

    def evaluate_query(
        self,
        query: str,
        retrieved_indices: list[int],
        k_values: list[int] | None = None,
    ) -> dict[str, float]:
        """Evaluate a single query.

        Args:
            query: Query string (must be in ground truth).
            retrieved_indices: Indices of retrieved documents.
            k_values: List of K values to evaluate at.

        Returns:
            Dictionary with metrics for this query.

        """
        if k_values is None:
            k_values = [1, 5, 10]

        relevant_docs = self.query_to_relevant_docs.get(query)

        if relevant_docs is None:
            logger.warning(f"No ground truth found for query: {query}")
            return {}

        results = {}

        for k in k_values:
            results[f"recall@{k}"] = self.compute_recall_at_k(
                retrieved_indices,
                relevant_docs,
                k,
            )
            results[f"precision@{k}"] = self.compute_precision_at_k(
                retrieved_indices,
                relevant_docs,
                k,
            )
            results[f"ndcg@{k}"] = self.compute_ndcg_at_k(
                retrieved_indices,
                relevant_docs,
                k,
            )

        results["reciprocal_rank"] = self.compute_reciprocal_rank(
            retrieved_indices,
            relevant_docs,
        )

        return results

    def evaluate_retriever(
        self,
        retriever: SemanticRetriever,
        queries: list[str],
        k_values: list[int] | None = None,
        progress_callback=None,
    ) -> dict[str, float]:
        """Evaluate entire retriever on set of queries.

        Args:
            retriever: SemanticRetriever instance to evaluate.
            queries: List of query strings to test.
            k_values: List of K values for metrics.
            progress_callback: Optional callback(query_idx, total) for progress.

        Returns:
            Dictionary with averaged metrics across all queries.

        """
        if k_values is None:
            k_values = [1, 5, 10]

        all_metrics = {f"recall@{k}": [] for k in k_values}
        all_metrics.update({f"precision@{k}": [] for k in k_values})
        all_metrics.update({f"ndcg@{k}": [] for k in k_values})
        all_metrics["reciprocal_rank"] = []

        queried_indices_cache: dict[str, list[int]] = {}

        for query_idx, query in enumerate(queries):
            # Get cached results if available
            if query in queried_indices_cache:
                retrieved_indices = queried_indices_cache[query]
            else:
                # Perform retrieval
                try:
                    results_df = retriever.search(query, top_k=max(k_values))
                    retrieved_indices = [
                        int(idx) for idx in results_df["__doc_id__"].tolist()
                    ]
                    queried_indices_cache[query] = retrieved_indices
                except Exception as e:
                    logger.error(f"Error retrieving for query '{query}': {e}")
                    continue

            # Evaluate this query
            metrics = self.evaluate_query(query, retrieved_indices, k_values)

            # Accumulate metrics
            for key, value in metrics.items():
                if isinstance(value, float):
                    all_metrics[key].append(value)

            if progress_callback:
                progress_callback(query_idx + 1, len(queries))

        # Average metrics across queries
        summary = {}
        for key, values in all_metrics.items():
            if len(values) > 0:
                summary[key] = sum(values) / len(values)
            else:
                summary[key] = 0.0

        return summary


def evaluate_model_comparison(
    pretrained_retriever: SemanticRetriever,
    fine_tuned_retriever: SemanticRetriever,
    query_to_relevant_docs: dict[str, list[int]],
    test_queries: list[str],
) -> pd.DataFrame:
    """Compare retrieval performance of pretrained vs fine-tuned models.

    Args:
        pretrained_retriever: Retriever using pretrained (untrained) model.
        fine_tuned_retriever: Retriever using fine-tuned model.
        query_to_relevant_docs: Ground truth mapping of queries to relevant docs.
        test_queries: List of queries to evaluate on.

    Returns:
        DataFrame with comparison metrics for each query and model.

    """
    evaluator = RetrievalEvaluator(
        query_to_relevant_docs,
        num_docs=max(len(v) for v in query_to_relevant_docs.values()),
    )

    results = []

    k_values = [1, 5, 10]

    for _i, query in enumerate(test_queries):
        # Pretrained performance
        try:
            pre_results_df = pretrained_retriever.search(query, top_k=max(k_values))
            pre_indices = [int(idx) for idx in pre_results_df["__doc_id__"].tolist()]
            pre_metrics = evaluator.evaluate_query(query, pre_indices, k_values)
        except Exception:
            pre_metrics = {}

        # Fine-tuned performance
        try:
            ft_results_df = fine_tuned_retriever.search(query, top_k=max(k_values))
            ft_indices = [int(idx) for idx in ft_results_df["__doc_id__"].tolist()]
            ft_metrics = evaluator.evaluate_query(query, ft_indices, k_values)
        except Exception:
            ft_metrics = {}

        # Record comparison
        row = {"query": query}
        row.update(
            {f"pretrained_{k}": pre_metrics.get(f"ndcg@{k}", 0.0) for k in k_values},
        )
        row.update(
            {f"fine_tuned_{k}": ft_metrics.get(f"ndcg@{k}", 0.0) for k in k_values},
        )
        row["improvement_5"] = ft_metrics.get("ndcg@5", 0.0) - pre_metrics.get(
            "ndcg@5",
            0.0,
        )

        results.append(row)

    return pd.DataFrame(results)


def evaluate_held_out_document_types(
    retriever: SemanticRetriever,
    all_queries: dict[str, list[int]],
    held_out_queries: list[str],
    k_values: list[int] | None = None,
) -> dict[str, float]:
    """Evaluate retrieval performance on held-out document types.

    Tests whether the model can generalize to document types it hasn't
    seen during training.

    Args:
        retriever: SemanticRetriever to evaluate.
        all_queries: All queries with relevant doc indices.
        held_out_queries: Subset of queries for evaluation (held out from training).
        k_values: List of K values for metrics.

    Returns:
        Dictionary with average metrics for held-out queries.

    """
    if k_values is None:
        k_values = [1, 5, 10]

    # Filter to only held-out queries
    held_out_queries_set = set(held_out_queries)
    held_out_evaluator = RetrievalEvaluator(
        {q: docs for q, docs in all_queries.items() if q in held_out_queries_set},
        num_docs=max(len(v) for v in all_queries.values()),
    )

    # Get queries with ground truth
    valid_held_out = [
        q for q in held_out_queries if q in held_out_evaluator.query_to_relevant_docs
    ]

    if len(valid_held_out) == 0:
        logger.warning("No valid queries for held-out evaluation")
        return {}

    # Evaluate
    return held_out_evaluator.evaluate_retriever(
        retriever,
        valid_held_out,
        k_values=k_values,
    )
