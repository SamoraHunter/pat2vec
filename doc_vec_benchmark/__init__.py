"""Benchmark module for document search and classification testing.

This module provides utilities for performance evaluation of document filtering
methods on large-scale clinical documents. Used for development and profiling.
"""

try:
    from .evaluation_metrics import (
        classification_report,
        evaluate_search_results,
        f1_at_k,
        mean_average_precision,
        mean_reciprocal_rank,
        ndcg_at_k,
        precision_at_k,
        recall_at_k,
    )

    _evaluation_metrics_available = True
except ImportError:
    _evaluation_metrics_available = False

try:
    from .search_benchmark_runner import DocumentSearchBenchmark

    _search_benchmark_available = True
except ImportError:
    DocumentSearchBenchmark = None
    _search_benchmark_available = False
from .synthetic_document_generator import SynDoc, create_synthetic_test_dataset

__all__ = [
    "DocumentSearchBenchmark",
    "SynDoc",
    "classification_report",
    "create_synthetic_test_dataset",
    "evaluate_search_results",
    "f1_at_k",
    "mean_average_precision",
    "mean_reciprocal_rank",
    "ndcg_at_k",
    "precision_at_k",
    "recall_at_k",
]

# Conditionally include optional modules
if _evaluation_metrics_available:
    __all__.extend(
        [
            "classification_report",
            "evaluate_search_results",
            "f1_at_k",
            "mean_average_precision",
            "mean_reciprocal_rank",
            "ndcg_at_k",
            "precision_at_k",
            "recall_at_k",
        ],
    )
else:
    __all__.remove("classification_report")
    __all__.remove("evaluate_search_results")
    __all__.remove("f1_at_k")
    __all__.remove("mean_average_precision")
    __all__.remove("mean_reciprocal_rank")
    __all__.remove("ndcg_at_k")
    __all__.remove("precision_at_k")
    __all__.remove("recall_at_k")

if _search_benchmark_available:
    __all__.append("DocumentSearchBenchmark")
