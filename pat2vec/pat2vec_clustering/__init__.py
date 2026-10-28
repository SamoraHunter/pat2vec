"""pat2vec clustering module - document clustering algorithms."""

__version__ = "0.1.0"

from .cluster_by_queries import (
    cluster_docs_all,
    cluster_docs_approximate,
    cluster_docs_batched,
    cluster_docs_by_queries,
    cluster_docs_streaming,
    cluster_docs_with_llm_classification,
    get_cluster_breakdown,
    get_llm_classification_summary,
    plot_cluster_distribution,
    plot_query_similarity_distribution,
)
from .clustering import cluster_documents, explain_clusters

__all__ = [
    "cluster_docs_all",
    "cluster_docs_approximate",
    "cluster_docs_batched",
    "cluster_docs_by_queries",
    "cluster_docs_streaming",
    "cluster_docs_with_llm_classification",
    "cluster_documents",
    "explain_clusters",
    "get_cluster_breakdown",
    "get_llm_classification_summary",
    "plot_cluster_distribution",
    "plot_query_similarity_distribution",
]
