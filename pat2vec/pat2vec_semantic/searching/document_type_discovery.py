"""Document type discovery from EHR documents.

Provides functions to classify and cluster documents by type (MDT notes,
operation notes, pathology reports, radiology reports, etc.) using
semantic embeddings and zero-shot classification.
"""

from typing import Any

import pandas as pd


def find_document_types(
    documents_df: pd.DataFrame,
    type_queries: dict[str, str | list[str]],
    text_column: str = "body_analysed",
) -> pd.DataFrame:
    """Find and score documents matching specified types using semantic search.

    Args:
        documents_df: Document DataFrame from post-processing builder.
        type_queries: Dict mapping document type names to query strings or list of queries.
                     Each query describes the target document type semantically.
        text_column: Column containing document text to embed and search.

    Returns:
        DataFrame with columns:
            - All original columns
            - document_type_*_score (probability-like scores per type)
            - best_document_type (highest-scoring type)
            - best_score (confidence of best match)

    Example:
        >>> docs_df = pd.read_csv("merged_documents.csv")
        >>> queries = {
        ...     "MDT notes": "multidisciplinary team discussion consensus treatment plan",
        ...     "Radiology reports": "radiology imaging finding accession radiologist",
        ... }
        >>> results = find_document_types(docs_df, queries)

    """
    if documents_df.empty:
        return documents_df.copy()

    from pat2vec.pat2vec_semantic import SemanticSearch

    semantic_searcher = SemanticSearch(
        documents_df,
        text_column=text_column,
    )

    results_df = documents_df.copy()
    scores_by_type: dict[str, list[float]] = {}

    for type_name, query in type_queries.items():
        query_list = [query] if isinstance(query, str) else query
        max_scores = []
        for q in query_list:
            search_results = semantic_searcher.search(q, top_k=len(documents_df))
            scores = search_results.set_index(search_results.index)["semantic_score"]
            max_scores.append(scores)

        if max_scores:
            combined_scores = pd.concat(max_scores, axis=1).max(axis=1)
            scores_by_type[type_name] = combined_scores.tolist()

    for type_name, scores in scores_by_type.items():
        results_df[f"document_type_{type_name}_score"] = scores

    if scores_by_type:
        type_score_columns = [f"document_type_{t}_score" for t in scores_by_type]
        best_indices = results_df[type_score_columns].idxmax(axis=1)
        best_types = [col.replace("_score", "") for col in best_indices]
        results_df["best_document_type"] = best_types

        best_scores = results_df[type_score_columns].max(axis=1)
        results_df["best_type_score"] = best_scores.values

    return results_df


def classify_document_families(
    documents_df: pd.DataFrame,
    text_column: str = "body_analysed",
    method: str = "hdbscan",
    n_clusters: int | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Classify documents into families using unsupervised clustering.

    Args:
        documents_df: Document DataFrame from post-processing builder.
        text_column: Column containing document text to cluster.
        method: Clustering algorithm ("hdbscan", "kmeans").
        n_clusters: Number of clusters for k-means (optional).

    Returns:
        Tuple of (clustered_df, statistics):
            - clustered_df: Original df with 'document_family' column
            - stats: Dict with cluster info

    Example:
        >>> docs_df = pd.read_csv("merged_documents.csv")
        >>> results_df, family_stats = classify_document_families(docs_df)

    """
    from pat2vec.pat2vec_semantic.document_discovery import DocumentClusterer

    clusterer = DocumentClusterer()

    if method == "hdbscan":
        try:
            results = clusterer.hdbscan(documents_df, text_column=text_column)
        except ImportError as e:
            msg = "HDBSCAN required. Install: pip install hdbscan"
            raise ImportError(msg) from e
    elif method == "kmeans":
        if n_clusters is None:
            n_clusters = min(10, max(3, len(documents_df) // 5))
        results = clusterer.kmeans(
            documents_df,
            text_column=text_column,
            n_clusters=n_clusters,
        )
    else:
        msg = f"Unknown method: {method}. Use 'hdbscan' or 'kmeans'."

        raise ValueError(msg)
    clustered_df = documents_df.copy()
    clustered_df["document_family"] = results["cluster_labels"]

    stats = {
        "n_clusters": results.get("n_clusters", len(set(results["cluster_labels"]))),
        "cluster_sizes": {},
        "outlier_count": (
            results.get("outlier_count", 0)
            if "outlier_count" in results
            else sum(1 for c in results["cluster_labels"] if c == -1)
        ),
        "method": method,
    }

    cluster_counts = clustered_df["document_family"].value_counts()
    stats["cluster_sizes"] = cluster_counts.to_dict()

    cluster_summaries = clusterer.get_cluster_summary(
        clustered_df,
        cluster_labels=list(clustered_df["document_family"]),
    )
    stats["family_descriptions"] = cluster_summaries

    return clustered_df, stats


def integrate_document_types_and_families(
    documents_df: pd.DataFrame,
    type_queries: dict[str, str | list[str]],
    text_column: str = "body_analysed",
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Combine supervised classification and unsupervised clustering.

    Args:
        documents_df: Document DataFrame from post-processing builder.
        type_queries: Query dict for supervised document type finding.
        text_column: Column containing document text.

    Returns:
        Tuple of (classification_results, clustering_results)

    Example:
        >>> queries = {
        ...     "MDT notes": ["multidisciplinary team", "tumour board"],
        ... }
        >>> class_df, cluster_df = integrate_document_types_and_families(docs_df, queries)

    """
    classification_results = find_document_types(
        documents_df,
        type_queries=type_queries,
        text_column=text_column,
    )

    clustering_results, _ = classify_document_families(
        documents_df,
        text_column=text_column,
        method="hdbscan",
    )

    return classification_results, clustering_results
