"""Document clustering using embeddings for corpus exploration."""

from typing import Any

import numpy as np
import pandas as pd


def cluster_documents(
    df: pd.DataFrame,
    embedding_col: str = "embedding",
    n_clusters: int | None = None,
    method: str = "kmeans",
    min_df: int = 2,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Cluster documents using their embeddings.

    Args:
        df: Document DataFrame with embeddings column.
        embedding_col: Column containing document embeddings (float32 array).
        n_clusters: Number of clusters. If None, uses sqrt heuristic.
        method: Clustering algorithm ("kmeans", "dbscan").
        min_df: Minimum cluster size for DBSCAN.

    Returns:
        Tuple of (clustered_df, summary_stats)
            - clustered_df: Original DataFrame with 'cluster' column
            - summary_stats: Dictionary with cluster sizes and top terms/concepts

    """
    from sklearn.cluster import DBSCAN, KMeans

    if embedding_col not in df.columns:
        msg = f"Embedding column '{embedding_col}' not found"
        raise ValueError(msg)

    embeddings = _extract_embeddings(df[embedding_col])

    if n_clusters is None:
        n_samples = len(embeddings)
        n_clusters = min(10, int(np.sqrt(n_samples / 2)))

    if method == "kmeans":
        clusterer = KMeans(
            n_clusters=n_clusters,
            random_state=42,
            n_init=10,
        )
        labels = clusterer.fit_predict(embeddings)
    elif method == "dbscan":
        clusterer = DBSCAN(eps=0.5, min_samples=min_df)
        labels = clusterer.fit_predict(embeddings)
    else:
        msg = f"Unknown clustering method: {method}"
        raise ValueError(msg)

    results_df = df.copy()
    results_df["cluster"] = labels

    cluster_sizes = results_df["cluster"].value_counts().to_dict()

    if "cui" in results_df.columns and not results_df["cui"].isna().all():
        top_concepts_per_cluster = _get_top_cuis_by_cluster(results_df)
    else:
        top_concepts_per_cluster = {}

    summary_stats = {
        "cluster_count": len(cluster_sizes),
        "cluster_sizes": cluster_sizes,
        "top_concepts_per_cluster": top_concepts_per_cluster,
    }

    return results_df, summary_stats


def _extract_embeddings(series: pd.Series) -> np.ndarray:
    """Extract embeddings from Series (handles both list and array formats)."""
    first_val = series.iloc[0] if len(series) > 0 else []

    if isinstance(first_val, (list, np.ndarray)):
        try:
            return np.vstack(series.tolist()).astype(np.float32)
        except Exception:
            pass

    return np.array([])


def _get_top_cuis_by_cluster(df: pd.DataFrame) -> dict[str, list[dict]]:
    """Get most common CUIs per cluster."""
    results = {}

    for cluster_id in df["cluster"].unique():
        cluster_docs = df[df["cluster"] == cluster_id]

        cuis = cluster_docs["cui"].dropna().tolist()

        if not cuis:
            continue

        from collections import Counter

        cui_counts = Counter(cuis).most_common(5)

        top_cuis = []
        for cui, count in cui_counts:
            name_row = cluster_docs[cluster_docs["cui"] == cui]
            name = (
                name_row["detected_name"].iloc[0]
                if len(name_row) > 0 and not name_row["detected_name"].isna().all()
                else cui
            )
            top_cuis.append({"cui": str(cui), "name": str(name), "count": int(count)})

        results[str(cluster_id)] = top_cuis

    return results


def explain_clusters(
    clusters_df: pd.DataFrame,
    n_top_clusters: int = 5,
) -> dict[str, dict[str, Any]]:
    """Generate natural language explanations for top clusters.

    Args:
        clusters_df: Document DataFrame with 'cluster' column and text content.
        n_top_clusters: Number of largest clusters to explain.

    Returns:
        Dict mapping cluster_id to explanation dict with size, keywords, concepts.

    """
    explanations = {}

    cluster_sizes = clusters_df["cluster"].value_counts()
    top_cluster_ids = cluster_sizes.head(n_top_clusters).index.tolist()

    for cluster_id in top_cluster_ids:
        cluster_docs = clusters_df[clusters_df["cluster"] == cluster_id]

        all_text = " ".join(
            cluster_docs.get("body_analysed", "").fillna("").tolist(),
        )

        from collections import Counter

        words = all_text.lower().split()
        common_words = [
            w for w, _ in Counter(words).most_common(10) if len(w) > 3 and w.isalpha()
        ]

        concepts = []
        if "cui" in cluster_docs.columns:
            cuis = cluster_docs["cui"].dropna().tolist()
            cui_counts = Counter(cuis).most_common(5)

            for cui, count in cui_counts:
                name_row = cluster_docs[cluster_docs["cui"] == cui]
                name = (
                    name_row["detected_name"].iloc[0]
                    if len(name_row) > 0 and not name_row["detected_name"].isna().all()
                    else cui
                )
                concepts.append(
                    {"cui": str(cui), "name": str(name), "count": int(count)},
                )

        explanations[str(cluster_id)] = {
            "size": len(cluster_docs),
            "common_words": common_words,
            "top_concepts": concepts[:3],
        }

    return explanations


def find_cluster_neighbors(
    df: pd.DataFrame,
    cluster_col: str = "cluster",
    embedding_col: str = "embedding",
    top_n: int = 3,
) -> dict[str, list[dict]]:
    """Find documents that bridge clusters (borderline cases).

    Args:
        df: Document DataFrame with embeddings and cluster assignments.
        cluster_col: Column containing cluster labels.
        embedding_col: Column containing document embeddings.
        top_n: Number of borderline docs per cluster pair.

    Returns:
        Dict mapping (cluster_i, cluster_j) to list of bridging docs.

    """
    if "embedding" not in df.columns and embedding_col != "embedding":
        if embedding_col not in df.columns:
            msg = f"Embedding column '{embedding_col}' not found"
            raise ValueError(msg)

    from sklearn.metrics.pairwise import cosine_similarity

    results = {}

    unique_clusters = df[cluster_col].unique()
    unique_clusters = [c for c in unique_clusters if c >= 0]

    for i, c1 in enumerate(unique_clusters):
        for c2 in unique_clusters[i + 1 :]:
            cluster1_docs = df[df[cluster_col] == c1]
            cluster2_docs = df[df[cluster_col] == c2]

            if len(cluster1_docs) == 0 or len(cluster2_docs) == 0:
                continue

            embeddings1 = _extract_embeddings(cluster1_docs["embedding"])
            embeddings2 = _extract_embeddings(cluster2_docs["embedding"])

            if len(embeddings1) == 0 or len(embeddings2) == 0:
                continue

            similarities = cosine_similarity(embeddings1, embeddings2)

            max_sims = similarities.max(axis=1)
            top_idx = np.argsort(max_sims)[-top_n:]

            bridging_docs = []
            for idx in reversed(top_idx):
                doc = cluster1_docs.iloc[idx]
                bridging_docs.append(
                    {
                        "document_id": doc.get("_id") or doc.get("document_guid"),
                        "similarity_to_other_cluster": float(max_sims[idx]),
                        "cluster": int(c1),
                    },
                )

            key = f"{c1}_{c2}"
            results[key] = bridging_docs

    return results
