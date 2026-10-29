"""Document type discovery via clustering."""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import pandas as pd


def discover_types(
    df: pd.DataFrame,
    embedder: Any,
    min_cluster_size: int = 5,
    max_clusters: int | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Discover document types using clustering on embeddings.

    Uses UMAP for dimensionality reduction followed by HDBSCAN
    for density-based clustering.
    """
    try:
        import hdbscan
        import umap
    except ImportError as e:
        warnings.warn(
            f"Install umap-learn and hdbscan for type discovery: {e}",
            stacklevel=2,
        )
        return _fallback_clustering(df, embedder, max_clusters=max_clusters)

    texts = [
        str(row.get("document_description", ""))
        + " "
        + str(row.get("body_analysed", ""))[:500]
        for _, row in df.iterrows()
    ]
    embeddings = embedder.encode(texts, show_progress=False)

    reducer = umap.UMAP(
        n_neighbors=15,
        min_dist=0.0,
        n_components=5,
        random_state=42,
        transform_seed=42,
    )
    embeddings_5d = reducer.fit_transform(embeddings)

    clusterer = hdbscan.HDBSCAN(
        min_cluster_size=min_cluster_size,
        cluster_selection_epsilon=0.5,
        prediction_data=True,
    )
    cluster_labels = clusterer.fit_predict(embeddings_5d)

    n_clusters = len(set(cluster_labels)) - (1 if -1 in cluster_labels else 0)
    df_out = df.copy()
    df_out["doctype_cluster"] = cluster_labels

    summaries = {}
    for cluster_id in sorted(set(cluster_labels)):
        if cluster_id == -1:
            continue
        mask = cluster_labels == cluster_id
        cluster_docs = df_out[mask]
        summaries[str(cluster_id)] = {
            "size": int(mask.sum()),
            "percentage": round(100.0 * mask.sum() / len(df), 1),
            "description_terms": _get_top_terms(cluster_docs, n=5),
        }

    if max_clusters and len(summaries) > max_clusters:
        sorted_ids = sorted(
            summaries.keys(),
            key=lambda x: summaries[x]["size"],
            reverse=True,
        )
        keep_ids = set(sorted_ids[:max_clusters])
        df_out.loc[~df_out["doctype_cluster"].isin(keep_ids), "doctype_cluster"] = -1

    return df_out, {
        "n_clusters": n_clusters,
        "noise_points": int((cluster_labels == -1).sum()),
        "summary": summaries,
    }


def _get_top_terms(df: pd.DataFrame, n: int = 5) -> list[str]:
    """Get top terms from document descriptions."""
    from collections import Counter

    all_text = " ".join(
        str(row.get("document_description", "")).lower()
        for _, row in df.iterrows()
        if isinstance(row.get("document_description"), str)
    )
    words = [w for w in all_text.split() if len(w) > 3]
    return [word for word, _ in Counter(words).most_common(n)]


def cluster_to_query(
    df: pd.DataFrame,
    cluster_id: int | str,
    query_name: str | None = None,
    text_col: str = "body_analysed",
    desc_col: str = "document_description",
) -> dict[str, Any]:
    """Convert a cluster to a DocTypeQuery definition."""
    if "doctype_cluster" not in df.columns:
        msg = "DataFrame must have 'doctype_cluster' column (run discover_types first)"
        raise ValueError(
            msg,
        )

    mask = df["doctype_cluster"] == int(cluster_id)
    cluster_docs = df[mask]

    if len(cluster_docs) == 0:
        msg = f"No documents found in cluster {cluster_id}"
        raise ValueError(msg)

    all_text = " ".join(
        str(row.get(desc_col, "")).lower()
        for _, row in cluster_docs.iterrows()
        if isinstance(row.get(desc_col), str)
    )

    from collections import Counter

    words = [w for w in all_text.split() if len(w) > 3]
    top_terms = [word for word, _ in Counter(words).most_common(8)]

    query_name = query_name or f"cluster_{cluster_id}"
    definition = f"Documents about {', '.join(top_terms[:5])}"

    from .queries import DocTypeQuery

    return {
        "query": DocTypeQuery(
            name=query_name,
            definition=definition,
            aliases=[definition],
            text_cues=top_terms[1:6],
        ),
        "cluster_info": {
            "size": len(cluster_docs),
            "top_terms": top_terms[:8],
            "sample_texts": [
                str(row.get(text_col, ""))[:200]
                for _, row in cluster_docs.head(3).iterrows()
            ],
        },
    }


def _fallback_clustering(
    df: pd.DataFrame,
    embedder: Any,
    max_clusters: int | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Fallback clustering using KMeans when HDBSCAN unavailable."""
    from sklearn.cluster import KMeans

    texts = [
        str(row.get("document_description", ""))
        + " "
        + str(row.get("body_analysed", ""))[:500]
        for _, row in df.iterrows()
    ]
    embeddings = embedder.encode(texts, show_progress=False)

    n_clusters = min(10, len(df) // 2)
    kmeans = KMeans(n_clusters=n_clusters, random_state=42)
    cluster_labels = kmeans.fit_predict(embeddings)

    df_out = df.copy()
    df_out["doctype_cluster"] = cluster_labels

    summaries = {}
    for cluster_id in range(n_clusters):
        mask = cluster_labels == cluster_id
        if mask.sum() > 0:
            summaries[str(cluster_id)] = {
                "size": int(mask.sum()),
                "percentage": round(100.0 * mask.sum() / len(df), 1),
            }

    return df_out, {"n_clusters": n_clusters, "summary": summaries}
