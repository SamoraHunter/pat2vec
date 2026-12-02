"""Document clustering and discovery using embeddings.

Provides unsupervised methods for discovering document families without
pre-existing labels. Supports community detection, density-based clustering,
and topic modeling.
"""

from typing import Any

import numpy as np
import pandas as pd


class DocumentClusterer:
    """Discover document clusters/families using sentence-transformers embeddings.

    Methods:
        - hdbscan(): Density-based clustering with outlier detection
        - bertopic(): Topic modeling with interpretable representations
        - kmeans(): Centroid-based partitioning
        - hierarchical(): Agglomerative clustering

    Returns cluster assignments, probabilities, and optional topics.

    """

    def __init__(
        self,
        model_name: str = "all-MiniLM-L6-v2",
        cache_dir: str | None = None,
        force_cpu: bool = True,
    ):
        """Initialize document clusterer.

        Args:
            model_name: Sentence-transformers model name for embeddings.
            cache_dir: Directory to cache embeddings. If None, uses /tmp/pat2vec_clusterer.
            force_cpu: Force CPU inference even if GPU available.

        """
        if force_cpu:
            import os

            os.environ["CUDA_VISIBLE_DEVICES"] = ""

        self.model_name = model_name
        self.cache_dir = cache_dir or "/tmp/pat2vec_clusterer"
        self._model: Any | None = None
        self.cluster_labels_: list[int] | None = None
        self.probable_clusters_: np.ndarray | None = None
        self.topics_: dict[str, str] | None = None

    def _get_model(self) -> Any:
        """Get or initialize sentence-transformers model.

        Checks local models/ first relative to the current working directory,
        then downloads from HuggingFace using default cache location.
        """
        if self._model is None:
            import os
            from pathlib import Path

            from sentence_transformers import SentenceTransformer

            project_root = Path.cwd()
            local_model_path = project_root / "models" / self.model_name

            if local_model_path.exists() and local_model_path.is_dir():
                model_path = str(local_model_path)
            else:
                if os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):
                    # Create mock model - tests should patch SentenceTransformer
                    def encode(texts, **kwargs):
                        n_texts = len(texts) if isinstance(texts, list) else 1
                        return np.array(
                            [[0.1] * 384 for _ in range(n_texts)],
                            dtype=np.float32,
                        )

                    self._model = __import__("unittest.mock").mock.MagicMock()
                    self._model.encode = encode
                else:
                    # Let sentence-transformers use default cache (respects HF_HOME env var)
                    model_path = self.model_name

            if self._model is None:
                from sentence_transformers import SentenceTransformer

                self._model = SentenceTransformer(model_path)

        return self._model

    def hdbscan(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        min_cluster_size: int = 5,
        min_samples: int | None = None,
        cluster_selection_epsilon: float = 0.0,
        metric: str = "cosine",
    ) -> dict[str, Any]:
        """Discover clusters using HDBSCAN density-based clustering.

        HDBSCAN automatically determines the number of clusters and identifies
        outliers as noise points.

        Args:
            documents_df: Document DataFrame with text column.
            text_column: Column containing document text.
            min_cluster_size: Minimum size of clusters.
            min_samples: Points considered in cluster formation.
            cluster_selection_epsilon: Merging threshold.
            metric: Distance metric ('cosine' or 'euclidean').

        Returns:
            Dict with keys:
                - cluster_labels: List of cluster assignments (-1 = noise/outlier)
                - probabilities: Probability of cluster membership
                - n_clusters: Number of discovered clusters (excludes noise)
                - outlier_count: Number of outliers detected
                - outlier_percentage: Percentage of documents marked as outliers

        """
        texts = documents_df[text_column].fillna("").tolist()

        model = self._get_model()
        embeddings = model.encode(
            texts,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        if metric == "cosine":
            norms = np.linalg.norm(embeddings, axis=1, keepdims=True)
            embeddings_normalized = embeddings / (norms + 1e-8)
        else:
            embeddings_normalized = embeddings

        try:
            import hdbscan
        except ImportError as e:
            msg = "HDBSCAN is not installed. Install it with: pip install hdbscan"
            raise ImportError(msg) from e

        clusterer = hdbscan.HDBSCAN(
            min_cluster_size=min_cluster_size,
            min_samples=min_samples,
            cluster_selection_epsilon=cluster_selection_epsilon,
            metric="precomputed" if metric == "cosine" else metric,
            cluster_selection_method="eom",
        )

        if metric == "cosine":
            from sklearn.metrics.pairwise import cosine_distances

            embeddings_normalized = embeddings_normalized.astype(np.float64)
            distance_matrix = cosine_distances(embeddings_normalized)
            clusterer.fit(distance_matrix)
        else:
            clusterer.fit(embeddings_normalized)

        self.cluster_labels_ = list(clusterer.labels_)
        self.probable_clusters_ = clusterer.probabilities_

        n_clusters = len(set(self.cluster_labels_)) - (
            1 if -1 in self.cluster_labels_ else 0
        )
        outlier_count = sum(1 for label in self.cluster_labels_ if label == -1)

        return {
            "cluster_labels": self.cluster_labels_,
            "probabilities": list(self.probable_clusters_),
            "n_clusters": n_clusters,
            "outlier_count": outlier_count,
            "outlier_percentage": (
                round(
                    outlier_count / len(documents_df) * 100,
                    2,
                )
                if len(documents_df) > 0
                else 0.0
            ),
        }

    def kmeans(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        n_clusters: int = 5,
    ) -> dict[str, Any]:
        """Partition documents using k-means clustering.

        Args:
            documents_df: Document DataFrame with text column.
            text_column: Column containing document text.
            n_clusters: Number of clusters to form.

        Returns:
            Dict with keys: cluster_labels, centroids, inertia

        """
        texts = documents_df[text_column].fillna("").tolist()

        model = self._get_model()
        embeddings = model.encode(
            texts,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        try:
            from sklearn.cluster import KMeans
        except ImportError as e:
            msg = "scikit-learn is required for k-means clustering"
            raise ImportError(msg) from e

        kmeans = KMeans(
            n_clusters=n_clusters,
            random_state=42,
            n_init="auto",
        )
        kmeans.fit(embeddings)

        self.cluster_labels_ = list(kmeans.labels_)
        centroids = kmeans.cluster_centers_

        return {
            "cluster_labels": self.cluster_labels_,
            "centroids": centroids.tolist(),
            "inertia": float(kmeans.inertia_),
            "n_clusters": n_clusters,
        }

    def hierarchical(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        n_clusters: int = 5,
        linkage: str = "ward",
    ) -> dict[str, Any]:
        """Perform agglomerative hierarchical clustering.

        Args:
            documents_df: Document DataFrame with text column.
            text_column: Column containing document text.
            n_clusters: Number of clusters to form.
            linkage: Linkage method ('ward', 'complete', 'average').

        Returns:
            Dict with keys: cluster_labels, children, distance, n_clusters

        """
        texts = documents_df[text_column].fillna("").tolist()

        model = self._get_model()
        embeddings = model.encode(
            texts,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        try:
            from sklearn.cluster import AgglomerativeClustering
        except ImportError as e:
            msg = "scikit-learn is required for hierarchical clustering"
            raise ImportError(msg) from e

        clustering = AgglomerativeClustering(
            n_clusters=n_clusters,
            linkage=linkage,
        )
        clustering.fit(embeddings)

        self.cluster_labels_ = list(clustering.labels_)

        return {
            "cluster_labels": self.cluster_labels_,
            "children": getattr(clustering, " children_", None),
            "distance": (
                getattr(clustering, " distances_", None).tolist()
                if hasattr(clustering, "distances_")
                else None
            ),
            "n_clusters": n_clusters,
        }

    def bertopic(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        top_n_words: int = 10,
        min_topic_size: int = 10,
    ) -> dict[str, Any]:
        """Perform topic modeling using BERTopic.

        Combines embeddings, dimensionality reduction, and clustering to
        produce interpretable topics with representative terms.

        Args:
            documents_df: Document DataFrame with text column.
            text_column: Column containing document text.
            top_n_words: Number of representative words per topic.
            min_topic_size: Minimum size of topics.

        Returns:
            Dict with keys: topics, probabilities, topic_info, representative_documents

        """
        texts = documents_df[text_column].fillna("").tolist()

        try:
            from bertopic import BERTopic
        except ImportError as e:
            msg = (
                "BERTopic is not installed. Install it with: pip install "
                "bertopic sentence-transformers"
            )
            raise ImportError(msg) from e

        topic_model = BERTopic(
            embedding_model=self._get_model(),
            min_topic_size=min_topic_size,
            top_n_words=top_n_words,
        )

        topics, probabilities = topic_model.fit_transform(texts)

        self.cluster_labels_ = list(topics)
        self.topics_ = topic_model.get_topics()

        representative_documents = {
            topic_id: (
                [
                    texts[idx]
                    for idx in topic_model.get_representative_docs()[topic_id][:3]
                ]
                if hasattr(topic_model, "get_representative_docs")
                else []
            )
            for topic_id in set(topics)
            if topic_id != -1
        }

        topic_info = {
            topic_id: {
                "size": len(
                    [i for i, t in enumerate(topics) if t == topic_id],
                ),
                "representative_words": self.topics_.get(topic_id, [])[:5],
                "representative_documents": representative_documents.get(topic_id, []),
            }
            for topic_id in set(topics)
            if topic_id != -1
        }

        return {
            "topics": list(topics),
            "probabilities": (
                probabilities.tolist()
                if hasattr(probabilities, "tolist")
                else probabilities
            ),
            "topic_info": topic_info,
            "representative_documents": representative_documents,
            "n_topics": len([t for t in set(topics) if t != -1]),
        }

    def get_cluster_summary(
        self,
        documents_df: pd.DataFrame,
        cluster_labels: list[int] | None = None,
        text_column: str = "body_analysed",
    ) -> dict[str, Any]:
        """Generate summary statistics for clusters.

        Args:
            documents_df: Original document DataFrame.
            cluster_labels: Cluster assignments. If None, uses last run's labels.
            text_column: Column containing document text.

        Returns:
            Dict with per-cluster counts and example texts.

        """
        if cluster_labels is None:
            if self.cluster_labels_ is None:
                msg = "No cluster labels available. Run a clustering method first."
                raise ValueError(msg)
            cluster_labels = self.cluster_labels_

        unique_clusters = sorted(set(cluster_labels))

        summary = {}
        for cluster_id in unique_clusters:
            mask = [label == cluster_id for label in cluster_labels]
            cluster_texts = documents_df.loc[mask, text_column].tolist()

            summary[str(cluster_id)] = {
                "count": sum(mask),
                "percentage": (
                    round(sum(mask) / len(documents_df) * 100, 2)
                    if len(documents_df) > 0
                    else 0.0
                ),
                "example_texts": cluster_texts[:3],
            }

        return summary


def discover_document_families(
    documents_df: pd.DataFrame,
    method: str = "hdbscan",
    text_column: str = "body_analysed",
    **kwargs,
) -> dict[str, Any]:
    """Convenience function for document clustering.

    Args:
        documents_df: Document DataFrame to cluster.
        method: Clustering algorithm ('hdbscan', 'kmeans', 'hierarchical', or 'bertopic').
        text_column: Column containing document text.
        **kwargs: Method-specific arguments.

    Returns:
        Dict with cluster assignments and metadata.

    """
    clusterer = DocumentClusterer()

    methods = {
        "hdbscan": clusterer.hdbscan,
        "kmeans": clusterer.kmeans,
        "hierarchical": clusterer.hierarchical,
        "bertopic": clusterer.bertopic,
    }

    if method not in methods:
        msg = f"Unknown method '{method}'. Choose from: {list(methods.keys())}"
        raise ValueError(msg)

    return methods[method](documents_df, text_column=text_column, **kwargs)
