"""Document clustering module."""

import warnings

import numpy as np
import pandas as pd


def _hdbscan_available() -> bool:
    """Check if HDBSCAN is available."""
    try:
        import importlib.util

        return importlib.util.find_spec("hdbscan") is not None
    except ImportError:
        return False


class Clusterer:
    """Cluster documents using K-Means or HDBSCAN algorithms."""

    def __init__(
        self,
        n_clusters: int | None = None,
        embed_model: str = "all-MiniLM-L6-v2",
        algorithm: str = "kmeans",
        hdbscan_min_cluster_size: int = 5,
        hdbscan_min_samples: int = 3,
    ):
        self.n_clusters = n_clusters
        self.embed_model_name = embed_model
        self.algorithm = algorithm.lower()
        self.hdbscan_min_cluster_size = hdbscan_min_cluster_size
        self.hdbscan_min_samples = hdbscan_min_samples
        self._embed_model = None
        self.cluster_labels_ = None

    def _get_embed_model(self):
        from pathlib import Path

        from sentence_transformers import SentenceTransformer

        project_root = Path.cwd().resolve()
        models_dir = project_root / "models"
        local_model_path = models_dir / self.embed_model_name

        if local_model_path.exists() and local_model_path.is_dir():
            model_path = str(local_model_path)
        else:
            model_path = self.embed_model_name

        return SentenceTransformer(model_path)

    def _compute_optimal_kmeans(self, embeddings: np.ndarray) -> int:
        """Compute optimal number of clusters based on document count."""
        n_docs = len(embeddings)
        if n_docs < 10:
            return max(2, n_docs // 3)
        if n_docs < 50:
            return min(5, max(2, n_docs // 5))
        if n_docs < 100:
            return min(10, max(3, n_docs // 8))
        if n_docs < 500:
            return min(20, max(5, n_docs // 15))
        # Auto-detect optimal clusters using elbow method
        return self._find_optimal_clusters_kmeans(embeddings)

    def _find_optimal_clusters_kmeans(self, embeddings: np.ndarray) -> int:
        """Find optimal number of clusters using elbow/silhouette method."""
        from sklearn.cluster import KMeans

        if len(embeddings) < 20:
            return min(10, max(3, len(embeddings) // 5))

        # Try different k values
        ks = range(5, min(50, len(embeddings) // 10), 5)
        inertias = []

        for k in ks:
            if k >= len(embeddings):
                break
            km = KMeans(n_clusters=k, random_state=42, n_init=3)
            km.fit(embeddings)
            inertias.append(km.inertia_)

        # Find elbow point (first derivative method)
        if len(inertias) < 3:
            return 10

        # Calculate second derivative to find elbow
        second_deriv = []
        for i in range(1, len(inertias) - 1):
            d1 = inertias[i] - inertias[i - 1]
            d2 = inertias[i + 1] - inertias[i]
            second_deriv.append(abs(d2 - d1))

        # Find optimal k (where curvature changes most)
        elbow_idx = np.argmin(second_deriv) + 1 if second_deriv else 0
        optimal_k = ks[elbow_idx]

        return max(5, min(optimal_k, len(embeddings) // 10))

    def _fit_kmeans(self, embeddings: np.ndarray) -> np.ndarray:
        """Fit K-Means clustering."""
        from sklearn.cluster import KMeans

        n_docs = len(embeddings)
        if self.n_clusters is None:
            n_clusters = self._compute_optimal_kmeans(embeddings)
        else:
            n_clusters = min(self.n_clusters, n_docs)

        kmeans = KMeans(n_clusters=n_clusters, random_state=42, n_init=10)
        return kmeans.fit_predict(embeddings)

    def _cluster_hdbscan(self, embeddings: np.ndarray) -> np.ndarray:
        """Cluster documents using HDBSCAN algorithm.

        Args:
            embeddings: Array of document embeddings

        Returns:
            Cluster labels array (noise points have label -1)

        """
        return self._fit_hdbscan(embeddings)

    def _fit_hdbscan(self, embeddings: np.ndarray) -> np.ndarray:
        """Fit HDBSCAN clustering with K-Means fallback."""
        try:
            import hdbscan
        except ImportError:
            import warnings

            warnings.warn(
                "HDBSCAN is not installed. Auto-switching to K-Means. "
                "Install HDBSCAN with: pip install hdbscan",
                UserWarning,
                stacklevel=2,
            )
            return self._fit_kmeans(embeddings)

        min_cluster_size = max(
            self.hdbscan_min_cluster_size,
            min(5, len(embeddings) // 10),
        )

        clusterer = hdbscan.HDBSCAN(
            min_cluster_size=min_cluster_size,
            min_samples=self.hdbscan_min_samples,
            metric="euclidean",
            cluster_selection_method="eom",
        )
        return clusterer.fit_predict(embeddings)

    def fit_transform(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
    ) -> np.ndarray:
        texts = documents_df[text_column].fillna("").tolist()

        embed_model = self._get_embed_model()
        embeddings = embed_model.encode(
            texts,
            show_progress_bar=True,
            convert_to_numpy=True,
        ).astype(np.float32)

        if self.algorithm == "hdbscan":
            hdbscan_ok = _hdbscan_available()
            if hdbscan_ok:
                labels = self._fit_hdbscan(embeddings)
            else:
                warnings.warn(
                    "HDBSCAN not available, using K-Means fallback",
                    UserWarning,
                    stacklevel=2,
                )
                labels = self._fit_kmeans(embeddings)
        else:
            labels = self._fit_kmeans(embeddings)

        if labels is None or len(labels) == 0:
            labels = np.zeros(len(embeddings), dtype=int)

        unique_labels = np.unique(labels)
        n_unique = len(unique_labels)
        if n_unique == 1 and unique_labels[0] == -1:
            self.n_clusters_found_ = 0
        elif n_unique == 1:
            self.n_clusters_found_ = 1
        else:
            self.n_clusters_found_ = int(np.sum(unique_labels != -1))

        self.cluster_labels_ = labels
        return labels

    def get_cluster_stats(self, df: pd.DataFrame) -> dict:
        """Get statistics about the clustering results."""
        if self.cluster_labels_ is None:
            msg = "Must call fit_transform before getting stats"
            raise ValueError(msg)

        cluster_counts = pd.Series(self.cluster_labels_).value_counts().sort_index()

        stats = {
            "total_clusters": int(self.n_clusters_found_),
            "cluster_sizes": {int(k): int(v) for k, v in cluster_counts.items()},
            "max_cluster_size": (
                int(cluster_counts.max()) if len(cluster_counts) > 0 else 0
            ),
            "min_cluster_size": (
                int(cluster_counts.min()) if len(cluster_counts) > 0 else 0
            ),
        }

        if self.algorithm == "kmeans":
            stats["algorithm"] = "kmeans"
            stats["n_clusters_configured"] = self.n_clusters
        else:
            stats["algorithm"] = "hdbscan"
            stats["min_cluster_size_used"] = self.hdbscan_min_cluster_size

        return stats
