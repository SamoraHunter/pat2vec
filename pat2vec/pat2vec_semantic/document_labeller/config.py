"""Configuration loading for document labelling system."""

import os
from pathlib import Path


def load_ollama_config() -> tuple[str, str]:
    """Load Ollama configuration from .env file.

    Returns:
        Tuple of (OLLAMA_URL without trailing /v1, OLLAMA_MODEL)

    """
    env_locations = [
        Path("../pat2vec/.env"),
        Path(".env"),
    ]

    ollama_url = None
    ollama_model = None

    for env_path in env_locations:
        if not env_path.exists():
            continue

        try:
            with open(env_path) as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue

                    if "=" in line:
                        key, value = line.split("=", 1)
                        key = key.strip()
                        value = value.strip().strip('"').strip("'")

                        if key == "OLLAMA_URL" and not ollama_url:
                            # Normalize URL: remove trailing slash and /v1 suffix
                            ollama_url = value.rstrip("/").removesuffix("/v1")
                        elif key == "OLLAMA_MODEL" and not ollama_model:
                            ollama_model = value
        except Exception:
            continue

    if not ollama_url:
        ollama_url = os.environ.get("OLLAMA_URL", "http://localhost:11434")
        # Normalize URL
        ollama_url = ollama_url.rstrip("/").removesuffix("/v1")

    if not ollama_model:
        ollama_model = os.environ.get("OLLAMA_MODEL", "gemma2:latest")

    return ollama_url, ollama_model


class Config:
    """Configuration class for document labelling system."""

    def __init__(self, **kwargs):
        self.ollama_url, self.ollama_model = load_ollama_config()

        # Clustering config
        self.cluster_algorithm = "kmeans"
        self.n_clusters = None  # Auto-detect if None
        self.min_cluster_size = 5

        # Automatic cluster discovery
        self.use_auto_clusters = True
        self.auto_cluster_metric = "elbow"  # or "silhouette"

        # LLM sampling config
        self.samples_per_cluster = kwargs.get("samples_per_cluster", 10)
        self.max_samples_total = kwargs.get("max_samples_total", 500)
        self.sampling_strategy = "random"

        # Ollama config (can be overridden from kwargs)
        self.ollama_url = kwargs.get("ollama_url", self.ollama_url)
        self.ollama_model = kwargs.get("ollama_model", self.ollama_model)

        # LLM labeling flag
        self.use_llm_labeling = kwargs.get("use_llm_labeling", False)

        # Clustering config
        self.n_clusters = kwargs.get("n_clusters", self.n_clusters)

        # Embedding model
        self.embed_model = "all-MiniLM-L6-v2"

        # Preprocessing config
        self.max_doc_length = 8000
        self.min_doc_length = 50

    def to_dict(self) -> dict:
        """Return configuration as dictionary."""
        return {
            "ollama_url": self.ollama_url,
            "ollama_model": self.ollama_model,
            "use_llm_labeling": self.use_llm_labeling,
            "cluster_algorithm": self.cluster_algorithm,
            "n_clusters": self.n_clusters,
            "min_cluster_size": self.min_cluster_size,
            "samples_per_cluster": self.samples_per_cluster,
            "max_samples_total": self.max_samples_total,
            "sampling_strategy": self.sampling_strategy,
            "embed_model": self.embed_model,
            "max_doc_length": self.max_doc_length,
            "min_doc_length": self.min_doc_length,
        }
