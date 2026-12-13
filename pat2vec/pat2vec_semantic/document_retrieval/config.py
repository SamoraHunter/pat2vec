"""Configuration classes for document retrieval system.

Provides type-safe configuration for:
- Model loading and encoding
- Training hyperparameters
- Indexing parameters
- Retrieval behavior

All configuration follows the existing pat2vec conventions using
config_class-style initialization with sensible defaults.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

try:
    from pat2vec.util.paths import CACHE_DIR, OUTPUT_DIR
except ImportError:

    def _fallback_cache_dir() -> str:
        return "pat2vec/cache"

    def _fallback_output_dir() -> str:
        return "pat2vec/output"

    CACHE_DIR = _fallback_cache_dir()
    OUTPUT_DIR = _fallback_output_dir()


@dataclass
class RetrievalConfig:
    """Configuration for document retrieval operations.

    Args:
        model_name: Sentence-transformers model identifier.
        cache_dir: Directory for caching embeddings and models.
        force_cpu: Force CPU mode (default True for production).
        verbosity: Logging verbosity level.
        default_top_k: Default number of search results.
        min_similarity: Minimum similarity threshold for results.

    """

    model_name: str = "all-MiniLM-L6-v2"
    cache_dir: str = CACHE_DIR
    force_cpu: bool = True
    verbosity: int = 1

    # Retrieval defaults
    default_top_k: int = 10
    min_similarity: float = 0.0


@dataclass
class TrainingConfig:
    """Configuration for embedding model training.

    Args:
        output_dir: Directory for saving trained models and checkpoints.
        learning_rate: AdamW optimizer learning rate.
        num_epochs: Maximum training epochs.
        batch_size: Number of document pairs per batch.
        warmup_ratio: Fraction of steps for learning rate warmup.
        validation_split: Fraction of data for validation.
        early_stopping_patience: Epochs without improvement before stopping.
        random_seed: Random seed for reproducibility.

    """

    output_dir: str = OUTPUT_DIR
    learning_rate: float = 1e-5
    num_epochs: int = 3
    batch_size: int = 8
    warmup_ratio: float = 0.1
    validation_split: float = 0.1
    early_stopping_patience: int = 2
    random_seed: int = 42


@dataclass
class IndexingConfig:
    """Configuration for document indexing.

    Args:
        batch_size: Number of documents to process per batch.
        embedding_suffix: File extension for cached embeddings.
        text_column: Column containing document text in input DataFrame.
        id_column: Optional column with unique document identifiers.

    """

    batch_size: int = 1000
    embedding_suffix: str = ".npy"
    text_column: str = "body_analysed"
    id_column: str | None = None


def load_config_from_dict(config_dict: dict[str, Any]) -> RetrievalConfig:
    """Create RetrievalConfig from dictionary (e.g., loaded from JSON/YAML).

    Args:
        config_dict: Dictionary with configuration keys.

    Returns:
        Configured RetrievalConfig instance.

    """
    return RetrievalConfig(
        model_name=config_dict.get("model_name", "all-MiniLM-L6-v2"),
        cache_dir=config_dict.get("cache_dir", CACHE_DIR),
        force_cpu=config_dict.get("force_cpu", True),
        verbosity=config_dict.get("verbosity", 1),
        default_top_k=config_dict.get("default_top_k", 10),
        min_similarity=config_dict.get("min_similarity", 0.0),
    )


def save_config_to_dict(config: RetrievalConfig) -> dict[str, Any]:
    """Convert RetrievalConfig to dictionary for serialization.

    Args:
        config: Configuration instance to serialize.

    Returns:
        Dictionary with configuration values.

    """
    return {
        "model_name": config.model_name,
        "cache_dir": config.cache_dir,
        "force_cpu": config.force_cpu,
        "verbosity": config.verbosity,
        "default_top_k": config.default_top_k,
        "min_similarity": config.min_similarity,
    }


def load_training_config_from_dict(
    config_dict: dict[str, Any],
) -> TrainingConfig:
    """Create TrainingConfig from dictionary.

    Args:
        config_dict: Dictionary with training configuration keys.

    Returns:
        Configured TrainingConfig instance.

    """
    return TrainingConfig(
        output_dir=config_dict.get("output_dir", OUTPUT_DIR),
        learning_rate=config_dict.get("learning_rate", 1e-5),
        num_epochs=config_dict.get("num_epochs", 3),
        batch_size=config_dict.get("batch_size", 8),
        warmup_ratio=config_dict.get("warmup_ratio", 0.1),
        validation_split=config_dict.get("validation_split", 0.1),
        early_stopping_patience=config_dict.get("early_stopping_patience", 2),
        random_seed=config_dict.get("random_seed", 42),
    )


def load_indexing_config_from_dict(
    config_dict: dict[str, Any],
) -> IndexingConfig:
    """Create IndexingConfig from dictionary.

    Args:
        config_dict: Dictionary with indexing configuration keys.

    Returns:
        Configured IndexingConfig instance.

    """
    return IndexingConfig(
        batch_size=config_dict.get("batch_size", 1000),
        embedding_suffix=config_dict.get("embedding_suffix", ".npy"),
        text_column=config_dict.get("text_column", "body_analysed"),
        id_column=config_dict.get("id_column"),
    )
