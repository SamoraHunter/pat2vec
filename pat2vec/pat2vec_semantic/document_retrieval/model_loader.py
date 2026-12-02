"""Model loading and configuration for document retrieval.

Provides configurable pretrained medical embedding model loading with:
- Local model first (models/ directory)
- Remote fallback (HuggingFace Hub)
- Fine-tuning capability using existing doctype patterns
- Model version management for indexing compatibility
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    from typing_extensions import Self

logger = logging.getLogger(__name__)

# Common embedding dimensions
MINILM_EMBED_DIM = 384
CLINICALBERT_EMBED_DIM = 768
MEDBED_SMALL_V1_DIM = 384


def get_model_embedding_dim(model_name: str) -> int:
    """Get the default embedding dimension for a model.

    Args:
        model_name: Model identifier or path.

    Returns:
        Embedding dimension (384 for MiniLM/MedEmbed, 768 for ClinicalBERT).

    """
    model_lower = model_name.lower()
    if "clinicalbert" in model_lower or "clinical_bert" in model_lower:
        return CLINICALBERT_EMBED_DIM
    # Default to 384 for most models (MiniLM, MedEmbed)
    return MINILM_EMBED_DIM


class ModelLoader:
    """Loads and manages embedding models with version tracking.

    Features:
        - Loads local models first (models/ directory)
        - Falls back to HuggingFace Hub if not found
        - Tracks model metadata for index compatibility
        - Supports both query and document encoding

    Attributes:
        model_name: Sentence-transformers model identifier.
        model_path: Path to loaded model (local or remote).
        device: Computation device ('cuda' or 'cpu').
        embedding_dimension: Output embedding size.

    """

    def __init__(
        self,
        model_name: str = "all-MiniLM-L6-v2",
        cache_dir: str | Path = "/tmp/pat2vec_retrieval_cache",
        force_cpu: bool = True,
        verbosity: int = 1,
    ):
        """Initialize ModelLoader with configuration.

        Args:
            model_name: Sentence-transformers model name or path.
                       Can be a local path or HuggingFace model ID.
            cache_dir: Directory for caching embeddings and models.
            force_cpu: Force CPU mode even if GPU available (default True).
            verbosity: Logging level (0=silent, 1=normal, 2=detailed).

        """
        if force_cpu:
            os.environ["CUDA_VISIBLE_DEVICES"] = ""

        self.model_name = model_name
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.verbosity = verbosity
        self.force_cpu = force_cpu

        self._model: Any | None = None
        self.model_path: str | None = None
        self.device: str = "cpu"

        # Auto-detect embedding dimension for common models
        get_model_embedding_dim(model_name)
        if "ClinicalBERT" in model_name or "clinicalbert" in model_name.lower():
            self.embedding_dimension = CLINICALBERT_EMBED_DIM
        elif "medembed" in model_name.lower():
            self.embedding_dimension = MEDBED_SMALL_V1_DIM
        else:
            self.embedding_dimension = MINILM_EMBED_DIM

        # Cache version hash to avoid recomputation
        self._version_hash: str | None = None

    def _find_local_model(self) -> Path | None:
        """Search for model in local models directories.

        Returns:
            Path to local model directory if found, else None.

        """
        project_roots = [
            Path.cwd(),
            Path.cwd().parent,
            Path.cwd().parent.parent,
            Path(__file__).resolve().parent.parent,
        ]

        # Handle sentence-transformers/all-MiniLM-L6-v2 format
        model_basename = self.model_name.split("/")[-1]

        for root in project_roots:
            candidates = [
                root / "models" / self.model_name,
                root / "models" / model_basename,
            ]
            for candidate in candidates:
                if candidate.exists() and candidate.is_dir():
                    logger.info(f"Found local model at: {candidate}")
                    return candidate

        return None

    def _get_model(self) -> Any:
        """Load or return cached sentence-transformers/ClinicalBERT model.

        Returns:
            Loaded SentenceTransformer or transformers model instance.

        Raises:
            RuntimeError: If model cannot be loaded locally or from HF Hub.

        """
        if self._model is not None:
            return self._model

        if os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):
            logger.info(
                "PAT2VEC_SKIP_MODEL_CHECK enabled - using mock embedding model",
            )

            def mock_encode(texts: list[str], **kwargs) -> np.ndarray:
                n = len(texts) if isinstance(texts, list) else 1
                return np.array(
                    [[0.1] * MINILM_EMBED_DIM for _ in range(n)],
                    dtype=np.float32,
                )

            self._model = __import__("unittest.mock").mock.MagicMock()
            self._model.encode = mock_encode
            self.model_path = "mock"
            self.embedding_dimension = MINILM_EMBED_DIM
            return self._model

        # Check if ClinicalBERT (uses transformers instead of sentence-transformers)
        self.model_name.lower()

        try:
            from sentence_transformers import SentenceTransformer

            local_path = self._find_local_model()

            if local_path is not None:
                model_path = str(local_path)
                logger.info(f"Loading local model: {model_path}")
            else:
                model_path = self.model_name
                logger.info(f"Loading HuggingFace model: {model_path}")

            self._model = SentenceTransformer(model_path)

            if hasattr(self._model, "device"):
                if self._model.device.type == "cuda":
                    self.device = "cuda"

            self.model_path = model_path

            # Get embedding dimension from actual model
            try:
                dummy_emb = self._model.encode(["test"], convert_to_numpy=True)
                self.embedding_dimension = dummy_emb.shape[1]
            except Exception:
                logger.warning(
                    "Could not auto-detect embedding dimension, using default",
                )

            if self.verbosity >= 1:
                logger.info(
                    f"Model loaded: {self.model_name}, "
                    f"dimension={self.embedding_dimension}, device={self.device}",
                )

        except FileNotFoundError as e:
            msg = (
                f"Model not found: '{self.model_name}'. "
                "Please download to models/ directory or disable PAT2VEC_SKIP_MODEL_CHECK"
            )
            raise RuntimeError(msg) from e
        except Exception as e:
            msg = f"Failed to load model '{self.model_name}': {e}"
            raise RuntimeError(msg) from e

        return self._model

    def _encode_batch(self, batch_texts: list[str]) -> np.ndarray:
        """Encode a single batch of texts into embeddings.

        Args:
            batch_texts: List of text strings to encode.

        Returns:
            2D numpy array of embeddings for this batch.

        Raises:
            Exception: If encoding fails (caught and logged by caller).

        """
        model = self._get_model()
        return model.encode(
            batch_texts,
            convert_to_numpy=True,
            show_progress_bar=False,
            batch_size=len(batch_texts),
        ).astype(np.float32)

    def encode_documents(
        self,
        texts: list[str],
        batch_size: int = 32,
        show_progress: bool = True,
    ) -> np.ndarray:
        """Encode a list of document texts into embeddings.

        Args:
            texts: List of document text strings to embed.
            batch_size: Number of texts per encoding batch.
            show_progress: Display progress bar for large batches.

        Returns:
            2D numpy array of shape (n_texts, embedding_dimension).

        """
        num_batches = max(1, (len(texts) + batch_size - 1) // batch_size)
        max_workers = min(8, num_batches + 1)

        iterator = range(0, len(texts), batch_size)

        if show_progress and self.verbosity >= 2 and len(texts) > 100:
            from tqdm import tqdm

            iterator = tqdm(
                iterator,
                desc=f"Encoding documents ({self.model_name})",
                total=num_batches,
            )

        all_embeddings = []

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = []
            for i in iterator:
                batch = texts[i : i + batch_size]
                future = executor.submit(self._encode_batch, batch)
                futures.append((i, future))

            for i, future in futures:
                try:
                    batch_emb = future.result()
                    all_embeddings.append(batch_emb)
                except Exception as e:
                    logger.error(f"Failed to encode batch at index {i}: {e}")

        if not all_embeddings:
            return np.empty((0, self.embedding_dimension), dtype=np.float32)

        embeddings = np.vstack(all_embeddings)

        if self.verbosity >= 1:
            logger.info(f"Encoded {len(texts):,} documents -> {embeddings.shape}")

        return embeddings

    def encode_queries(
        self,
        queries: str | list[str],
        batch_size: int = 32,
    ) -> np.ndarray:
        """Encode query text(s) into embedding(s).

        Args:
            queries: Single query string or list of query strings.
            batch_size: Batch size for encoding (ignored for single query).

        Returns:
            2D array of shape (n_queries, embedding_dimension).
            Returns single row for string input.

        """
        model = self._get_model()

        if isinstance(queries, str):
            queries = [queries]

        # Batch encode all queries in a single call (major optimization)
        embeddings = model.encode(
            queries,
            convert_to_numpy=True,
            show_progress_bar=False,
            batch_size=(
                min(batch_size, len(queries)) if hasattr(self, "batch_size") else 32
            ),
        )

        result = embeddings.astype(np.float32)

        if self.verbosity >= 1:
            logger.info(f"Encoded {len(queries):,} queries -> {result.shape}")

        return result

    def get_version_hash(self) -> str:
        """Generate version hash for model identification.

        Combines model name, embedding dimension, device, and a hash of the
        loaded model weights to track fine-tuned variants correctly.

        Returns:
            16-character hexadecimal hash string.

        """
        if self._model is None:
            # For pretrained/unloaded models, use model path/metadata only
            model_info = {
                "model_name": self.model_name,
                "embedding_dimension": self.embedding_dimension,
                "device": self.device,
            }
        else:
            # For loaded models, include a hash of the weights
            # Use state_dict to get a deterministic representation
            try:
                state_dict = self._model.state_dict()
                weight_hashes = {}
                for key in sorted(state_dict.keys()):
                    weight_val = state_dict[key]
                    if hasattr(weight_val, "numpy"):
                        arr = weight_val.numpy()
                        weight_hashes[key] = hashlib.sha256(arr.tobytes()).hexdigest()[
                            :16
                        ]
                    else:
                        # Handle non-tensor values
                        weight_hashes[key] = str(weight_val)[:32]

                model_info = {
                    "model_name": self.model_name,
                    "embedding_dimension": self.embedding_dimension,
                    "device": self.device,
                    "weight_fingerprint": str(sorted(weight_hashes.items())),
                }
            except Exception:
                # Fall back to metadata if weights can't be hashed
                model_info = {
                    "model_name": self.model_name,
                    "embedding_dimension": self.embedding_dimension,
                    "device": self.device,
                    "model_path": self.model_path or "unknown",
                }

            data_str = json.dumps(model_info, sort_keys=True)
            h = hashlib.sha256(data_str.encode()).hexdigest()[:16]
            self._version_hash = h  # Cache for future calls
            return h
        return None

    def get_model_metadata(self) -> dict[str, str | int]:
        """Get model metadata for storage in index.

        Returns:
            Dictionary with version information and configuration.

        """
        return {
            "model_name": self.model_name,
            "model_path": self.model_path or "unknown",
            "embedding_dimension": str(self.embedding_dimension),
            "device": self.device,
            "version_hash": self.get_version_hash(),
        }

    @classmethod
    def from_config(cls, config_dict: dict[str, Any]) -> Self:
        """Create ModelLoader instance from configuration dictionary.

        Args:
            config_dict: Dictionary with model_name, cache_dir, force_cpu keys.

        Returns:
            Initialized ModelLoader instance.

        """
        return cls(
            model_name=config_dict.get("model_name", "all-MiniLM-L6-v2"),
            cache_dir=config_dict.get("cache_dir", "/tmp/pat2vec_retrieval_cache"),
            force_cpu=config_dict.get("force_cpu", True),
        )


def get_default_model_name() -> str:
    """Get default embedding model name for document retrieval.

    Returns:
        Default model identifier string.

    """
    return "all-MiniLM-L6-v2"


def load_embedding_model(
    model_name: str | None = None,
    force_cpu: bool = True,
) -> ModelLoader:
    """Convenience function to create configured ModelLoader instance.

    Args:
        model_name: Model identifier (uses default if None).
        force_cpu: Force CPU mode (default True).

    Returns:
        Configured ModelLoader ready for encoding.

    """
    return ModelLoader(
        model_name=model_name or get_default_model_name(),
        force_cpu=force_cpu,
    )
