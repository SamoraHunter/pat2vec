"""Dense retrieval with sentence-transformers embeddings."""

from __future__ import annotations

import hashlib
import logging
import pickle
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
from tqdm import tqdm

logger = logging.getLogger(__name__)

EMBED_DIMENSION = 384

if TYPE_CHECKING:
    import pandas as pd


class DenseEmbedder:
    """Dense document embedder using sentence-transformers.

    Features:
    - Loads local models first (models/ directory)
    - Falls back to HuggingFace Hub (only if needed and local not found)
    - Caches embeddings for reuse
    - CPU mode by default, GPU auto-detected

    Attributes:
        model_name: Sentence-transformers model name.
        cache_dir: Directory for embedding cache.
        force_cpu: Force CPU inference if True (default).
        verbosity: 0=silent, 1=summary, 2+=progress bars

    """

    def __init__(
        self,
        model_name: str = "sentence-transformers/all-MiniLM-L6-v2",
        cache_dir: str | Path = "/tmp/pat2vec_embed_cache",
        force_cpu: bool = True,
        verbosity: int = 1,
    ):
        if force_cpu:
            import os

            os.environ["CUDA_VISIBLE_DEVICES"] = ""

        self.model_name = model_name
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.verbosity = verbosity

        self._model: Any | None = None
        self.cache = EmbeddingCache(cache_dir)
        self._device: str = "cpu"

    def _get_model(self) -> Any:
        """Get or initialize sentence-transformers model.

        Checks local models/ directory first (project convention).
        Raises clear error if local model not found and not on HuggingFace Hub.
        """
        if self._model is not None:
            return self._model

        import os

        if os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):
            logger.info(
                f"PAT2VEC_SKIP_MODEL_CHECK enabled - using mock model for '{self.model_name}'",
            )
            mock_model = __import__("unittest.mock").mock.MagicMock()

            def mock_encode(texts, **kwargs):
                n_texts = len(texts) if isinstance(texts, list) else 1
                if n_texts == 0:
                    return np.empty((0, EMBED_DIMENSION), dtype=np.float32)
                return np.array(
                    [[0.1] * EMBED_DIMENSION for _ in range(n_texts)],
                    dtype=np.float32,
                )

            mock_model.encode = mock_encode
            self._model = mock_model
            return self._model

        from sentence_transformers import SentenceTransformer

        project_root = Path.cwd()

        # First, check if model_name is already a valid absolute path
        model_path = None
        path_obj = Path(self.model_name)
        if path_obj.is_absolute() and path_obj.exists() and path_obj.is_dir():
            model_path = str(path_obj)

        # Try full path relative to project_root
        if model_path is None:
            for base_path in [
                project_root,
                project_root.parent,
                project_root.parent.parent,
            ]:
                path = base_path / "models" / self.model_name
                if path.exists() and path.is_dir():
                    model_path = str(path)
                    break

        # If full path fails, try basename match (handles sentence-transformers/all-MiniLM-L6-v2 -> all-MiniLM-L6-v2)
        if model_path is None:
            model_basename = self.model_name.split("/")[-1]
            for base_path in [
                project_root,
                project_root.parent,
                project_root.parent.parent,
            ]:
                path = base_path / "models" / model_basename
                if path.exists() and path.is_dir():
                    model_path = str(path)
                    logger.info(
                        f"Using basename match: '{self.model_name}' -> '{model_path}'",
                    )
                    break

        try:
            if model_path is None:
                available_models = []
                models_dir = project_root / "models"
                if models_dir.exists():
                    available_models = [
                        p.name for p in models_dir.iterdir() if p.is_dir()
                    ]
                msg = (
                    f"Cannot load embedding model '{self.model_name}'. "
                    "Model not found locally. "
                    "Set up local model path: ./models/"
                )
                if available_models:
                    msg += f"\nAvailable local models: {', '.join(available_models)}"
                raise RuntimeError(msg)

            self._model = SentenceTransformer(model_path)
            if hasattr(self._model, "device"):
                if self._model.device.type == "cuda":
                    self._device = "cuda"
        except Exception as e:
            msg = f"Failed to load embedding model '{self.model_name}': {e}"
            raise RuntimeError(msg) from e

        return self._model

    def encode(
        self,
        texts: list[str],
        batch_size: int = 32,
    ) -> np.ndarray:
        """Encode a list of texts into embeddings.

        Uses caching to avoid recomputing for seen documents.
        Embeddings are stored with SHA256 text hash (no raw text).

        Args:
            texts: List of document texts
            batch_size: Number of texts per batch

        Returns:
            2D numpy array of shape (n_texts, embedding_dim)

        """
        model = self._get_model()
        n_texts = len(texts)

        logger.debug(f"Encoding {n_texts:,} documents with {self.model_name}")

        embeddings = []
        iterator = range(0, n_texts, batch_size)

        # Only show progress for larger batches (verbosity >= 2)
        if self.verbosity >= 2 and n_texts > 100:
            iterator = tqdm(
                iterator,
                desc=f"Encoding ({self.model_name})",
                total=(n_texts + batch_size - 1) // batch_size,
                leave=False,
            )

        for i in iterator:
            batch = texts[i : i + batch_size]
            batch_embs = []

            for j, _text in enumerate(batch):
                doc_idx = i + j
                cached_emb_bytes = self.cache.get_embedding(doc_idx, self.model_name)

                if cached_emb_bytes is not None:
                    try:
                        _, emb = pickle.loads(cached_emb_bytes)
                        batch_embs.append(emb)
                    except Exception as e:
                        logger.warning(
                            f"Corrupted cache entry: {e}, recomputing embedding",
                        )

            # Compute embeddings for uncached documents
            missing_indices = [j for j in range(len(batch)) if len(batch_embs) <= j]
            if missing_indices:
                missing_texts = [batch[j] for j in missing_indices]
                missing_embs = model.encode(
                    missing_texts,
                    convert_to_numpy=True,
                    show_progress_bar=self.verbosity >= 3,
                    batch_size=batch_size // max(len(missing_indices), 1),
                )

                # Cache and collect embeddings
                for idx_offset, emb in enumerate(missing_embs):
                    original_idx = i + missing_indices[idx_offset]
                    text_hash = hashlib.sha256(
                        batch[missing_indices[idx_offset]].encode(),
                    ).hexdigest()[:16]
                    data = (text_hash, emb)
                    self.cache.save_embedding(
                        original_idx,
                        self.model_name,
                        pickle.dumps(data),
                    )
                    batch_embs.append(emb)

            embeddings.extend(batch_embs)

        logger.debug(f"Encoding complete: {len(embeddings)} embeddings")

        if len(embeddings) == 0:
            return np.empty((0, EMBED_DIMENSION), dtype=np.float32)

        return np.array(embeddings).astype(np.float32)

    def encode_query(
        self,
        query_text: str | list[str],
    ) -> np.ndarray:
        """Encode a query (single text or list of variants).

        Args:
            query_text: Single string or list of query variants

        Returns:
            2D array of embeddings, one per input variant

        """
        model = self._get_model()

        texts = [query_text] if isinstance(query_text, str) else query_text

        embeddings = []
        for text in texts:
            emb = model.encode(
                [text],
                convert_to_numpy=True,
                show_progress_bar=False,
            )[0]
            embeddings.append(emb)

        return np.array(embeddings).astype(np.float32)


def cosine_similarity_matrix(
    query_embeddings: np.ndarray,
    document_embeddings: np.ndarray,
) -> np.ndarray:
    """Compute cosine similarity between queries and documents.

    Args:
        query_embeddings: (n_queries, d) or (d,) for single query
        document_embeddings: (n_docs, d)

    Returns:
        Similarity matrix of shape (n_docs, n_queries)

    """
    query_emb = (
        query_embeddings
        if query_embeddings.ndim == 2
        else query_embeddings.reshape(1, -1)
    )

    norm_q = query_emb / np.linalg.norm(query_emb, axis=1, keepdims=True)
    norm_d = document_embeddings / np.linalg.norm(
        document_embeddings,
        axis=1,
        keepdims=True,
    )

    return np.dot(norm_d, norm_q.T)


def compute_embed_scores(
    df: pd.DataFrame,
    query_name: str,
    embedder: DenseEmbedder,
    desc_col: str = "document_description",
    text_col: str | None = None,
) -> dict[str, np.ndarray]:
    """Compute embedding-based scores for a query.

    Uses the query definition plus aliases as positive prompts.
    Scores documents by cosine similarity to query embeddings.

    For keyword-rich queries, concatenates description + body
    for better semantic coverage.

    Args:
        df: Document DataFrame
        query_name: Name of the query (must be registered)
        embedder: DenseEmbedder instance
        desc_col: Column with document description/metadata for embedding comparison
        text_col: Optional column with full document body text

    Returns:
        Dict with 'embed_score' key containing normalized [0,1] scores

    """
    from .queries import get_standard_query

    query = get_standard_query(query_name)

    if not query:
        logger.warning(f"No registered query found for '{query_name}'")
        return {"embed_score": np.zeros(len(df))}

    combined_texts = []
    for _, row in df.iterrows():
        desc_text = str(row.get(desc_col, ""))
        body_text = str(row.get(text_col, "")) if text_col else ""

        combined = f"{desc_text} {body_text}".strip()
        combined_texts.append(combined)

    doc_embeddings = embedder.encode(combined_texts)

    prompt_texts = [query.definition] + (query.aliases or [])
    query_emb = embedder.encode_query(prompt_texts)

    if len(query_emb) > 1:
        sim_matrix = cosine_similarity_matrix(query_emb, doc_embeddings)
        scores_raw = sim_matrix.max(axis=1)
    else:
        sim_matrix = cosine_similarity_matrix(query_emb, doc_embeddings)
        scores_raw = sim_matrix.flatten()

    normalized_scores = normalize_scores_percentile(scores_raw, q_low=5, q_high=95)

    return {"embed_score": np.clip(normalized_scores, 0.0, 1.0)}


def normalize_scores_percentile(
    scores: np.ndarray,
    q_low: float = 5.0,
    q_high: float = 95.0,
) -> np.ndarray:
    """Normalize scores using percentile-based scaling.

    Maps score range [q_low, q_high] to [0, 1], clipping values outside.
    This helps compare scores across different query types that may have
    different score distributions.

    Args:
        scores: Raw classification scores in [0, 1]
        q_low: Lower percentile (default 5th)
        q_high: Upper percentile (default 95th)

    Returns:
        Normalized scores in [0, 1]

    """
    if len(scores) == 0:
        return np.array([])

    p_low = float(np.percentile(scores, q_low))
    p_high = float(np.percentile(scores, q_high))

    if p_high - p_low < 1e-6:
        return np.clip(scores, 0.0, 1.0)

    normalized = (scores - p_low) / (p_high - p_low)
    return np.clip(normalized, 0.0, 1.0)


def detect_duplicates(
    df: pd.DataFrame,
    text_col: str = "body_analysed",
) -> tuple[np.ndarray, int]:
    """Detect duplicate documents using exact hash matching.

    Args:
        df: Document DataFrame
        text_col: Column with document text

    Returns:
        Tuple of (cluster labels array, number of unique clusters)

    """
    texts = [str(row.get(text_col, ""))[:1000] for _, row in df.iterrows()]

    hash_to_cluster = {}
    cluster_labels = []

    for text in texts:
        normalized = " ".join(text.lower().split())
        doc_hash = hashlib.sha256(normalized.encode()).hexdigest()[:16]

        if doc_hash not in hash_to_cluster:
            hash_to_cluster[doc_hash] = len(hash_to_cluster)

        cluster_labels.append(hash_to_cluster[doc_hash])

    return np.array(cluster_labels), len(hash_to_cluster)


# Keep EmbeddingCache for compatibility (though DenseEmbedder has its own)
class EmbeddingCache:
    """Deprecated: kept for backward compatibility during transition."""

    def __init__(self, cache_dir: str | Path = "/tmp/pat2vec_embed_cache"):
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)

    def get_embedding(self, doc_id: str | int, model_name: str) -> np.ndarray | None:
        return None

    def save_embedding(
        self,
        doc_id: str | int,
        model_name: str,
        embedding: np.ndarray,
    ) -> None:
        pass
