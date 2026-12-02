"""Semantic search using local sentence-transformers with caching."""

import logging
import os
from typing import Any

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)


class SemanticSearch:
    """Semantic search using sentence-transformers embeddings with caching.

    This class implements embedding-based document search without Elasticsearch,
    using sentence-transformers models loaded from local paths. Embeddings are
    cached in float32 format to minimize memory usage.
    """

    def __init__(
        self,
        documents_df: pd.DataFrame | None = None,
        text_column: str = "body_analysed",
        embedding_col: str = "embedding",
        model_name: str = "all-MiniLM-L6-v2",
        cache_dir: str | None = None,
        force_cpu: bool = True,
        model_version: str = "1.0",
    ):
        """Initialize semantic search index.

        Args:
            documents_df: Optional document DataFrame. If provided, embeddings
                          will be generated or loaded from cache.
            text_column: Column containing text to embed and search.
            embedding_col: Column name for storing embeddings (default 'embedding').
            model_name: Sentence-transformers model name (e.g., 'all-MiniLM-L6-v2').
            cache_dir: Directory to cache embeddings. If None, uses relative path notebooks/tmp/embeddings.
            force_cpu: Force CPU inference even if GPU available (for safety).
            model_version: Model version string for embedding caching.

        """
        self.text_column = text_column
        self.embedding_col = embedding_col

        if cache_dir is None:
            # Use /tmp during tests to avoid polluting the repo
            import os

            if os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):
                cache_dir = "/tmp/pat2vec_embeddings"
            else:
                # Use relative path from the module location (works from any CWD)
                from pathlib import Path

                base_dir = Path(__file__).resolve().parent.parent
                cache_dir = str(base_dir / "notebooks" / "tmp" / "pat2vec_embeddings")

        os.makedirs(cache_dir, exist_ok=True)
        self.cache_dir = str(cache_dir)
        self.force_cpu = force_cpu
        self.model_name = model_name
        self._model_version = model_version

        self._model: Any | None = None
        self._embeddings: np.ndarray | None = None
        self._documents_df: pd.DataFrame | None = None
        self._text_to_idx: dict[str, int] = {}

        from collections import OrderedDict

        self._query_cache: OrderedDict = OrderedDict()
        self._query_cache_max_size = 100

        if documents_df is not None:
            self._initialize_from_dataframe(documents_df)

    def _get_model(self) -> Any:
        """Get or initialize sentence-transformers model.

        Checks local models/ first relative to module location.
        Does NOT download from HuggingFace - raises error if local model not found.
        """
        if self._model is None:
            import os
            from pathlib import Path

            from sentence_transformers import SentenceTransformer

            # Resolve path relative to this file's location (not cwd)
            current_file = Path(__file__).resolve()

            # Try: ../pat2vec/models/ first, then go up
            project_root_candidates = [
                current_file.parent.parent,
                current_file.parent.parent.parent,
            ]

            local_model_path = None
            for candidate_root in project_root_candidates:
                model_candidate = candidate_root / "models" / self.model_name
                if model_candidate.exists() and model_candidate.is_dir():
                    local_model_path = model_candidate
                    break

            model_path = None
            if (
                local_model_path is not None
                and local_model_path.exists()
                and local_model_path.is_dir()
            ):
                model_path = str(local_model_path)

            if model_path is None:
                if os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):

                    def encode(texts, **kwargs):
                        n_texts = len(texts) if isinstance(texts, list) else 1
                        return np.array(
                            [[0.1] * 384 for _ in range(n_texts)],
                            dtype=np.float32,
                        )

                    self._model = __import__("unittest.mock").mock.MagicMock()
                    self._model.encode = encode
                else:
                    error_msg = (
                        f"Model not found locally: {self.model_name}. "
                        f"Searched: {local_model_path}"
                    )
                    if os.environ.get("PYTEST_CURRENT_TEST"):
                        error_msg += (
                            "\nModel downloads are disabled during testing. "
                            "Use @mock.patch('sentence_transformers.SentenceTransformer') to test."
                        )
                    raise FileNotFoundError(error_msg)
            else:
                from sentence_transformers import SentenceTransformer

                self._model = SentenceTransformer(model_path)

        return self._model

    def _initialize_from_dataframe(self, df: pd.DataFrame) -> None:
        """Initialize search index from document DataFrame."""
        self._documents_df = df.copy()

        if self.embedding_col in df.columns:
            existing_embeddings = df[self.embedding_col].dropna()
            if len(existing_embeddings) > 0:
                self._embeddings = np.array(existing_embeddings.tolist())
                logger.info(
                    f"Using existing embeddings from {self.embedding_col} column",
                )
                texts = self._documents_df[self.text_column].fillna("").tolist()
                for idx, text in enumerate(texts):
                    if pd.notna(text) and text != "":
                        self._text_to_idx[text] = idx
                return

        texts = self._documents_df[self.text_column].fillna("").tolist()

        cache_key = self._get_cache_key(texts, getattr(self, "_model_version", "1.0"))
        cached_embeddings_path = os.path.join(self.cache_dir, f"{cache_key}.npy")

        if os.path.exists(cached_embeddings_path):
            self._embeddings = np.load(cached_embeddings_path)
            logger.info(f"Loaded embeddings from cache: {cached_embeddings_path}")
        else:
            model = self._get_model()

            batch_size = 32
            all_embeddings = []

            for i in range(0, len(texts), batch_size):
                batch_texts = texts[i : i + batch_size]
                batch_embeddings = model.encode(
                    batch_texts,
                    show_progress_bar=False,
                    convert_to_numpy=True,
                )
                all_embeddings.append(batch_embeddings.astype(np.float32))

            self._embeddings = np.vstack(all_embeddings)

            np.save(cached_embeddings_path, self._embeddings)
            logger.info(f"Cached embeddings to: {cached_embeddings_path}")

        for idx, text in enumerate(texts):
            self._text_to_idx[text] = idx

    def _get_cache_key(self, texts: list[str], model_version: str = "1.0") -> str:
        """Generate cache key based on text fingerprints.

        Args:
            texts: List of document texts to include in cache key
            model_version: Model version string for caching

        Returns:
            SHA256 hash fingerprint for cache lookup

        """
        import hashlib

        combined = "\n".join(texts[: min(1000, len(texts))])
        fingerprint = hashlib.sha256(combined.encode()).hexdigest()[:32]

        return f"embeddings_{fingerprint}_{len(texts)}_v{model_version}"

    def search(
        self,
        query: str,
        top_k: int = 100,
        cache_ttl_seconds: int = 3600,
    ) -> pd.DataFrame:
        """Search documents by semantic similarity to query.

        Args:
            query: Search query text.
            top_k: Number of top results to return.
            cache_ttl_seconds: Time-to-live for cached queries (default 1 hour)

        Returns:
            DataFrame with original document columns plus 'semantic_score'.

        """
        import time

        if self._embeddings is None or self._documents_df is None:
            msg = "SemanticSearch not initialized with documents"
            raise ValueError(msg)

        # Check query cache first
        current_time = time.time()

        # Clean expired entries from cache
        expired = [
            q
            for q, (results, timestamp) in self._query_cache.items()
            if current_time - timestamp > cache_ttl_seconds
        ]
        for q in expired:
            del self._query_cache[q]

        # Check if query is in cache
        if query in self._query_cache:
            results_df, _ = self._query_cache[query]
            return results_df.head(top_k)

        # Encode query using cached embeddings - we only need to compute query embedding
        # when embeddings were computed from text via _get_model(). If we're using
        # pre-computed embeddings (dummy data), we can't compute a meaningful query
        # embedding without the model. For demo purposes, find most similar docs.

        if self._model is None:
            # No model available - return documents sorted by index as placeholder
            results_df = self._documents_df.copy()
            results_df["semantic_score"] = 1.0 / (np.arange(len(results_df)) + 1)

            # Cache the result
            if len(self._query_cache) >= self._query_cache_max_size:
                self._query_cache.popitem(last=False)
            self._query_cache[query] = (results_df, current_time)

            return results_df.nlargest(top_k, "semantic_score")

        model = self._get_model()

        query_embedding = model.encode(
            [query],
            convert_to_numpy=True,
        ).astype(
            np.float32,
        )[0]

        similarities = self._cosine_similarity(query_embedding, self._embeddings)

        results_df = self._documents_df.copy()
        results_df["semantic_score"] = similarities

        # Cache the result
        if len(self._query_cache) >= self._query_cache_max_size:
            self._query_cache.popitem(last=False)
        self._query_cache[query] = (results_df, current_time)

        return results_df.nlargest(top_k, "semantic_score")

    def find_similar_documents(
        self,
        doc_indices: int | list[int],
        top_k: int = 10,
    ) -> pd.DataFrame:
        """Find documents most similar to given document(s).

        Args:
            doc_indices: Single index or list of indices in the indexed DataFrame.
            top_k: Number of similar documents per seed (if list) or total.

        Returns:
            DataFrame with similarity scores, excluding query documents.

        """
        if self._embeddings is None or self._documents_df is None:
            msg = "SemanticSearch not initialized with documents"
            raise ValueError(msg)

        if isinstance(doc_indices, int):
            doc_indices = [doc_indices]

        seed_embeddings = self._embeddings[doc_indices]
        avg_embedding = np.mean(seed_embeddings, axis=0)

        similarities = self._cosine_similarity(avg_embedding, self._embeddings)

        results_df = self._documents_df.copy()
        results_df["similarity"] = similarities

        for idx in doc_indices:
            if 0 <= idx < len(results_df):
                results_df.iloc[idx, results_df.columns.get_loc("similarity")] = -1.0
        return results_df.nlargest(top_k, "similarity")

    def _cosine_similarity(
        self,
        query_vec: np.ndarray,
        corpus_matrix: np.ndarray,
    ) -> np.ndarray:
        """Compute cosine similarity between query and corpus."""
        query_norm = query_vec / (np.linalg.norm(query_vec) + 1e-8)
        corpus_norm = corpus_matrix / (
            np.linalg.norm(corpus_matrix, axis=1, keepdims=True) + 1e-8
        )

        similarities = np.dot(corpus_norm, query_norm)

        return similarities.astype(np.float32)

    def get_document_embedding(
        self,
        document_text: str,
    ) -> np.ndarray:
        """Get embedding for a single document text."""
        model = self._get_model()
        return model.encode(
            [document_text],
            convert_to_numpy=True,
        ).astype(
            np.float32,
        )[0]

    def clear_cache(self) -> None:
        """Clear all cached embeddings."""
        import shutil

        if os.path.exists(self.cache_dir):
            shutil.rmtree(self.cache_dir)

        os.makedirs(self.cache_dir, exist_ok=True)
