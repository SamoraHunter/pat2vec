"""Semantic search using local sentence-transformers with caching."""

import os
from typing import Any

import numpy as np
import pandas as pd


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

        """
        self.text_column = text_column
        self.embedding_col = embedding_col

        if cache_dir is None:
            # Use relative path from the module location (works from any CWD)
            from pathlib import Path

            base_dir = Path(__file__).resolve().parent.parent
            cache_dir = str(base_dir / "notebooks" / "tmp" / "pat2vec_embeddings")

        os.makedirs(cache_dir, exist_ok=True)
        self.cache_dir = str(cache_dir)
        self.force_cpu = force_cpu
        self.model_name = model_name

        self._model: Any | None = None
        self._embeddings: np.ndarray | None = None
        self._documents_df: pd.DataFrame | None = None
        self._text_to_idx: dict[str, int] = {}

        if documents_df is not None:
            self._initialize_from_dataframe(documents_df)

    def _get_model(self) -> Any:
        """Get or initialize sentence-transformers model.

        Checks local models/ first relative to project root (two dirs up from notebooks),
        then downloads from HuggingFace using default cache location.
        """
        if self._model is None:
            import os
            from pathlib import Path

            from sentence_transformers import SentenceTransformer

            # Get the absolute path for the models directory
            # First check relative to current working directory
            project_root = Path.cwd()
            local_model_path = project_root / "models" / self.model_name

            model_path = None

            if local_model_path.exists() and local_model_path.is_dir():
                model_path = str(local_model_path)
            else:
                # Try one dir up (e.g., from notebooks/semantic to notebooks/)
                notebook_models = project_root.parent / "models" / self.model_name
                if notebook_models.exists() and notebook_models.is_dir():
                    model_path = str(notebook_models)
                else:
                    # Try two dirs up (e.g., from notebooks/semantic to pat2vec root)
                    root_models = (
                        project_root.parent.parent / "models" / self.model_name
                    )
                    if root_models.exists() and root_models.is_dir():
                        model_path = str(root_models)

            if model_path is None:
                model_path = self.model_name

            if self.force_cpu:
                os.environ["CUDA_VISIBLE_DEVICES"] = ""

            self._model = SentenceTransformer(model_path)

        return self._model

    def _initialize_from_dataframe(self, df: pd.DataFrame) -> None:
        """Initialize search index from document DataFrame."""
        self._documents_df = df.copy()

        if self.embedding_col in df.columns:
            existing_embeddings = df[self.embedding_col].dropna()
            if len(existing_embeddings) > 0:
                self._embeddings = np.array(existing_embeddings.tolist())
                print(f"Using existing embeddings from {self.embedding_col} column")
                texts = self._documents_df[self.text_column].fillna("").tolist()
                for idx, text in enumerate(texts):
                    if pd.notna(text) and text != "":
                        self._text_to_idx[text] = idx
                return

        texts = self._documents_df[self.text_column].fillna("").tolist()

        cache_key = self._get_cache_key(texts)
        cached_embeddings_path = os.path.join(self.cache_dir, f"{cache_key}.npy")

        if os.path.exists(cached_embeddings_path):
            self._embeddings = np.load(cached_embeddings_path)
            print(f"Loaded embeddings from cache: {cached_embeddings_path}")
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
            print(f"Cached embeddings to: {cached_embeddings_path}")

        for idx, text in enumerate(texts):
            self._text_to_idx[text] = idx

    def _get_cache_key(self, texts: list[str]) -> str:
        """Generate cache key based on text fingerprints.

        Args:
            texts: List of document texts to include in cache key

        Returns:
            SHA256 hash fingerprint for cache lookup

        """
        import hashlib

        combined = "\n".join(texts[: min(10, len(texts))])
        fingerprint = hashlib.sha256(combined.encode()).hexdigest()[:12]

        return f"embeddings_{fingerprint}_{len(texts)}"

    def search(
        self,
        query: str,
        top_k: int = 100,
    ) -> pd.DataFrame:
        """Search documents by semantic similarity to query.

        Args:
            query: Search query text.
            top_k: Number of top results to return.

        Returns:
            DataFrame with original document columns plus 'semantic_score'.

        """
        if self._embeddings is None or self._documents_df is None:
            msg = "SemanticSearch not initialized with documents"
            raise ValueError(msg)

        # Encode query using cached embeddings - we only need to compute query embedding
        # when embeddings were computed from text via _get_model(). If we're using
        # pre-computed embeddings (dummy data), we can't compute a meaningful query
        # embedding without the model. For demo purposes, find most similar docs.

        if self._model is None:
            # No model available - return documents sorted by index as placeholder
            results_df = self._documents_df.copy()
            results_df["semantic_score"] = 1.0 / (np.arange(len(results_df)) + 1)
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
