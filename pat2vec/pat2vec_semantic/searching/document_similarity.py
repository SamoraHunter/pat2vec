"""Document similarity computation and analysis using embeddings."""

import hashlib
import os
from typing import Any

import numpy as np
import pandas as pd


class DocumentSimilarity:
    """Compute pairwise document similarities using sentence-transformers embeddings.

    Provides methods for:
    - Computing full similarity matrix
    - Finding most similar document pairs
    - Clustering documents by semantic similarity
    - Detecting duplicate or near-duplicate documents
    """

    def __init__(
        self,
        model_name: str = "all-MiniLM-L6-v2",
        cache_dir: str | None = None,
        force_cpu: bool = True,
    ):
        """Initialize document similarity analyzer.

        Args:
            model_name: Sentence-transformers model name.
            cache_dir: Directory to cache embeddings. If None, uses ./notebooks/tmp/pat2vec_similarity.
            force_cpu: Force CPU inference even if GPU available.

        """
        if force_cpu:
            os.environ["CUDA_VISIBLE_DEVICES"] = ""

        self.model_name = model_name
        # Use /tmp during tests to avoid polluting the repo

        if os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):
            default_cache = "/tmp/pat2vec_similarity"
        else:
            # Use relative path from the project root (works from any CWD)
            from pathlib import Path

            # Navigate up from pat2vec/pat2vec_semantic/ to project root (3 levels up)
            base_dir = Path(__file__).resolve().parent.parent.parent
            default_cache = str(base_dir / "notebooks" / "tmp" / "pat2vec_similarity")

        self.cache_dir = cache_dir or default_cache
        self._model: Any | None = None

    def _get_model(self) -> Any:
        """Get or initialize sentence-transformers model.

        Checks local models/ first relative to the current working directory,
        then works upward through parent directories.
        Does NOT download from HuggingFace - raises error if local model not found.
        """
        if self._model is None:
            import os
            from pathlib import Path

            project_root = Path.cwd()
            local_model_path = project_root / "models" / self.model_name

            model_path = None

            if local_model_path.exists() and local_model_path.is_dir():
                model_path = str(local_model_path)
            else:
                # Try one dir up
                parent_models = project_root.parent / "models" / self.model_name
                if (
                    parent_models is not None
                    and parent_models.exists()
                    and parent_models.is_dir()
                ):
                    model_path = str(parent_models)
                else:
                    # Try two dirs up (e.g., from notebooks/semantic to pat2vec root)
                    root_models = (
                        project_root.parent.parent / "models" / self.model_name
                    )
                    if (
                        root_models is not None
                        and root_models.exists()
                        and root_models.is_dir()
                    ):
                        model_path = str(root_models)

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
                        f"Searched: models/{self.model_name}, "
                        f"{project_root.parent}/models/{self.model_name}, "
                        f"{project_root.parent.parent}/models/{self.model_name}"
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

    def compute_similarity_matrix(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        embedding_col: str = "embedding",
    ) -> tuple[pd.DataFrame, np.ndarray]:
        """Compute full pairwise similarity matrix for documents.

        Args:
            documents_df: Document DataFrame with text column.
            text_column: Column containing document text.
            embedding_col: Optional pre-computed embeddings column name.

        Returns:
            Tuple of (similarity_df, similarity_matrix)
                - similarity_df: Original DataFrame with added 'avg_similarity' column
                - similarity_matrix: Square matrix of pairwise similarities

        """
        texts = documents_df[text_column].fillna("").tolist()

        if embedding_col in documents_df.columns:
            embeddings = _extract_embeddings(documents_df[embedding_col])
            if len(embeddings) == 0:
                model = self._get_model()
                embeddings = model.encode(
                    texts,
                    show_progress_bar=False,
                    convert_to_numpy=True,
                ).astype(np.float32)
        else:
            model = self._get_model()
            embeddings = model.encode(
                texts,
                show_progress_bar=False,
                convert_to_numpy=True,
            ).astype(np.float32)

        similarity_matrix = self._cosine_similarity_matrix(embeddings)

        similarity_df = documents_df.copy()
        np.fill_diagonal(similarity_matrix, 0)
        avg_similarities = similarity_matrix.mean(axis=1)
        similarity_df["avg_similarity"] = avg_similarities

        return similarity_df, similarity_matrix

    def find_most_similar_pairs(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        top_n: int = 10,
        min_similarity: float | None = None,
        id_column: str = "index",
    ) -> pd.DataFrame:
        """Find the most similar document pairs.

        Args:
            documents_df: Document DataFrame.
            text_column: Column containing document text.
            top_n: Number of top pairs to return.
            min_similarity: Minimum similarity threshold.
            id_column: Column name containing document IDs. Use "index" to use DataFrame index.

        Returns:
            DataFrame with columns: doc1_id, doc2_id, similarity, doc1_text, doc2_text

        """
        texts = documents_df[text_column].fillna("").tolist()
        model = self._get_model()

        embeddings = model.encode(
            texts,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        sim_matrix = self._cosine_similarity_matrix(embeddings)
        np.fill_diagonal(sim_matrix, 0)

        results = []
        indices = np.triu_indices_from(sim_matrix, k=1)

        for i, j in zip(indices[0], indices[1], strict=True):
            sim_score = float(sim_matrix[i, j])
            if min_similarity is None or sim_score >= min_similarity:
                id1 = (
                    documents_df.index[i]
                    if id_column == "index"
                    else documents_df.iloc[i][id_column]
                )
                id2 = (
                    documents_df.index[j]
                    if id_column == "index"
                    else documents_df.iloc[j][id_column]
                )
                results.append(
                    {
                        "doc1_id": id1,
                        "doc2_id": id2,
                        "similarity": sim_score,
                        "doc1_text": str(documents_df.iloc[i][text_column])[:100]
                        + "...",
                        "doc2_text": str(documents_df.iloc[j][text_column])[:100]
                        + "...",
                    },
                )

        return (
            pd.DataFrame(results).sort_values("similarity", ascending=False).head(top_n)
        )

    def detect_duplicates(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        threshold: float = 0.9,
    ) -> list[dict[str, Any]]:
        """Detect near-duplicate document pairs.

        Args:
            documents_df: Document DataFrame.
            text_column: Column containing document text.
            threshold: Similarity threshold for duplicate detection.

        Returns:
            List of dicts with document pairs above threshold.

        """
        texts = documents_df[text_column].fillna("").tolist()
        model = self._get_model()

        embeddings = model.encode(
            texts,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        sim_matrix = self._cosine_similarity_matrix(embeddings)
        np.fill_diagonal(sim_matrix, 0)

        duplicates = []
        indices = np.where(sim_matrix >= threshold)

        for i, j in zip(indices[0], indices[1], strict=True):
            if i < j:
                duplicates.append(
                    {
                        "doc1_id": documents_df.index[i],
                        "doc2_id": documents_df.index[j],
                        "similarity": float(sim_matrix[i, j]),
                        "doc1_preview": str(documents_df.iloc[i][text_column])[:150]
                        + "...",
                        "doc2_preview": str(documents_df.iloc[j][text_column])[:150]
                        + "...",
                    },
                )

        return duplicates

    def get_document_cluster(
        self,
        document_ids: list[str | int],
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        top_k_per_doc: int = 3,
    ) -> pd.DataFrame:
        """Find documents similar to a set of seed documents (cluster).

        Args:
            document_ids: List of document IDs to use as cluster seeds.
            documents_df: Full document DataFrame.
            text_column: Column containing document text.
            top_k_per_doc: Number of similar docs per seed.

        Returns:
            DataFrame with similar documents and their similarity scores.

        """
        texts = documents_df[text_column].fillna("").tolist()
        model = self._get_model()

        embeddings = model.encode(
            texts,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        seed_embeddings = embeddings[
            [documents_df.index.get_loc(i) for i in document_ids]
        ]
        avg_embedding = np.mean(seed_embeddings, axis=0)

        similarities = self._cosine_similarity(avg_embedding, embeddings)

        results_df = documents_df.copy()
        results_df["similarity"] = similarities

        for doc_id in document_ids:
            if doc_id in results_df.index:
                results_df.loc[doc_id, "similarity"] = -1.0

        return (
            results_df.sort_values("similarity", ascending=False)
            .head(len(document_ids) * top_k_per_doc)
            .reset_index()
        )

    def _cosine_similarity_matrix(
        self,
        embeddings: np.ndarray,
    ) -> np.ndarray:
        """Compute pairwise cosine similarity matrix.

        Args:
            embeddings: Matrix of shape (n_docs, embedding_dim)

        Returns:
            Square matrix of shape (n_docs, n_docs) with similarities

        """
        norms = np.linalg.norm(embeddings, axis=1, keepdims=True)
        normalized = embeddings / (norms + 1e-8)

        return np.dot(normalized, normalized.T).astype(np.float32)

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

        return np.dot(corpus_norm, query_norm).astype(np.float32)


def _extract_embeddings(series: pd.Series) -> np.ndarray:
    """Extract embeddings from Series (handles both list and array formats)."""
    first_val = series.iloc[0] if len(series) > 0 else []

    if isinstance(first_val, (list, np.ndarray)):
        try:
            return np.vstack(series.tolist()).astype(np.float32)
        except Exception:
            pass

    return np.array([])


def compute_document_fingerprint(text: str) -> str:
    """Compute SHA256 fingerprint for document text.

    Useful for detecting exact duplicates across documents.

    Args:
        text: Document text to fingerprint.

    Returns:
        Hex digest string of length 64 characters.

    """
    return hashlib.sha256(str(text).encode()).hexdigest()


def compare_document_fingerprints(
    fp1: str,
    fp2: str,
) -> bool:
    """Compare two document fingerprints for exact match.

    Args:
        fp1: First fingerprint (64-char hex digest).
        fp2: Second fingerprint (64-char hex digest).

    Returns:
        True if fingerprints are identical, False otherwise.

    """
    return fp1 == fp2
