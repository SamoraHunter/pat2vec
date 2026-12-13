"""Document embedding and indexing pipeline.

Implements scalable document indexing with:
- Batch processing to handle millions of documents
- Caching to avoid re-embedding unchanged documents
- Version tracking for model compatibility
- Incremental updates for new/modified documents

The indexer stores embeddings alongside document metadata,
enabling fast retrieval by semantic similarity.
"""

import hashlib
import logging
import pickle
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

try:
    from pat2vec.util.paths import INDEX_CACHE_DIR
except ImportError:
    INDEX_CACHE_DIR = "pat2vec/cache/index"

try:
    import faiss

    _FAISS_AVAILABLE = True
except ImportError:
    _FAISS_AVAILABLE = False

if TYPE_CHECKING:
    from .model_loader import ModelLoader

logger = logging.getLogger(__name__)


class DocumentIndexer:
    """Indexes documents with embeddings for semantic search.

    Features:
        - Processes documents in configurable batches
        - Caches embeddings per document hash (avoids recomputation)
        - Tracks which model version generated each index
        - Supports incremental updates without full re-indexing

    """

    def __init__(
        self,
        model_loader: "ModelLoader",
        cache_dir: str | Path = "/tmp/pat2vec_index_cache",
        batch_size: int = 1000,
        embedding_suffix: str = ".npy",
    ):
        """Initialize document indexer.

        Args:
            model_loader: ModelLoader instance for encoding.
            cache_dir: Directory for caching embeddings and index metadata.
            batch_size: Number of documents to process per batch.
            embedding_suffix: File extension for cached embeddings.

        """
        self.model_loader = model_loader
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)

        # Model-specific cache subdirectory to avoid hash collisions across models
        model_hash = hashlib.sha256(
            str(model_loader.get_version_hash()).encode(),
        ).hexdigest()[:8]
        self._model_cache_dir = self.cache_dir / f"model_{model_hash}"
        self._model_cache_dir.mkdir(parents=True, exist_ok=True)

        self.batch_size = batch_size
        self.embedding_suffix = embedding_suffix

        # Index storage
        self._embeddings: np.ndarray | None = None
        self._documents_df: pd.DataFrame | None = None
        self._normalized_embeddings: np.ndarray | None = None  # Cache for optimization
        self._index_metadata: dict[str, str] = {}
        self._doc_hash_to_idx: dict[str, int] = {}

        # FAISS index storage (optional)
        self._faiss_index: faiss.Index | None = None

    def _compute_text_hash(self, text: str) -> str:
        """Compute SHA256 hash of document text.

        Args:
            text: Document text to hash.

        Returns:
            Hexadecimal string (16 chars for efficiency).

        """
        return hashlib.sha256(str(text).encode()).hexdigest()[:8]

    def _get_cache_path(self, doc_hash: str) -> Path:
        """Get cache file path for document embedding.

        Args:
            doc_hash: Document text hash.

        Returns:
            Path to embedding_{doc_hash}.npy

        """
        return self._model_cache_dir / f"embedding_{doc_hash}{self.embedding_suffix}"

    def _load_cached_embedding(self, doc_hash: str) -> np.ndarray | None:
        """Load cached embedding if it exists and is valid.

        Args:
            doc_hash: Document text hash.

        Returns:
            Cached embedding array or None if not found/invalid.

        """
        cache_path = self._get_cache_path(doc_hash)

        if not cache_path.exists():
            return None

        try:
            # Use secure file reading with strict permissions
            stat_info = Path(cache_path).stat()
            # Check file is only writable by owner (mode 0o600 or stricter)
            if stat_info.st_mode & 0o077:
                logger.warning(
                    f"Cache file {cache_path} has insecure permissions, regenerating",
                )
                cache_path.unlink(missing_ok=True)
                return None

            with open(cache_path, "rb") as f:
                raw_data = pickle.load(f)

            # Verify data structure - security enhancement
            if not isinstance(raw_data, dict):
                logger.warning(
                    f"Cache file {cache_path} has invalid format (expected dict)",
                )
                cache_path.unlink(missing_ok=True)
                return None

            stored_hash = raw_data.get("hash")
            embedding = raw_data.get("embedding")

            # Enhanced validation
            if not isinstance(embedding, (list, tuple, np.ndarray)):
                logger.warning(f"Cache file {cache_path} has invalid embedding type")
                cache_path.unlink(missing_ok=True)
                return None

            if stored_hash != doc_hash:
                logger.warning(f"Cache file {cache_path} hash mismatch")
                cache_path.unlink(missing_ok=True)
                return None

            # Convert to numpy array
            if isinstance(embedding, (list, tuple)):
                embedding = np.asarray(embedding)

            if stored_hash == doc_hash and embedding is not None:
                return embedding.astype(np.float32)
        except Exception as e:
            logger.warning(f"Failed to load cached embedding {doc_hash}: {e}")
            cache_path.unlink(missing_ok=True)

        return None

    def _preload_cached_embeddings_batch(
        self,
        doc_hashes: list[str],
        max_workers: int = 8,
    ) -> dict[str, np.ndarray | None]:
        """Load multiple cached embeddings concurrently.

        Args:
            doc_hashes: List of document hashes to preload.
            max_workers: Maximum number of concurrent file I/O threads.

        Returns:
            Dict mapping hash -> embedding array (or None if failed/not found).

        """
        result_dict: dict[str, np.ndarray | None] = {}

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_hash = {
                executor.submit(self._load_cached_embedding, h): h for h in doc_hashes
            }

            for future in as_completed(future_to_hash):
                doc_hash = future_to_hash[future]
                try:
                    embedding = future.result()
                    result_dict[doc_hash] = embedding
                except Exception as e:
                    logger.warning(
                        f"Unexpected error loading cache for {doc_hash}: {e}",
                    )
                    result_dict[doc_hash] = None

        return result_dict

    def _save_cached_embedding(self, doc_hash: str, embedding: np.ndarray) -> None:
        """Save embedding to cache.

        Args:
            doc_hash: Document text hash.
            embedding: Embedding array to save.

        """
        # Verify embedding dimensions
        expected_dim = self.model_loader.embedding_dimension

        if len(embedding.shape) == 1:
            actual_dim = embedding.shape[0]
        else:
            actual_dim = embedding.shape[1] if embedding.ndim > 1 else 0

        if actual_dim != expected_dim:
            logger.warning(
                f"Embedding dimension mismatch: expected {expected_dim}, got {actual_dim}",
            )

        cache_path = self._get_cache_path(doc_hash)

        try:
            with open(cache_path, "wb") as f:
                pickle.dump({"hash": doc_hash, "embedding": embedding.tolist()}, f)
            # Set restrictive permissions
            Path(cache_path).chmod(0o600)
        except Exception as e:
            logger.error(f"Failed to save embedding for {doc_hash}: {e}")

    def fit_transform(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        id_column: str | None = None,
        metadata_columns: list[str] | None = None,
        force_recompute: bool = False,
        progress_callback=None,
    ) -> tuple[np.ndarray, pd.DataFrame]:
        """Index documents and return embeddings with metadata.

        Args:
            documents_df: Document DataFrame to index.
            text_column: Column containing document text.
            id_column: Optional column with document IDs for tracking.
            metadata_columns: Additional columns to store alongside embeddings.
            force_recompute: If True, re-embed all documents.
            progress_callback: Optional callback(idx, total) for progress updates.

        Returns:
            Tuple of (embeddings_array, documents_with_metadata_df).

        """
        if text_column not in documents_df.columns:
            msg = f"Text column '{text_column}' not found. Available: {list(documents_df.columns)}"
            raise ValueError(msg)

        df = documents_df.copy(deep=False)

        # Handle ID column
        if id_column is None or id_column not in df.columns:
            df["__doc_id__"] = range(len(df))
            id_col_name = "__doc_id__"
        else:
            df["__doc_id__"] = df[id_column]
            id_col_name = "__doc_id__"

        # Handle metadata columns
        if metadata_columns is None:
            # Use standard columns if available
            metadata_columns = [
                col
                for col in df.columns
                if col not in [text_column, id_column, "__doc_id__"]
            ]

        # Compute text hashes and check cache - preserve input row order
        texts = df[text_column].fillna("").astype(str).tolist()
        doc_hashes = [self._compute_text_hash(text) for text in texts]

        n_docs = len(texts)
        logger.info(f"Indexing {n_docs:,} documents")

        # Process in batches while preserving row order
        all_embeddings: list[np.ndarray] = []
        uncached_count = 0

        iterator = range(0, n_docs, self.batch_size)

        for batch_start in iterator:
            batch_end = min(batch_start + self.batch_size, n_docs)
            batch_indices = list(range(batch_start, batch_end))

            batch_texts = [texts[i] for i in batch_indices]
            batch_hashes = [doc_hashes[i] for i in batch_indices]

            # Check cache and collect embeddings preserving row order
            embeddings_batch: list[np.ndarray | None] = []

            # Preload all cached embeddings in this batch concurrently
            [
                h
                for h in batch_hashes
                if force_recompute or not (self._get_cache_path(h)).exists()
            ]

            if force_recompute:
                cached_results = {}
            else:
                cached_results = self._preload_cached_embeddings_batch(batch_hashes)

            for text_hash, _text in zip(batch_hashes, batch_texts, strict=False):
                if force_recompute:
                    embeddings_batch.append(None)
                    uncached_count += 1
                else:
                    cached_emb = cached_results.get(text_hash)

                    if cached_emb is not None:
                        embeddings_batch.append(cached_emb)
                    else:
                        embeddings_batch.append(None)
                        uncached_count += 1

            # Find indices that need encoding (preserve position)
            uncached_in_batch = [
                i for i, emb in enumerate(embeddings_batch) if emb is None
            ]

            # Encode uncached documents in batch
            if uncached_in_batch:
                texts_to_encode = [batch_texts[i] for i in uncached_in_batch]

                batch_embs = self.model_loader.encode_documents(
                    texts_to_encode,
                    show_progress=False,
                )

                # Fill in encoded embeddings at correct positions
                for local_idx, emb in zip(uncached_in_batch, batch_embs, strict=False):
                    embeddings_batch[local_idx] = emb
                    doc_hash = batch_hashes[local_idx]
                    self._save_cached_embedding(doc_hash, emb)

            # Verify all embeddings are present and append in order
            if len(embeddings_batch) != len(batch_indices):
                logger.error("Embedding count mismatch during processing")
                msg_0 = "Batch embedding count mismatch"
                raise RuntimeError(msg_0)

            all_embeddings.extend(embeddings_batch)

            # Progress update
            if progress_callback:
                progress_callback(batch_end, n_docs)

        # Convert to array - preserves input row order
        embeddings_array = np.array(all_embeddings).astype(np.float32)

        logger.info(
            f"Indexed {n_docs:,} documents. "
            f"Cached: {n_docs - uncached_count:,}, New/updated: {uncached_count:,}",
        )

        # Build lookup table (indices correspond to input row order)
        self._doc_hash_to_idx = {h: idx for idx, h in enumerate(doc_hashes)}

        # Create metadata dataframe preserving input row order
        doc_metadata = df[[id_col_name, *metadata_columns]].copy()
        doc_metadata["__embedding_available__"] = True

        # Store index
        self._embeddings = embeddings_array
        # Pre-compute normalized embeddings for optimized cosine similarity search
        doc_norms = np.linalg.norm(embeddings_array, axis=1, keepdims=True) + 1e-8
        self._normalized_embeddings = embeddings_array / doc_norms
        self._documents_df = doc_metadata.reset_index(drop=True)
        self._index_metadata = {
            "model_version": self.model_loader.get_version_hash(),
            "total_documents": str(n_docs),
            "embedding_dimension": str(self.model_loader.embedding_dimension),
            "generated_at": pd.Timestamp.now().isoformat(),
        }

        # Build FAISS index for large datasets (optional)
        if _FAISS_AVAILABLE and n_docs > 50000:
            self._build_faiss_index()

        return embeddings_array, doc_metadata

    def add_documents(
        self,
        newDocuments_df: pd.DataFrame,
        text_column: str = "body_analysed",
        append: bool = True,
    ) -> int:
        """Add new documents to existing index.

        Args:
            newDocuments_df: DataFrame with new documents to index.
            text_column: Column containing document text.
            append: If True, appends to existing index; if False, replaces.

        Returns:
            Number of newly indexed documents.

        """
        # Snapshot existing state before encoding
        old_embeddings = (
            self._embeddings.copy() if self._embeddings is not None else None
        )
        old_metadata_df = (
            self._documents_df.copy(deep=False)
            if self._documents_df is not None
            else None
        )

        # Index new documents - always returns embeddings aligned with input order
        new_embs, new_meta = self.fit_transform(
            newDocuments_df,
            text_column=text_column,
            force_recompute=False,
        )

        if len(new_embs) == 0:
            return 0

        if not append and old_embeddings is not None:
            # Replace entire index with new documents
            self._embeddings = new_embs
            self._documents_df = new_meta.reset_index(drop=True)
            texts = newDocuments_df[text_column].fillna("").astype(str).tolist()
            doc_hashes = [self._compute_text_hash(text) for text in texts]
            self._doc_hash_to_idx = {h: idx for idx, h in enumerate(doc_hashes)}
        elif append and len(new_embs) > 0:
            # Stack new embeddings with existing
            if old_embeddings is not None:
                len(old_embeddings)
                self._embeddings = np.vstack([old_embeddings, new_embs])

                # Update new metadata IDs to avoid collisions
                max_id = (
                    int(old_metadata_df["__doc_id__"].max())
                    if len(old_metadata_df) > 0
                    else -1
                )
                new_meta_copy = new_meta.copy(deep=True)
                new_meta_copy["__doc_id__"] = new_meta_copy["__doc_id__"] + (max_id + 1)

                # Concatenate metadata preserving row assignments
                self._documents_df = pd.concat(
                    [old_metadata_df, new_meta_copy],
                    ignore_index=True,
                )
            else:
                # No existing index, set initial state
                self._embeddings = new_embs
                self._documents_df = new_meta.reset_index(drop=True)

            # Update lookup table with new document indices (use indices in final embedding array)
            texts = newDocuments_df[text_column].fillna("").astype(str).tolist()
            doc_hashes = [self._compute_text_hash(text) for text in texts]

            base_idx = len(old_embeddings) if old_embeddings is not None else 0
            for idx, h in enumerate(doc_hashes):
                self._doc_hash_to_idx[h] = base_idx + idx

        # Update cached normalized embeddings for optimized retrieval
        self.update_normalized_embeddings()

        # Rebuild FAISS index if it exists and we have new normalized embeddings
        if _FAISS_AVAILABLE and self._faiss_index is not None:
            if len(self._normalized_embeddings) > 50000:
                self._build_faiss_index()

        return len(newDocuments_df)

    def get_index(self) -> tuple[np.ndarray, pd.DataFrame, dict[str, str]]:
        """Get current index state.

        Returns:
            Tuple of (embeddings, metadata_df, metadata_dict).

        """
        if self._embeddings is None or self._documents_df is None:
            msg = "Index not initialized"
            raise ValueError(msg)

        return (
            self._embeddings,
            self._documents_df,
            self._index_metadata.copy(),
        )

    def get_embedding(self, doc_hash: str) -> np.ndarray | None:
        """Get embedding for specific document hash.

        Args:
            doc_hash: Document text hash.

        Returns:
            Embedding array or None if not found.

        """
        idx = self._doc_hash_to_idx.get(doc_hash)

        if idx is None:
            return None

        if self._embeddings is None:
            return None

        return self._embeddings[idx]

    def update_normalized_embeddings(self) -> None:
        """Update cached normalized embeddings after modifications to _embeddings.

        Call this after add_documents() or any direct modification to embeddings
        to keep the pre-computed normalized embeddings in sync.
        """
        if self._embeddings is not None and len(self._embeddings) > 0:
            doc_norms = np.linalg.norm(self._embeddings, axis=1, keepdims=True) + 1e-8
            self._normalized_embeddings = self._embeddings / doc_norms

            # Rebuild FAISS index if it exists and we have new normalized embeddings
            if _FAISS_AVAILABLE and len(self._normalized_embeddings) > 50000:
                self._build_faiss_index()

    def clear_cache(self) -> None:
        """Clear all cached embeddings."""
        if self.cache_dir.exists():
            for cache_file in self.cache_dir.glob(f"*{self.embedding_suffix}"):
                cache_file.unlink()

        # Clear normalized embeddings cache
        self._normalized_embeddings = None

        logger.info(f"Cleared cache directory: {self.cache_dir}")

    def _build_faiss_index(self) -> None:
        """Build FAISS IndexFlatIP for efficient ANN search.

        Only called when FAISS is available and dataset > 50k documents.
        Uses normalized embeddings for cosine similarity via Inner Product.
        """
        if self._normalized_embeddings is None:
            return

        dimension = self._normalized_embeddings.shape[1]
        if dimension == 0:
            logger.warning("Cannot build FAISS index: zero dimension embeddings")
            return

        try:
            # Create IndexFlatIP for inner product search (cosine similarity on normalized vectors)
            self._faiss_index = faiss.IndexFlatIP(dimension)

            # Map FAISS indices back to doc_hash keys
            # FAISS stores indices 0..n-1 in the order embeddings were added
            doc_hash_keys = list(self._doc_hash_to_idx.keys())
            self._faiss_doc_indices = np.array(
                [self._doc_hash_to_idx[h] for h in doc_hash_keys],
                dtype=np.int64,
            )

            # Add normalized embeddings to FAISS index
            # FAISS requires float32, which we already have cached
            embeddings_np = np.ascontiguousarray(
                self._normalized_embeddings.astype(np.float32),
            )
            self._faiss_index.add(embeddings_np)

            logger.info(
                f"Built FAISS IndexFlatIP with {len(self._normalized_embeddings):,} documents",
            )
        except Exception as e:
            logger.warning(f"Failed to build FAISS index: {e}")
            self._faiss_index = None

    def save(self, path: str | Path) -> None:
        """Save index to disk with model version validation.

        Args:
            path: Directory path to save index files.

        """
        import pickle

        save_path = Path(path)
        save_path.mkdir(parents=True, exist_ok=True)

        # Validate model version matches before saving
        current_version = self.model_loader.get_version_hash()
        stored_version = self._index_metadata.get("model_version")

        if stored_version is not None and stored_version != current_version:
            msg = (
                f"Model version mismatch: index was created with {stored_version}, "
                f"but model is now at {current_version}"
            )
            raise ValueError(
                msg,
            )

        # Save embeddings
        np.save(save_path / "embeddings.npy", self._embeddings)

        # Save metadata as pickle (including __doc_id__ column)
        with open(save_path / "metadata.pkl", "wb") as f:
            pickle.dump(self._documents_df, f)

        # Save index metadata
        with open(save_path / "index_metadata.json", "w") as f:
            json.dump(self._index_metadata, f, indent=2)

        logger.info(f"Index saved to {save_path}")

    @classmethod
    def load(cls, path: str | Path, model_loader: "ModelLoader") -> "DocumentIndexer":
        """Load index from disk with model version validation.

        Args:
            path: Directory path containing saved index files.
            model_loader: ModelLoader instance (must match the saved model version).

        Returns:
            DocumentIndexer instance loaded from disk.

        """
        load_path = Path(path)

        # Load embeddings
        embeddings = np.load(load_path / "embeddings.npy")

        # Load metadata
        with open(load_path / "metadata.pkl", "rb") as f:
            metadata_df = pickle.load(f)

        # Load index metadata and validate model version
        with open(load_path / "index_metadata.json") as f:
            index_metadata = json.load(f)

        current_version = model_loader.get_version_hash()
        stored_version = index_metadata.get("model_version")

        if stored_version != current_version:
            msg = (
                f"Model version mismatch: saved index uses {stored_version}, "
                f"but provided model has {current_version}"
            )
            raise ValueError(
                msg,
            )

        # Reconstruct indexer
        indexer = cls.__new__(cls)
        indexer.model_loader = model_loader
        indexer.cache_dir = Path(INDEX_CACHE_DIR)
        indexer._model_cache_dir = indexer.cache_dir / "default"
        indexer.batch_size = 1000
        indexer.embedding_suffix = ".npy"

        indexer._embeddings = embeddings
        indexer._documents_df = metadata_df
        indexer._index_metadata = index_metadata
        indexer._doc_hash_to_idx = {}

        # Rebuild hash lookup table
        if "__doc_id__" in metadata_df.columns:
            for _idx, _row_id in enumerate(metadata_df["__doc_id__"]):
                # We can't reconstruct the original text hash without the text,
                # so we'll use row index as a fallback
                pass

        return indexer
