"""Semantic search and retrieval service.

Implements query-based document retrieval:
- Direct embedding of user queries (no LLM enrichment)
- Nearest neighbor search over indexed documents
- Result ranking by similarity score
- Configurable result limits and filtering

The retriever provides a clean API for semantic document search
without requiring users to understand embedding internals.
"""

from __future__ import annotations

import importlib.util
import logging
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

_FAISS_AVAILABLE = importlib.util.find_spec("faiss") is not None

if TYPE_CHECKING:
    from .indexer import DocumentIndexer

logger = logging.getLogger(__name__)

logger = logging.getLogger(__name__)


class SemanticRetriever:
    """Retrieves semantically similar documents for user queries.

    Features:
        - Embeds queries directly using configured model
        - Performs cosine similarity search over indexed documents
        - Returns ranked results with similarity scores
        - Includes document metadata in output

    """

    def __init__(
        self,
        indexer: DocumentIndexer,
        default_top_k: int = 10,
        min_similarity: float = 0.0,
        max_query_cache_size: int = 100,
    ):
        """Initialize semantic retriever.

        Args:
            indexer: DocumentIndexer instance containing indexed documents.
            default_top_k: Default number of results to return.
            min_similarity: Minimum similarity threshold (0.0 to 1.0).
            max_query_cache_size: Maximum number of query embeddings to cache per search session.

        """
        self.indexer = indexer
        self.default_top_k = default_top_k
        self.min_similarity = min_similarity
        self._max_query_cache_size = max_query_cache_size
        self._query_cache: dict[str, np.ndarray] = {}

    def _cache_query_embeddings(
        self,
        queries: str | list[str],
        embeddings: np.ndarray,
    ) -> None:
        """Cache query embeddings for future use.

        Args:
            queries: Query string or list of query strings (used as cache key).
            embeddings: Encoded query embeddings to cache.

        """
        cache_key = self._get_cache_key(queries)
        if len(self._query_cache) >= self._max_query_cache_size:
            oldest_key = next(iter(self._query_cache))
            del self._query_cache[oldest_key]
        self._query_cache[cache_key] = embeddings.copy()

    def _get_cached_embeddings(self, queries: str | list[str]) -> np.ndarray | None:
        """Get cached query embeddings if available.

        Args:
            queries: Query string or list of query strings to look up.

        Returns:
            Cached embeddings if found, None otherwise.

        """
        cache_key = self._get_cache_key(queries)
        return self._query_cache.get(cache_key)

    def _get_cache_key(self, queries: str | list[str]) -> str:
        """Generate cache key for queries.

        Args:
            queries: Query string or list of query strings.

        Returns:
            String key for cache lookup.

        """
        if isinstance(queries, str):
            return queries[:100]
        return "|".join(sorted(queries))[:200]

    def search(
        self,
        query: str | list[str],
        top_k: int | None = None,
        min_similarity: float | None = None,
        return_scores: bool = True,
        include_metadata: bool = True,
    ) -> pd.DataFrame:
        """Search for documents similar to query.

        Args:
            query: User query string or list of query variants.
                  Each variant is embedded separately and max score is taken.
            top_k: Number of results (uses default if None).
            min_similarity: Minimum similarity threshold (uses default if None).
            return_scores: If True, includes similarity scores in output.
            include_metadata: If True, includes document metadata columns.

        Returns:
            DataFrame with matching documents, ranked by similarity.
            Columns: document_id, body_analysed, *metadata_columns,
                    + semantic_score (if return_scores=True).

        """
        if top_k is None:
            top_k = self.default_top_k

        if min_similarity is None:
            min_similarity = self.min_similarity

        # Get indexed documents
        embeddings, metadata_df, _index_metadata = self.indexer.get_index()

        if embeddings.shape[0] == 0:
            logger.warning("Index contains no documents")
            return pd.DataFrame()

        # Cache and retrieve query embeddings using LRU cache
        cached_emb = self._get_cached_embeddings(query)
        if cached_emb is not None:
            query_embeddings = cached_emb
        else:
            query_embeddings = self.indexer.model_loader.encode_queries(query)
            self._cache_query_embeddings(query, query_embeddings)

        # Compute cosine similarity using pre-computed normalized document embeddings (if available)
        if self.indexer._normalized_embeddings is not None:
            normalized_docs = self.indexer._normalized_embeddings
        else:
            # Fallback: compute normalization if not cached
            doc_norms = np.linalg.norm(embeddings, axis=1, keepdims=True)
            doc_norms[doc_norms == 0] = 1.0
            normalized_docs = embeddings / doc_norms

        # Compute query normalization (smaller computation since queries are few)
        query_norms = np.linalg.norm(
            query_embeddings,
            axis=1,
            keepdims=True,
        )
        query_norms[query_norms == 0] = 1.0
        normalized_query = query_embeddings / query_norms

        # Use FAISS for ANN search if available and normalized embeddings exist
        if _FAISS_AVAILABLE and self.indexer._faiss_index is not None:
            D, indices = self.indexer._faiss_index.search(
                np.ascontiguousarray(normalized_query.astype(np.float32)),
                top_k,
            )

            # Map FAISS indices back to doc indices using stored mapping
            results_list = []
            for query_idx in range(normalized_query.shape[0]):
                for i, faiss_doc_idx in enumerate(indices[query_idx]):
                    if 0 <= faiss_doc_idx < len(self.indexer._faiss_doc_indices):
                        actual_idx = self.indexer._faiss_doc_indices[faiss_doc_idx]
                        if actual_idx < len(metadata_df):
                            row = metadata_df.iloc[actual_idx].copy()
                            if return_scores:
                                row["semantic_score"] = float(D[query_idx][i])
                            results_list.append(row)

            results_df = pd.DataFrame(results_list)

            if not results_df.empty and "semantic_score" in results_df.columns:
                results_df = results_df.sort_values(
                    "semantic_score",
                    ascending=False,
                ).head(top_k)
        else:
            # Compute similarity matrix: (n_queries, n_docs)
            similarities = np.dot(normalized_query, normalized_docs.T)

            # Take maximum similarity across query variants for each document
            max_similarities = similarities.max(axis=0)

            # Create results dataframe
            results_df = metadata_df.copy()

            if return_scores:
                results_df["semantic_score"] = max_similarities

            # Filter by minimum similarity
            if min_similarity > 0:
                mask = max_similarities >= min_similarity
                results_df = results_df[mask]

                if return_scores:
                    filtered_sims = max_similarities[mask]
                    results_df["semantic_score"] = filtered_sims

            # Sort by similarity (descending)
            if "semantic_score" in results_df.columns:
                results_df = results_df.sort_values(
                    "semantic_score",
                    ascending=False,
                )

            # Limit to top_k
            results_df = results_df.head(top_k)

        logger.info(
            f"Query '{query[:50]}...' returned {len(results_df):,} results "
            f"(top_k={top_k})",
        )

        return results_df

    def search_by_document_type(
        self,
        document_type: str,
        top_k: int = 10,
        examples_per_type: int = 3,
    ) -> pd.DataFrame:
        """Search for documents of a specific type using descriptor.

        Args:
            document_type: Natural language description of desired document type.
                          Example: "MDT notes", "Radiology report", "Discharge summary"
            top_k: Number of results to return.
            examples_per_type: How many training examples to use as reference (internal).

        Returns:
            DataFrame with matching documents.

        """
        # Use the document type description as query
        return self.search(
            query=document_type,
            top_k=top_k,
        )

    def find_similar_documents(
        self,
        doc_ids: int | list[int],
        top_k: int = 10,
        exclude_query_docs: bool = True,
    ) -> pd.DataFrame:
        """Find documents similar to given document(s).

        Args:
            doc_ids: Document ID or list of IDs to findsimilar documents for.
            top_k: Number of similar documents to return per query document.
            exclude_query_docs: If True, removes query documents from results.

        Returns:
            DataFrame with similar documents and similarity scores.

        """
        embeddings, metadata_df, _ = self.indexer.get_index()

        if isinstance(doc_ids, int):
            doc_ids = [doc_ids]

        # Get indices for document IDs
        indices = [
            i for i, row_id in enumerate(metadata_df["__doc_id__"]) if row_id in doc_ids
        ]

        if len(indices) == 0:
            return pd.DataFrame()

        # Compute mean of query embeddings
        query_embeddings = embeddings[indices]
        avg_embedding = query_embeddings.mean(axis=0)

        # Compute similarity to all documents using pre-computed normalized embeddings (if available)
        if self.indexer._normalized_embeddings is not None:
            normalized_docs = self.indexer._normalized_embeddings
        else:
            # Fallback: compute normalization if not cached
            doc_norms = np.linalg.norm(embeddings, axis=1, keepdims=True)
            doc_norms[doc_norms == 0] = 1.0
            normalized_docs = embeddings / doc_norms

        query_norm = avg_embedding / (np.linalg.norm(avg_embedding) + 1e-8)

        similarities = np.dot(normalized_docs, query_norm)

        # Create results dataframe
        results_df = metadata_df.copy()
        results_df["similarity"] = similarities

        if exclude_query_docs:
            query_id_set = set(doc_ids)
            mask = ~results_df["__doc_id__"].isin(query_id_set)
            results_df = results_df[mask]

        # Sort and limit
        return results_df.sort_values("similarity", ascending=False).head(top_k)

    def get_index_metadata(self) -> dict[str, str]:
        """Get metadata about the indexed collection.

        Returns:
            Dictionary with index statistics and model information.

        """
        _, _, index_metadata = self.indexer.get_index()

        return {
            **index_metadata,
            "total_documents": len(
                getattr(self.indexer, "_documents_df", pd.DataFrame()),
            ),
            "embedding_dimension": str(self.indexer.model_loader.embedding_dimension),
        }

    def get_retrieval_stats(
        self,
        query: str,
        results_df: pd.DataFrame,
    ) -> dict[str, float]:
        """Compute retrieval statistics for a query-result pair.

        Args:
            query: User query string.
            results_df: Results DataFrame from search().

        Returns:
            Dictionary with precision, recall-like metrics and score distribution.

        """
        scores = (
            results_df["semantic_score"].values
            if "semantic_score" in results_df.columns
            else np.array([])
        )

        return {
            "num_results": len(results_df),
            "mean_similarity": float(scores.mean()) if len(scores) > 0 else 0.0,
            "max_similarity": float(scores.max()) if len(scores) > 0 else 0.0,
            "min_similarity": float(scores.min()) if len(scores) > 0 else 0.0,
        }


def retrieve_similar_documents(
    query: str,
    indexer: DocumentIndexer,
    top_k: int = 10,
) -> pd.DataFrame:
    """Convenience function for semantic document retrieval.

    Args:
        query: User's natural language query.
        indexer: Pre-indexed DocumentIndexer instance.
        top_k: Number of results to return.

    Returns:
        DataFrame with matching documents and similarity scores.

    """
    retriever = SemanticRetriever(indexer, default_top_k=top_k)
    return retriever.search(query, top_k=top_k)


def retrieve_by_document_type(
    document_type_description: str,
    indexer: DocumentIndexer,
    top_k: int = 10,
) -> pd.DataFrame:
    """Retrieve documents matching a document type description.

    This is useful when users know the type of document they want
    but not specific keywords. Example: "MDT notes" or
    "Discharge summary".

    Args:
        document_type_description: Description of desired document type.
        indexer: Pre-indexed DocumentIndexer instance.
        top_k: Number of results to return.

    Returns:
        DataFrame with matching documents.

    """
    retriever = SemanticRetriever(indexer, default_top_k=top_k)
    return retriever.search_by_document_type(
        document_type_description,
        top_k=top_k,
    )
