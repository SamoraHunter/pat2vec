"""pat2vec search module - hybrid document search with keyword, semantic, and MEDCAT concept filtering."""

from typing import Any

__version__ = "0.1.0"

from pat2vec.pat2vec_chunk_retrieval.chunk_retrieval import ChunkRetriever
from pat2vec.pat2vec_clustering.clustering import cluster_documents, explain_clusters
from pat2vec.pat2vec_patients import aggregate_patients_with_hits
from pat2vec.pat2vec_semantic import (
    ConceptIndex,
    DocumentSimilarity,
    HybridRanking,
    HybridSearch,
    LocalKeywordSearch,
    PandasFilterAccessor,
    ReciprocalRankFusion,
    SemanticSearch,
)

__all__ = [
    "ChunkRetriever",
    "ConceptIndex",
    "DocumentSimilarity",
    "HybridRanking",
    "HybridSearch",
    "LocalKeywordSearch",
    "PandasFilterAccessor",
    "ReciprocalRankFusion",
    "SemanticSearch",
    "aggregate_patients_with_hits",
    "cluster_documents",
    "explain_clusters",
    "register_pandas_filters",
]


def _register_pandas_accessor() -> None:
    """Register pandas DataFrame accessor for natural search syntax."""
    import pandas as pd

    @pd.api.extensions.register_dataframe_accessor("psearch")
    class PandasSearchAccessor:
        """Pandas DataFrame accessor for pat2vec search operations.

        Usage:
            docs_df.psearch.semantic("cardiovascular disease", threshold=0.65)
            docs_df.psearch.concepts(["diabetes", "hypertension"])
            docs_df.psearch.similar(42, top_k=10)
            docs_df.psearch.aggregate_hits(score_threshold=0.5)
        """

        def __init__(self, pandas_obj):
            self._obj = pandas_obj
            self._semantic_search: Any | None = None

        def semantic(
            self,
            query: str,
            threshold: float | None = None,
            top_k: int | None = None,
        ):
            """Semantic search on document embeddings."""
            if self._semantic_search is None:
                self._semantic_search = SemanticSearch(self._obj)

            results = self._semantic_search.search(query, top_k=top_k or 100)

            if threshold is not None:
                results = results[results["semantic_score"] >= threshold]

            return results

        def concepts(
            self,
            concept_query: str | list[str],
            config_obj: Any = None,
            **kwargs,
        ) -> pd.DataFrame:
            """Search by MEDCAT concepts."""
            if config_obj is None:
                msg = "config_obj is required for concept search"
                raise ValueError(msg)

            indexer = ConceptIndex(config_obj=config_obj)
            return indexer.search_by_concepts(concept_query, **kwargs)

        def keywords(
            self,
            query: str,
            top_k: int | None = None,
            boolean: bool = False,
        ) -> pd.DataFrame:
            """Keyword search (BM25)."""
            if "body_analysed" not in self._obj.columns:
                text_cols = [
                    c
                    for c in self._obj.columns
                    if "_analysed" in c or "content" in c.lower()
                ]
                text_col = text_cols[0] if text_cols else self._obj.columns[0]
            else:
                text_col = "body_analysed"

            searcher = LocalKeywordSearch(self._obj, text_column=text_col)

            if boolean:
                return searcher.bool_search(query, top_k=top_k or 100)
            return searcher.search(query, top_k=top_k or 100)

        def aggregate_hits(
            self,
            patients_col: str = "client_idcode",
            score_threshold: float = 0.5,
            min_docs: int = 1,
        ) -> pd.DataFrame:
            """Aggregate search results to patient level."""
            return aggregate_patients_with_hits(
                self._obj,
                patients_col=patients_col,
                score_threshold=score_threshold,
                min_docs=min_docs,
            )

        def similar(
            self,
            doc_index: int | list[int],
            top_k: int = 10,
        ) -> pd.DataFrame:
            """Find documents similar to given document(s)."""
            if self._semantic_search is None:
                self._semantic_search = SemanticSearch(self._obj)

            return self._semantic_search.find_similar_documents(
                doc_index,
                top_k=top_k,
            )

        def similar_by_seed(
            self,
            doc_indices: list[int],
            top_k_per_seed: int = 5,
        ) -> pd.DataFrame:
            """Find documents similar to seed documents (averaged embeddings)."""
            if self._semantic_search is None:
                self._semantic_search = SemanticSearch(self._obj)

            return self._semantic_search.find_similar_documents(
                doc_indices,
                top_k=top_k_per_seed,
            )

        def duplicates(
            self,
            text_column: str = "body_analysed",
            threshold: float = 0.9,
        ) -> list[dict]:
            """Detect near-duplicate document pairs."""
            from pat2vec.pat2vec_semantic import DocumentSimilarity

            sim = DocumentSimilarity()
            return sim.detect_duplicates(
                self._obj,
                text_column=text_column,
                threshold=threshold,
            )

        def similarity_matrix(
            self,
            text_column: str = "body_analysed",
            embedding_col: str = "embedding",
        ) -> pd.DataFrame:
            """Compute document similarity matrix with average similarity scores."""
            from pat2vec.pat2vec_semantic import DocumentSimilarity

            sim = DocumentSimilarity()
            result_df, _ = sim.compute_similarity_matrix(
                self._obj,
                text_column=text_column,
                embedding_col=embedding_col,
            )
            return result_df

        def hybrid_rank(
            self,
            score_columns: list[str] | None = None,
            method: str = "rrf",
            weights: dict[str, float] | None = None,
        ) -> pd.DataFrame:
            """Apply hybrid ranking to search results."""
            ranker = HybridRanking(method=method, weights=weights)
            return ranker.rank(self._obj, score_columns=score_columns)


_register_pandas_accessor()
