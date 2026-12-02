"""DataFrame extension methods for semantic filtering.

Provides pandas DataFrame accessor 'pfilter' for natural filter syntax:

    docs_df.pfilter.semantic("cardiovascular disease", threshold=0.65)
    docs_df.pfilter.concepts(["diabetes", "hypertension"])
    docs_df.pfilter.keywords(["GLP-1", "semaglutide"])
"""

from typing import Any

import pandas as pd


class PandasFilterAccessor:
    """DataFrame accessor for pat2vec filtering operations.

    Usage:
       (docs_df.pfilter.semantic("heart disease", threshold=0.7)
         .pfilter.concepts(["diabetes", "hypertension"])
         .pfilter.keywords(["statins", "beta blockers"]))
    """

    def __init__(self, pandas_obj: pd.DataFrame):
        self._obj = pandas_obj
        self._semantic_search: Any | None = None

    def semantic(
        self,
        query: str,
        threshold: float = 0.7,
        embedding_col: str = "embedding",
        model_name: str = "all-MiniLM-L6-v2",
        top_k: int | None = None,
    ) -> pd.DataFrame:
        """Filter documents by semantic similarity to query.

        Args:
            query: Search query text.
            threshold: Minimum cosine similarity (0-1).
            embedding_col: Column with pre-computed embeddings.
            model_name: Sentence-transformers model for new embedding generation.
            top_k: Optional limit results after threshold filter.

        Returns:
            Filtered DataFrame with documents meeting similarity threshold.

        """
        from .semantic_search import SemanticSearch

        if self._semantic_search is None:
            self._semantic_search = SemanticSearch(
                self._obj,
                embedding_col=embedding_col,
                model_name=model_name,
            )

        results = self._semantic_search.search(query, top_k=len(self._obj))

        mask = results["semantic_score"] >= threshold

        filtered = results[mask]

        if top_k is not None:
            filtered = filtered.head(top_k)

        return filtered

    def concepts(
        self,
        concept_query: str | list[str],
        config_obj: Any = None,
        confidence_threshold: float = 0.7,
        presence_filter: str | list[str] | None = None,
        subject_filter: str | list[str] | None = None,
        time_filter: str | list[str] | None = None,
    ) -> pd.DataFrame:
        """Filter documents containing specific MEDCAT concepts.

        Args:
            concept_query: CUI code(s) or concept name(s).
            config_obj: Pat2vec configuration object (required).
            confidence_threshold: Minimum annotation accuracy.
            presence_filter: Filter by Presence meta-annotation.
            subject_filter: Filter by Subject meta-annotation.
            time_filter: Filter by Time meta-annotation.

        Returns:
            Documents that contain at least one of the specified concepts.

        """
        if config_obj is None:
            msg = "config_obj is required for concept filtering"
            raise ValueError(msg)

        from .concept_index import ConceptIndex

        indexer = ConceptIndex(config_obj=config_obj)
        concept_results = indexer.search_by_concepts(
            concept_query=concept_query,
            patients_list=None,
            confidence_threshold=confidence_threshold,
            presence_filter=presence_filter,
            subject_filter=subject_filter,
            time_filter=time_filter,
        )

        if concept_results.empty:
            return self._obj.iloc[0:0]

        matched_doc_ids = set(concept_results["document_guid"].tolist())

        mask = self._obj["_id"].isin(matched_doc_ids)

        return self._obj[mask]

    def keywords(
        self,
        query: str,
        columns: list[str] | None = None,
        boolean: bool = False,
        top_k: int | None = None,
    ) -> pd.DataFrame:
        """Filter documents containing specified keywords.

        Args:
            query: Keyword(s) to search for. Supports AND/OR/NOT when boolean=True.
            columns: List of text columns to search. Auto-detects if None.
            boolean: Enable AND/OR/NOT logic.
            top_k: Limit results (default returns all matches).

        Returns:
            Documents matching keyword criteria.

        """
        from .keyword_search import LocalKeywordSearch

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
            results = searcher.bool_search(query, top_k=len(self._obj))
        else:
            results = searcher.search(query, top_k=len(self._obj))

        # BM25 can return negative scores; select all documents (sorted by score)
        mask = self._obj.index.isin(results.index)

        filtered = self._obj[mask].copy()
        filtered["keyword_score"] = results.loc[filtered.index, "keyword_score"].values

        if top_k is not None:
            filtered = filtered.nlargest(top_k, "keyword_score")

        return filtered

    def find_similar(
        self,
        doc_index: int | list[int],
        threshold: float = 0.6,
        top_k: int = 10,
    ) -> pd.DataFrame:
        """Find documents similar to given document(s).

        Args:
            doc_index: Single index or list of indices in the DataFrame.
            threshold: Minimum similarity (0-1).
            top_k: Number of results per seed (if list) or total.

        Returns:
            Similar documents ranked by cosine similarity.

        """
        from .semantic_search import SemanticSearch

        if self._semantic_search is None:
            self._semantic_search = SemanticSearch(self._obj)

        results = self._semantic_search.find_similar_documents(
            doc_index,
            top_k=top_k * 2,
        )

        mask = results["similarity"] >= threshold

        filtered = results[mask]

        if top_k is not None:
            filtered = filtered.head(top_k)

        return filtered


def register_pandas_filters() -> None:
    """Register pandas DataFrame accessor for natural filter syntax."""
    pd.api.extensions.register_dataframe_accessor("pfilter")(PandasFilterAccessor)


register_pandas_filters()
