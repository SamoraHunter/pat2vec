"""Unified hybrid search combining keyword, semantic, and concept searches."""

from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_semantic.concept_index import ConceptIndex

from .keyword_search import LocalKeywordSearch
from .semantic_search import SemanticSearch


class HybridSearch:
    """Combine keyword, semantic, and MEDCAT concept searches with configurable weights.

    Provides a unified interface for multi-method document search that:
    - Runs multiple search methods independently (keyword BM25, semantic embeddings, concept filtering)
    - Normalizes scores to 0-1 range
    - Combines scores with configurable method weights
    - Provides explainability for ranking decisions

    Usage:
        searcher = HybridSearch(
            documents_df,
            config_obj=config_obj,
            annotations_df=annotations_df
        )

        results = searcher.search(
            query="diabetes GLP-1 receptor agonist",
            methods=["keyword", "semantic", "concept"],
            weights={"keyword": 0.35, "semantic": 0.40, "concept": 0.25},
            concept_query=["C0948156"]
        )
    """

    def __init__(
        self,
        documents_df: pd.DataFrame,
        config_obj: Any | None = None,
        annotations_df: pd.DataFrame | None = None,
        text_column: str = "body_analysed",
        embedding_col: str = "embedding",
        model_name: str = "all-MiniLM-L6-v2",
    ):
        """Initialize hybrid search.

        Args:
            documents_df: Document DataFrame with text content and optional embeddings.
            config_obj: Pat2vec configuration object for concept indexing (required for
                       concept search or lazy annotation loading).
            annotations_df: Optional pre-loaded annotation DataFrame. If None, will load
                          lazily from config_obj when needed.
            text_column: Column containing document text to index/search.
            embedding_col: Column name for embeddings in documents_df.
            model_name: Sentence-transformers model name for semantic search.

        """
        self.text_column = text_column
        self.documents_df = documents_df.copy()
        self.config_obj = config_obj
        self.annotations_df = annotations_df

        # Initialize individual search components
        self.keyword_search = LocalKeywordSearch(
            documents_df,
            text_column=text_column,
        )

        self.semantic_search = SemanticSearch(
            documents_df,
            text_column=text_column,
            embedding_col=embedding_col,
            model_name=model_name,
        )

        self.concept_index = ConceptIndex(config_obj=config_obj)

    def search(
        self,
        query: str,
        methods: list[str] | None = None,
        weights: dict[str, float] | None = None,
        top_k: int = 100,
        concept_query: str | list[str] | None = None,
        confidence_threshold: float = 0.7,
    ) -> pd.DataFrame:
        """Search documents using multiple methods with weighted fusion.

        Args:
            query: Text query for keyword and semantic search methods.
            methods: List of search methods to use. Options: "keyword", "semantic",
                    "concept". Defaults to all three.
            weights: Optional dict overriding default weights. If None, uses:
                   {"keyword": 0.35, "semantic": 0.40, "concept": 0.25}
            top_k: Number of results to return after combining scores.
            concept_query: CUI or concept name(s) for concept-based filtering.
                          Required if "concept" is in methods.
            confidence_threshold: Minimum annotation confidence (0-1).

        Returns:
            DataFrame with score columns from each method plus combined 'hybrid_score'.

        """
        if methods is None:
            methods = ["keyword", "semantic", "concept"]

        default_weights = {
            "keyword": 0.35,
            "semantic": 0.40,
            "concept": 0.25,
        }

        if weights is not None:
            default_weights.update(weights)

        results_df = self.documents_df.copy()

        scores_to_normalize: dict[str, list] = {method: [] for method in methods}

        # Run keyword search and add score to results_df if included
        if "keyword" in methods:
            kw_results = self.keyword_search.search(query, top_k=len(self.documents_df))
            kw_scores_dict = dict(
                zip(
                    kw_results.index,
                    kw_results["keyword_score"].tolist(),
                    strict=False,
                ),
            )
            scores_to_normalize["keyword"] = [
                kw_scores_dict.get(idx, 0.0) for idx in results_df.index
            ]
            results_df["keyword_score"] = scores_to_normalize["keyword"]

        # Run semantic search and add score to results_df if included
        if "semantic" in methods:
            sem_results = self.semantic_search.search(
                query,
                top_k=len(self.documents_df),
            )
            sem_scores_dict = dict(
                zip(
                    sem_results.index,
                    sem_results["semantic_score"].tolist(),
                    strict=False,
                ),
            )
            scores_to_normalize["semantic"] = [
                sem_scores_dict.get(idx, 0.0) for idx in results_df.index
            ]
            results_df["semantic_score"] = scores_to_normalize["semantic"]

        # Run concept search and add score to results_df if included
        if "concept" in methods:
            if concept_query is None:
                msg = (
                    "concept_query is required when using 'concept' method. "
                    "Provide CUI codes (e.g., ['C0948156']) or concept names."
                )
                raise ValueError(msg)

            concept_results = self.concept_index.search_by_concepts(
                concept_query=concept_query,
                patients_list=None,
                confidence_threshold=confidence_threshold,
            )

            if not concept_results.empty:
                concept_scores_dict = dict(
                    zip(
                        concept_results["document_guid"],
                        concept_results["confidence_avg"],
                        strict=False,
                    ),
                )
                scores_to_normalize["concept"] = [
                    concept_scores_dict.get(idx, 0.0) for idx in results_df.index
                ]
                results_df["concept_scores"] = [
                    (
                        concept_results[concept_results["document_guid"] == idx][
                            "concepts_found"
                        ].tolist()
                        if idx in concept_results["document_guid"].values
                        else []
                    )
                    for idx in results_df.index
                ]
            else:
                scores_to_normalize["concept"] = [0.0] * len(results_df)

        # Normalize scores for each method
        normalized_scores: dict[str, np.ndarray] = {}

        for method in methods:
            method_scores = scores_to_normalize.get(method)

            if method_scores is None or len(method_scores) == 0:
                normalized_scores[method] = np.zeros(len(results_df))
                continue

            score_array = np.array(method_scores)
            max_score = np.nanmax(np.abs(score_array))

            if max_score > 0:
                normalized_scores[method] = score_array / max_score
            else:
                normalized_scores[method] = score_array

        # Calculate weighted hybrid score
        hybrid_score = np.zeros(len(results_df))

        for method in methods:
            weight = default_weights.get(method, 0.0)
            if method in normalized_scores:
                hybrid_score += weight * normalized_scores[method]

        results_df["hybrid_score"] = hybrid_score

        # Rank by hybrid score
        return results_df.sort_values("hybrid_score", ascending=False).head(top_k)

    def explain_result(
        self,
        result_row: pd.Series,
        query: str,
    ) -> dict:
        """Generate interpretability explanation for a search result.

        Args:
            result_row: Single row from hybrid search results DataFrame.
            query: Original search query text.

        Returns:
            Dictionary with:
                - overview: Brief summary of match
                - scores: Individual method scores (0-1)
                - weights: Weights used for combination
                - contributions: Weighted contribution per method
                - concept_matches: List of matched MEDCAT concepts (if any)

        """
        explanation = {
            "overview": {
                "text_preview": str(result_row.get(self.text_column, ""))[:200] + "...",
                "document_id": result_row.get("_id", result_row.name),
                "overall_score": float(result_row.get("hybrid_score", 0)),
                "query": query,
            },
            "scores": {},
            "weights": {
                "keyword": 0.35,
                "semantic": 0.40,
                "concept": 0.25,
            },
            "contributions": {},
        }

        for method in ["keyword", "semantic", "concept"]:
            score_col = f"{method}_score"

            if score_col in result_row:
                score_val = float(result_row[score_col])
                explanation["scores"][method] = score_val
                weight = explanation["weights"][method]
                contribution = weight * score_val
                explanation["contributions"][method] = {
                    "score": round(score_val, 4),
                    "weight": weight,
                    "contribution": round(contribution, 4),
                }

        # Extract matched concepts if available
        concept_fields = [
            "concepts_found",
            "concept_scores",
            "detected_name",
            "cui",
        ]

        for field in concept_fields:
            if field in result_row and pd.notna(result_row[field]):
                explanation["concept_matches"] = {
                    "field": field,
                    "value": (
                        result_row[field]
                        if isinstance(result_row[field], (list, dict))
                        else [str(result_row[field])]
                    ),
                }
                break

        return explanation

    def get_document_concepts(
        self,
        doc_id: str | int,
    ) -> list[dict]:
        """Get MEDCAT concepts for a specific document.

        Args:
            doc_id: Document identifier (_id or index value).

        Returns:
            List of concept dictionaries with cui, name, confidence.

        """
        if self.annotations_df is None and self.config_obj is None:
            return []

        if self.annotations_df is not None:
            doc_annots = self.annotations_df[
                self.annotations_df["document_guid"] == doc_id
            ]
        else:
            from pat2vec.util.post_processing_annotations import (
                get_annotations_by_cui,
            )

            all_annot = get_annotations_by_cui(
                all_pat_list=self.config_obj.all_patient_list,
                config_obj=self.config_obj,
                cui_list=[],
                overwrite=False,
            )
            doc_annots = all_annot[all_annot["document_guid"] == doc_id]

        concepts = []

        for _, annot in doc_annots.iterrows():
            concepts.append(
                {
                    "cui": annot.get("cui"),
                    "name": annot.get("detected_name") or annot.get("pretty_name"),
                    "score": float(annot.get("acc", 0)),
                    "context_similarity": float(annot.get("context_similarity", 0)),
                },
            )

        return concepts
