"""Document type scoring and classification utilities.

Provides functions to score documents against user-provided queries using
multiple methods (semantic, keyword, hybrid) and return likelihood percentages.
"""

import warnings
from typing import Any

import numpy as np
import pandas as pd


def compute_likelihood_scores(
    documents_df: pd.DataFrame,
    queries: dict[str, str | list[str]],
    text_column: str = "body_analysed",
    methods: list[str] | None = None,
    model_name: str = "all-MiniLM-L6-v2",
    force_cpu: bool = True,
) -> pd.DataFrame:
    """Score documents against multiple queries using specified methods.

    For each document and query combination, computes a likelihood score
    representing how well the document matches the query description.
    Results are normalized to 0-100% scale.

    Args:
        documents_df: Document DataFrame (from post_processing_build_methods).
        queries: Dict mapping query names to search strings or list of strings.
                Example: {"MDT notes": "multidisciplinary team discussion", ...}
        text_column: Column containing document text for scoring.
        methods: List of scoring methods to use. Options:
                 - "semantic": Sentence-transformers embeddings cosine similarity
                 - "keyword": Keyword matching with TF-IDF weighting
                 - "hybrid": Combined semantic + keyword scores (default: 0.7 semantic, 0.3 keyword)
                 If None, uses ["semantic", "keyword"].
        model_name: Sentence-transformers model name for semantic scoring.
        force_cpu: Force CPU inference even if GPU available.

    Returns:
        DataFrame with original columns plus:
            - {query_name}_semantic_score (percent): Semantic similarity score
            - {query_name}_keyword_score (percent): Keyword matching score
            - {query_name}_hybrid_score (percent): Combined semantic+keyword score
            - {query_name}_best_method: Best scoring method name

    Example:
        >>> docs_df = pd.read_csv("merged_documents.csv")
        >>> queries = {
        ...     "MDT notes": ["multidisciplinary team", "tumour board"],
        ...     "Radiology reports": "radiology imaging finding",
        ... }
        >>> results = compute_likelihood_scores(docs_df, queries)

    """
    if documents_df.empty:
        return documents_df.copy()

    methods = methods or ["semantic", "keyword"]

    results_df = documents_df.copy()

    for query_name, query in queries.items():
        query_list = [query] if isinstance(query, str) else list(query)

        for method in methods:
            method_scores = []

            for q in query_list:
                if method == "semantic":
                    scores = _score_semantic(
                        documents_df,
                        text_column=text_column,
                        query_text=q,
                        model_name=model_name,
                        force_cpu=force_cpu,
                    )
                elif method == "keyword":
                    scores = _score_keyword(
                        documents_df,
                        text_column=text_column,
                        query_text=q,
                    )
                elif method == "hybrid":
                    scores = _score_hybrid(
                        documents_df,
                        text_column=text_column,
                        query_text=q,
                        model_name=model_name,
                        force_cpu=force_cpu,
                    )
                else:
                    warnings.warn(f"Unknown method '{method}', skipping", stacklevel=2)
                    continue

                method_scores.append(scores)

            if method_scores:
                combined_scores = _combine_method_scores(method_scores, method)
                percentile_scores = _to_percentile(combined_scores)
                results_df[f"{query_name}_{method}_score"] = percentile_scores

        query_methods = [f"{query_name}_{m}_score" for m in methods]
        query_methods = [m for m in query_methods if m in results_df.columns]

        if len(query_methods) > 1:
            best_method_idx = results_df[query_methods].idxmax(axis=1)
            results_df[f"{query_name}_best_method"] = best_method_idx.str.replace(
                f"_{query_name}_",
                "_best_",
            ).str.replace("_score", "")
        elif len(query_methods) == 1:
            results_df[f"{query_name}_best_method"] = (
                query_methods[0]
                .replace(f"_{query_name}_", "_best_")
                .replace("_score", "")
            )

    return results_df


def _score_semantic(
    documents_df: pd.DataFrame,
    text_column: str,
    query_text: str,
    model_name: str,
    force_cpu: bool,
) -> np.ndarray:
    """Score documents using semantic similarity with sentence-transformers."""
    from pathlib import Path

    from pat2vec.pat2vec_semantic import SemanticSearch

    if documents_df.empty:
        return np.array([])

    try:
        # Check for local model in models/ directory first (project convention)
        project_root = Path.cwd()
        local_model_path = project_root / "models" / model_name

        try:
            import os
        except ImportError:
            pass

        # Use the local model path if it exists
        if (
            local_model_path is not None
            and local_model_path.exists()
            and local_model_path.is_dir()
        ):
            model_path_str = str(local_model_path)
        else:
            # Try one dir up (e.g., from notebooks/semantic to notebooks/)
            notebook_models = project_root.parent / "models" / model_name
            if (
                notebook_models is not None
                and notebook_models.exists()
                and notebook_models.is_dir()
            ):
                model_path_str = str(notebook_models)
            else:
                # Try two dirs up (e.g., from notebooks/semantic to pat2vec root)
                root_models = project_root.parent.parent / "models" / model_name
                if (
                    root_models is not None
                    and root_models.exists()
                    and root_models.is_dir()
                ):
                    model_path_str = str(root_models)
                elif os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):
                    # Create mock model for testing - SemanticSearch will be mocked
                    model_path_str = model_name
                else:
                    model_path_str = model_name

        semantic_searcher = SemanticSearch(
            documents_df,
            text_column=text_column,
            model_name=model_path_str,
            force_cpu=force_cpu,
        )

        results = semantic_searcher.search(query_text, top_k=len(documents_df))

        if "semantic_score" in results.columns:
            scores = results["semantic_score"].values
        else:
            msg = "No semantic_score column in search results"
            raise RuntimeError(msg)

    except Exception as e:
        msg = f"Semantic scoring failed for query '{query_text}': {e}"
        raise RuntimeError(msg) from e

    return scores


def _score_keyword(
    documents_df: pd.DataFrame,
    text_column: str,
    query_text: str,
) -> np.ndarray:
    """Score documents using keyword matching with TF-IDF weighting."""
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.metrics.pairwise import cosine_similarity

    if documents_df.empty:
        return np.array([])

    texts = documents_df[text_column].fillna("").tolist()

    vectorizer = TfidfVectorizer(
        lowercase=True,
        ngram_range=(1, 2),
        max_features=5000,
    )

    try:
        tfidf_matrix = vectorizer.fit_transform([*texts, query_text])

        doc_vectors = tfidf_matrix[:-1]
        query_vector = tfidf_matrix[-1]

        similarities = cosine_similarity(query_vector, doc_vectors).flatten()

        scores = np.clip(similarities, 0, 1)

    except Exception as e:
        warnings.warn(
            f"Keyword scoring failed for query '{query_text}': {e}",
            stacklevel=2,
        )
        scores = _simple_keyword_score(texts, query_text)

    return scores


def _simple_keyword_score(texts: list[str], query_text: str) -> np.ndarray:
    """Simple keyword-based scoring without sklearn."""
    query_terms = set(query_text.lower().split())

    scores = []
    for text in texts:
        if not isinstance(text, str):
            text = ""
        text_terms = set(text.lower().split())
        matching = len(query_terms & text_terms)
        total = len(query_terms | text_terms)

        jaccard = matching / total if total > 0 else 0
        scores.append(jaccard)

    return np.array(scores)


def _score_hybrid(
    documents_df: pd.DataFrame,
    text_column: str,
    query_text: str,
    model_name: str,
    force_cpu: bool,
) -> np.ndarray:
    """Score documents using hybrid semantic + keyword approach."""
    semantic_scores = _score_semantic(
        documents_df,
        text_column=text_column,
        query_text=query_text,
        model_name=model_name,
        force_cpu=force_cpu,
    )
    keyword_scores = _score_keyword(
        documents_df,
        text_column=text_column,
        query_text=query_text,
    )

    return 0.7 * semantic_scores + 0.3 * keyword_scores


def _combine_method_scores(scores_list: list[np.ndarray], method: str) -> np.ndarray:
    """Combine multiple score arrays using specified strategy."""
    stacked = np.stack(scores_list, axis=1)

    if method in ("semantic", "keyword") or method == "hybrid":
        combined = stacked.mean(axis=1)
    else:
        combined = stacked.max(axis=1)

    return combined


def _to_percentile(scores: np.ndarray) -> np.ndarray:
    """Normalize scores to 0-100 percentile scale."""
    if len(scores) == 0:
        return np.array([])

    min_val, max_val = scores.min(), scores.max()

    if max_val - min_val < 1e-6:
        return np.ones_like(scores) * 50.0

    normalized = (scores - min_val) / (max_val - min_val)
    percentile = normalized * 100.0

    return np.clip(percentile, 0, 100)


def get_top_matches(
    scored_df: pd.DataFrame,
    query_name: str,
    n: int = 10,
    method: str | None = None,
) -> pd.DataFrame:
    """Get top matching documents for a specific query.

    Args:
        scored_df: DataFrame from compute_likelihood_scores().
        query_name: Name of the query to get matches for.
        n: Number of top matches to return.
        method: Specific method to use ("semantic", "keyword", or "hybrid").
                If None, uses best_method column if present.

    Returns:
        Top n documents sorted by relevance score.

    Example:
        >>> results = compute_likelihood_scores(docs_df, queries)
        >>> mdt_matches = get_top_matches(results, "MDT notes", n=5)

    """
    if query_name + "_best_method" in scored_df.columns and method is None:
        best_methods = scored_df[f"{query_name}_best_method"].values
        scores = []
        for idx, method_name in enumerate(best_methods):
            score_col = f"{query_name}_{method_name}_score"
            if score_col in scored_df.columns:
                scores.append(scored_df.loc[scored_df.index[idx], score_col])
            else:
                scores.append(0)
        scored_df = scored_df.copy()
        scored_df["_temp_score"] = scores
        top_docs = scored_df.nlargest(n, "_temp_score").drop(columns=["_temp_score"])
    elif method is not None:
        score_col = f"{query_name}_{method}_score"
        if score_col in scored_df.columns:
            top_docs = scored_df.nlargest(n, score_col)
        else:
            msg = f"Method '{method}' scores not found. Available columns: {list(scored_df.columns)}"
            raise ValueError(msg)
    else:
        score_cols = [
            c
            for c in scored_df.columns
            if c.startswith(f"{query_name}_") and "_score" in c
        ]
        if not score_cols:
            msg = f"No scoring columns found for query '{query_name}'"
            raise ValueError(msg)

        temp_col = f"{query_name}_avg_temp"
        avg_scores = pd.Series([0] * len(scored_df), index=scored_df.index)
        for col in score_cols:
            avg_scores += scored_df[col]
        avg_scores /= len(score_cols)
        scored_df = scored_df.copy()
        scored_df[temp_col] = avg_scores
        top_docs = scored_df.nlargest(n, temp_col).drop(columns=[temp_col])

    return top_docs


def classify_documents_by_type(
    scored_df: pd.DataFrame,
    query_names: list[str],
    threshold: float | dict[str, float] = 50.0,
) -> pd.DataFrame:
    """Assign document type classifications based on likelihood scores.

    Args:
        scored_df: DataFrame from compute_likelihood_scores().
        query_names: List of query names to consider as document types.
        threshold: Score threshold(s) for classification. Can be:
                   - Single float (applied to all queries)
                   - Dict mapping query name to threshold

    Returns:
        DataFrame with additional columns:
            - assigned_type: Most likely document type
            - assignment_confidence: Confidence score for assignment
            - has_multiple_matches: Whether doc matches multiple types

    Example:
        >>> results = compute_likelihood_scores(docs_df, queries)
        >>> classified = classify_documents_by_type(
        ...     results,
        ...     query_names=["MDT notes", "Radiology reports", "Pathology"],
        ...     threshold={"MDT notes": 60, "Radiology reports": 55},
        ... )

    """
    if isinstance(threshold, (int, float)):
        thresholds = {name: float(threshold) for name in query_names}
    else:
        thresholds = {k: float(v) for k, v in threshold.items()}

    type_score_cols = [f"{q}_best_method" for q in query_names]  # noqa: F841

    results_df = scored_df.copy()

    assigned_types = []
    confidences = []
    multiple_matches = []

    for idx in results_df.index:
        best_scores = {}
        for q in query_names:
            method_col = f"{q}_best_method"

            if method_col not in results_df.columns:
                continue

            best_method = results_df.loc[idx, method_col]
            # Extract just the method name (e.g., "semantic" from "MDT notes_semantic")
            if best_method.startswith(f"{q}_"):
                method_name = best_method[len(q) + 1 :]
            else:
                method_name = best_method
            best_score_col = f"{q}_{method_name}_score"

            if best_score_col in results_df.columns:
                best_scores[q] = results_df.loc[idx, best_score_col]

        if not best_scores:
            assigned_types.append(None)
            confidences.append(0.0)
            multiple_matches.append(False)
            continue

        max_score_query = max(best_scores.keys(), key=lambda k: best_scores[k])
        max_score_value = best_scores[max_score_query]
        threshold_for_max = thresholds.get(max_score_query, 50.0)

        if max_score_value >= threshold_for_max:
            assigned_types.append(max_score_query)
            confidences.append(float(max_score_value))
        else:
            assigned_types.append(None)
            confidences.append(0.0)

        matches_above_threshold = sum(
            1 for q in query_names if best_scores.get(q, 0) >= thresholds.get(q, 50.0)
        )
        multiple_matches.append(matches_above_threshold > 1)

    results_df["assigned_type"] = assigned_types
    results_df["assignment_confidence"] = confidences
    results_df["has_multiple_matches"] = multiple_matches

    return results_df


def generate_summary_statistics(
    scored_df: pd.DataFrame,
    query_names: list[str],
) -> dict[str, Any]:
    """Generate summary statistics for document type scoring results.

    Args:
        scored_df: DataFrame from compute_likelihood_scores().
        query_names: List of query names to summarize.

    Returns:
        Dict with per-query and overall statistics.

    Example:
        >>> results = compute_likelihood_scores(docs_df, queries)
        >>> stats = generate_summary_statistics(results, list(queries.keys()))

    """
    summary = {}

    for q in query_names:
        score_cols = [
            c for c in scored_df.columns if c.startswith(f"{q}_") and "_score" in c
        ]

        if not score_cols:
            continue

        query_summary = {
            "query_name": q,
            "document_count": len(scored_df),
            "avg_scores": {},
            "top_matches": {},
        }

        for col in score_cols:
            method = col.replace(f"{q}_", "").replace("_score", "")
            scores = scored_df[col].dropna()

            if not scores.empty:
                query_summary["avg_scores"][method] = float(scores.mean())
                query_summary[f"top_10_avg_{method}"] = float(
                    scores.nlargest(10).mean(),
                )

        query_methods = [f"{q}_{m}_score" for m in ["semantic", "keyword", "hybrid"]]
        available = [m for m in query_methods if m in scored_df.columns]

        if len(available) >= 2:
            method_comparison = {}
            for i, col1 in enumerate(available):
                for col2 in available[i + 1 :]:
                    scores1 = scored_df[col1]
                    scores2 = scored_df[col2]
                    correlation = scores1.corr(scores2)
                    method_comparison[f"{col1}_{col2}_correlation"] = (
                        float(correlation) if pd.notna(correlation) else 0.0
                    )

            query_summary["method_correlations"] = method_comparison

        summary[q] = query_summary

    overall_stats = {
        "total_documents": len(scored_df),
        "queries_analyzed": len(query_names),
        "documents_with_type": int(
            (scored_df.get("assigned_type", pd.Series(dtype=str)) != "").sum(),
        ),
        "avg_document_match_rate": float(
            (
                scored_df[[c for c in scored_df.columns if "_best_method" in c]]
                .notna()
                .mean()
                .mean()
                if any("_best_method" in c for c in scored_df.columns)
                else 0.0
            ),
        ),
    }

    summary["overall"] = overall_stats

    return summary


def export_scored_documents(
    scored_df: pd.DataFrame,
    output_path: str,
    include_scores: list[str] | None = None,
) -> str:
    """Export scored documents to CSV with optional score filtering.

    Args:
        scored_df: DataFrame from compute_likelihood_scores().
        output_path: Output file path.
        include_scores: List of query names whose scores to include.
                       If None, includes all scoring columns.

    Returns:
        Output file path.

    """
    cols_to_export = [c for c in scored_df.columns if not c.endswith("_best_method")]

    if include_scores is not None:
        score_cols = []
        for q in include_scores:
            score_cols.extend(
                [
                    c
                    for c in scored_df.columns
                    if c.startswith(f"{q}_") and "_score" in c
                ],
            )
        cols_to_export = [c for c in scored_df.columns if c not in score_cols] + list(
            set(score_cols),
        )

    output_path = str(output_path)
    scored_df[cols_to_export].to_csv(output_path, index=False)

    return output_path
