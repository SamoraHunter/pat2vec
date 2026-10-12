"""Hybrid ranking combining multiple search signals with RRF and weighted fusion."""

import numpy as np
import pandas as pd


class HybridRanking:
    """Combine keyword, semantic, and concept scores into unified hybrid score.

    Supports two scoring modes:
    1. Reciprocal Rank Fusion (RRF) - ranking-based, no normalization needed
    2. Weighted fusion - normalized scores with configurable weights

    RRF is the default as it handles missing signals gracefully.
    """

    def __init__(
        self,
        method: str = "rrf",
        rrf_k: int = 60,
        weights: dict[str, float] | None = None,
    ):
        """Initialize hybrid ranker.

        Args:
            method: Scoring method - 'rrf' (default) or 'weighted'.
            rrf_k: RRF constant for diminishing returns (higher = smoother ranking).
            weights: For weighted method, dict like {'keyword': 0.35, 'semantic': 0.4}.
                    Defaults to equal weights if None.

        """
        self.method = method
        self.rrf_k = rrf_k

        default_weights = {
            "keyword": 0.33,
            "semantic": 0.33,
            "concept": 0.34,
        }

        if weights is not None:
            default_weights.update(weights)

        self.weights = default_weights

    def rank(
        self,
        results_df: pd.DataFrame,
        score_columns: list[str] | None = None,
    ) -> pd.DataFrame:
        """Apply hybrid ranking to search results.

        Args:
            results_df: DataFrame with individual method scores (keyword_score,
                       semantic_score, concept_score columns).
            score_columns: List of score column names to combine. If None,
                          uses all '_score' columns except 'concept_scores'.

        Returns:
            DataFrame with added 'hybrid_score' and 'hybrid_rank' columns.

        """
        scored_df = results_df.copy()

        if score_columns is None:
            score_columns = [
                col
                for col in scored_df.columns
                if "_score" in col and col != "concept_scores"
            ]

        missing_cols = [col for col in score_columns if col not in scored_df.columns]
        if missing_cols:
            for col in missing_cols:
                scored_df[col] = 0.0

        if self.method == "rrf":
            hybrid_scores = self._rrf_rank(scored_df, score_columns)
            scored_df["hybrid_score"] = hybrid_scores
        else:
            normalized_scores = self._normalize_scores(scored_df, score_columns)

            weighted_sum = np.zeros(len(scored_df))
            for col in score_columns:
                weight = self.weights.get(col, 0.0)
                weighted_sum += weight * normalized_scores[col].fillna(0).values

            scored_df["hybrid_score"] = weighted_sum

        scored_df = scored_df.sort_values("hybrid_score", ascending=False)
        scored_df["hybrid_rank"] = range(1, len(scored_df) + 1)

        return scored_df

    def _rrf_rank(
        self,
        df: pd.DataFrame,
        score_columns: list[str],
    ) -> np.ndarray:
        """Compute Reciprocal Rank Fusion scores.

        RRF formula: score = sum(1 / (k + rank_i)) for each method i
        where k is a constant preventing division by zero.

        Higher combined score = better ranking.
        """
        n_docs = len(df)
        rrf_scores = np.zeros(n_docs)

        k = self.rrf_k

        for col in score_columns:
            col_scores = df[col].values

            if np.all(col_scores == 0):
                continue

            ranks = self._get_ranks_from_scores(col_scores)

            rrf_scores += 1.0 / (k + ranks)

        return rrf_scores

    def _normalize_scores(
        self,
        df: pd.DataFrame,
        score_columns: list[str],
    ) -> pd.DataFrame:
        """Normalize each score column to [0, 1] range."""
        normalized = df.copy()

        for col in score_columns:
            scores = df[col].values

            if np.all(scores == 0):
                normalized[col] = 0.0
            else:
                max_score = np.nanmax(np.abs(scores))
                if max_score > 0:
                    normalized[col] = scores / max_score
                else:
                    normalized[col] = scores

        return normalized

    def _get_ranks_from_scores(
        self,
        scores: np.ndarray,
    ) -> np.ndarray:
        """Convert scores to ranks (1-indexed, best=1)."""
        sorted_indices = np.argsort(scores)[::-1]

        ranks = np.empty_like(sorted_indices)
        ranks[sorted_indices] = np.arange(1, len(scores) + 1)

        return ranks.astype(float)


class ReciprocalRankFusion:
    """Standalone RRF implementation for advanced use cases."""

    def __init__(self, k: int = 60):
        """Initialize RRF with parameter k.

        Args:
            k: Constant for diminishing returns. Higher k makes ranking smoother.
               Typical values: 30-100. Lower k = more aggressive rank fusion.

        """
        self.k = k

    def fuse(
        self,
        *rankings: pd.DataFrame | dict[str, float] | list[float],
    ) -> np.ndarray:
        """Fuse multiple rankings using RRF.

        Accepts multiple input formats:
            - DataFrames with 'hybrid_score' or appropriate score columns
            - Dicts mapping document IDs to scores
            - Lists of raw scores

        Args:
            *rankings: Variable number of ranking inputs.

        Returns:
            Array of fused RRF scores (higher = better).

        """
        all_scores = []

        for rank in rankings:
            if isinstance(rank, pd.DataFrame):
                score_col = next(
                    (c for c in rank.columns if "_score" in c or "score" in c),
                    None,
                )
                scores = rank[score_col].values if score_col else np.ones(len(rank))
            elif isinstance(rank, dict):
                scores = np.array(list(rank.values()))
            elif isinstance(rank, (list, np.ndarray)):
                scores = np.array(rank)
            else:
                scores = np.ones(1)

            all_scores.append(scores.astype(float))

        n_docs = max(len(s) for s in all_scores) if all_scores else 0

        fused = np.zeros(n_docs)

        for scores in all_scores:
            ranks = self._get_ranks(scores)
            fused += 1.0 / (self.k + ranks)

        return fused

    def _get_ranks(self, scores: np.ndarray) -> np.ndarray:
        """Get 1-indexed ranks from scores."""
        sorted_indices = np.argsort(scores)[::-1]
        ranks = np.empty(len(scores), dtype=float)
        ranks[sorted_indices] = np.arange(1, len(scores) + 1)
        return ranks


def hybrid_search_fusion(
    *results_dfs: pd.DataFrame,
    method: str = "rrf",
    weights: dict[str, float] | None = None,
) -> pd.DataFrame:
    """Convenience function for merging and ranking multiple search results.

    Args:
        *results_dfs: Multiple search result DataFrames to fuse.
        method: 'rrf' (default) or 'weighted'.
        weights: For weighted method, dict of column->weight.

    Returns:
        Fused DataFrame with hybrid_score and hybrid_rank columns.

    """
    if not results_dfs:
        return pd.DataFrame()

    fused_df = results_dfs[0].copy()

    score_cols_to_add = []
    for df in results_dfs[1:]:
        for col in df.columns:
            if "_score" in col and col not in fused_df.columns:
                score_cols_to_add.append((col, df[col]))

    for col_name, col_data in score_cols_to_add:
        fused_df[col_name] = col_data

    ranker = HybridRanking(method=method, weights=weights)
    return ranker.rank(fused_df)
