"""Weak-label rules for document type scoring.

Uses regex patterns and text cues to quickly score documents
without expensive embeddings or LLM calls.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import numpy as np

from .embed import normalize_scores_percentile

if TYPE_CHECKING:
    import pandas as pd


EXPONENTIAL_DECAY_K = 2.5


def get_description_column(df: pd.DataFrame) -> str | None:
    """Get the appropriate description column name based on available columns.

    Different data sources use different column names for document descriptions:
    - epr_docs: 'document_description'
    - Epic clinical notes/orders/imaging reports: 'document_Name'

    Args:
        df: Document DataFrame

    Returns:
        Column name if found, None otherwise

    """
    possible_cols = ["document_description", "document_Name"]

    for col in possible_cols:
        if col in df.columns:
            return col

    return None


def get_text_column(df: pd.DataFrame) -> str | None:
    """Get the appropriate text content column name based on available columns.

    Different data sources use different column names for document content:
    - mct_docs, textual_obs: 'body_analysed'
    - Epic sources: 'document_Content'

    Args:
        df: Document DataFrame

    Returns:
        Column name if found, None otherwise

    """
    possible_cols = ["body_analysed", "document_Content"]

    for col in possible_cols:
        if col in df.columns:
            return col

    return None


def extract_section_headers(text: str) -> list[str]:
    """Extract potential section headers from clinical text.

    Looks for patterns like:
    - "Outcome of MDT"
    - "Sensitivities"
    - "Microbiology Results"
    """
    if not isinstance(text, str):
        return []

    patterns = [
        r"(?i)(?:^|\n)\s*(.+?)\s*[:\-]\s*(?:\n|$)",
        r"(?i)outcome of\s+(.+?)\b",
        r"(?i)result(?:s)?\s*of\s+(.+?)\b",
        r"(?i)(?:micro|lab|radiology|patholog)\s*(?:report)?\s*(.*)",
    ]

    headers = []
    for pattern in patterns:
        matches = re.findall(pattern, text)
        headers.extend(matches)

    return [str(h).strip()[:100] for h in headers]


def score_description_patterns(
    df: pd.DataFrame,
    query_name: str,
    desc_col: str | None = None,
) -> np.ndarray:
    """Score documents based on description regex patterns.

    Automatically detects the appropriate description column based on available
    columns in the DataFrame (e.g., 'document_description', 'document_Name').

    Args:
        df: Document DataFrame
        query_name: Query name for pattern retrieval
        desc_col: Optional explicit column name override

    Returns:
        Array of scores [0, 1]

    """
    from .queries import get_standard_query

    # Auto-detect description column if not specified
    if desc_col is None:
        desc_col = get_description_column(df)

    query = get_standard_query(query_name)

    if not query or not query.description_patterns:
        return np.zeros(len(df))

    compiled_patterns = query.compile_patterns()

    scores = []
    for _, row in df.iterrows():
        desc = str(row.get(desc_col, "")) if desc_col else ""
        score = 0.0

        for pattern_re in compiled_patterns.values():
            if pattern_re.search(desc):
                score = max(score, 1.0)

        scores.append(score)

    return np.array(scores)


def score_text_cues(
    df: pd.DataFrame,
    query_name: str,
    text_col: str | None = None,
) -> np.ndarray:
    """Score documents based on text cue matches.

    Automatically detects the appropriate text column based on available
    columns in the DataFrame (e.g., 'body_analysed', 'document_Content').

    Uses coverage scoring with exponential decay to give graded scores
    that better discriminate keyword-rich documents.
    Formula: score = 1 - exp(-k * (num_matches/total_cues)) where k controls sensitivity.

    Negative cues reduce scores for documents matching unwanted patterns.

    Args:
        df: Document DataFrame
        query_name: Query name for cue retrieval
        text_col: Optional explicit column name override

    Returns:
        Array of scores [0, 1]

    """
    from .queries import get_standard_query

    # Auto-detect text column if not specified
    if text_col is None:
        text_col = get_text_column(df)

    query = get_standard_query(query_name)

    if not query or not query.text_cues:
        return np.zeros(len(df))

    cues_list = query.text_cues
    negative_cues_list = getattr(query, "negative_cues", []) or []

    k = EXPONENTIAL_DECAY_K

    scores = []
    for _, row in df.iterrows():
        text = str(row.get(text_col, "")) if text_col else ""
        text_lower = text.lower()
        match_count = 0

        for cue in cues_list:
            if cue.lower() in text_lower:
                match_count += 1

        negative_penalty = 0
        for cue in negative_cues_list:
            if cue.lower() in text_lower:
                negative_penalty += 0.25

        min_threshold_count = len(cues_list) * 0.3
        high_threshold_count = len(cues_list) * 0.7

        if match_count == 0:
            coverage_score = 0.0
        elif match_count < min_threshold_count:
            coverage_score = 1 - np.exp(-k * (match_count / len(cues_list)))
        elif match_count >= high_threshold_count:
            base_score = 1 - np.exp(-k * (match_count / len(cues_list)))
            coverage_score = float(np.clip(base_score, 0.4, 1.0))
        else:
            coverage_score = max(0, 1 - np.exp(-k * (match_count / len(cues_list))))

        coverage_score -= negative_penalty * (match_count > 0)
        scores.append(max(0.0, min(1.0, coverage_score)))

    return np.array(scores)


def compute_rule_scores(
    df: pd.DataFrame,
    query_name: str,
    text_col: str = "body_analysed",
    desc_col: str = "document_description",
    config: dict | None = None,
) -> dict[str, np.ndarray]:
    """Compute all rule-based scores for a query.

    Score methods are toggleable via config:
        - use_section_patterns: Enable section header detection
    - use_ngram_patterns: Enable n-gram pattern matching
    - use_document_type_headers: Enable document type headers
    - use_clinical_patterns: Enable clinical term patterns
    - use_temporal_density: Enable date/time density scoring
    - use_abbreviation_density: Enable medical abbreviation detection

    All methods are disabled by default for benchmarking. Enable via config.

    Returns individual scores and their combination.
    """
    config = config or {}

    # Default weights for baseline methods (keywords)
    weights = {"description_patterns": 0.2, "text_cues": 0.45}

    scores = {
        "description_patterns": score_description_patterns(
            df,
            query_name,
            desc_col=desc_col,
        ),
        "text_cues": score_text_cues(df, query_name, text_col=text_col),
    }

    # New methods - ALL DISABLED BY DEFAULT FOR BENCHMARKING
    use_section_patterns = config.get("use_section_patterns", False)
    use_ngram_patterns = config.get("use_ngram_patterns", False)
    use_document_type_headers = config.get("use_document_type_headers", False)
    use_clinical_patterns = config.get("use_clinical_patterns", False)
    use_temporal_density = config.get("use_temporal_density", False)
    use_abbreviation_density = config.get("use_abbreviation_density", False)

    if use_section_patterns:
        from .section_patterns import score_by_section_patterns

        scores["section_patterns"] = score_by_section_patterns(
            df,
            query_name,
            definition=config.get("definition", ""),
            aliases=config.get("aliases", []),
            config=config,
        )["section_score"]

    if use_ngram_patterns:
        from .ngram_patterns import score_by_ngram_patterns

        scores["ngram_patterns"] = score_by_ngram_patterns(
            df,
            query_name,
            definition=config.get("definition", ""),
            aliases=config.get("aliases", []),
            config=config,
        )["ngram_score"]

    if use_document_type_headers:
        from .document_type_patterns import score_by_document_type_headers

        scores["document_type_headers"] = score_by_document_type_headers(
            df,
            query_name,
            aliases=config.get("aliases", []),
        )["doctype_header_score"]

    if use_clinical_patterns:
        from .textual_patterns import score_by_clinical_patterns

        scores["clinical_patterns"] = score_by_clinical_patterns(
            df,
            query_name,
            definition=config.get("definition", ""),
        )["clinical_pattern_score"]

    if use_temporal_density:
        from .textual_patterns import score_by_temporal_density

        scores["temporal_density"] = score_by_temporal_density(
            df,
            query_name,
        )["temporal_score"]

    if use_abbreviation_density:
        from .textual_patterns import score_by_medical_abbreviations

        scores["abbreviation_density"] = score_by_medical_abbreviations(
            df,
            query_name,
        )["abbr_score"]

    # Normalize all rule-based scores for fair comparison
    scores.pop("fused", None)
    for key, value in scores.items():
        scores[key] = normalize_scores_percentile(value, q_low=5, q_high=95)

    # Add new methods to weights (all default to 0.1 when enabled)
    if use_section_patterns:
        weights["section_patterns"] = config.get("weight_section_patterns", 0.1)
    if use_ngram_patterns:
        weights["ngram_patterns"] = config.get("weight_ngram_patterns", 0.1)
    if use_document_type_headers:
        weights["document_type_headers"] = config.get(
            "weight_document_type_headers",
            0.1,
        )
    if use_clinical_patterns:
        weights["clinical_patterns"] = config.get("weight_clinical_patterns", 0.1)
    if use_temporal_density:
        weights["temporal_density"] = config.get("weight_temporal_density", 0.1)
    if use_abbreviation_density:
        weights["abbreviation_density"] = config.get("weight_abbreviation_density", 0.1)

    weighted_sum = np.zeros(len(df))
    for term, weight in weights.items():
        if term in scores:
            weighted_sum += scores[term] * weight

    scores["fused"] = weighted_sum
    return scores


def fuse_rule_scores(
    scores_dict: dict[str, np.ndarray],
    weights: dict[str, float] | None = None,
) -> np.ndarray:
    """Fuse multiple rule score arrays into a single score."""
    if not scores_dict:
        return np.zeros(0)

    names = list(scores_dict.keys())
    weighted_sum = np.zeros(len(scores_dict[names[0]]))

    if weights is None:
        weights = {name: 1.0 / len(names) for name in names}

    total_weight = sum(weights.get(name, 0) for name in names)
    if total_weight == 0:
        return weighted_sum

    for name, score_array in scores_dict.items():
        weight = weights.get(name, 0) / total_weight
        weighted_sum += score_array * weight

    return np.clip(weighted_sum, 0.0, 1.0)


def compute_optimal_threshold(
    scores: np.ndarray,
    ground_truth_mask: np.ndarray | None = None,
    method: str = "percentile",
) -> float:
    """Compute optimal classification threshold based on score distribution.

    Args:
        scores: Array of classification scores [0,1]
        ground_truth_mask: Optional boolean array indicating ground truth positives
        method: "percentile" uses score percentiles, "groundtruth" uses GT stats

    Returns:
        Optimal threshold value in [0,1]

    """
    if len(scores) == 0:
        return 0.5

    if method == "groundtruth" and ground_truth_mask is not None:
        gt_scores = scores[ground_truth_mask]
        non_gt_scores = scores[~ground_truth_mask]

        if len(gt_scores) > 0 and len(non_gt_scores) > 0:
            gt_median = np.median(gt_scores)
            gt_std = np.std(gt_scores)
            non_gt_max = np.max(non_gt_scores)

            threshold = gt_median - 0.5 * gt_std
            threshold = np.clip(threshold, non_gt_max + 0.02, gt_median + 0.1)
            return float(np.clip(threshold, 0.0, 1.0))

    percentile_methods = {
        "high_precision": 90,
        "balanced": 75,
        "high_recall": 60,
    }

    for name, percent in percentile_methods.items():
        if method == name or (isinstance(method, str) and name in method.lower()):
            return float(np.percentile(scores, percent))

    default_percent = 80
    threshold = np.percentile(scores, default_percent)

    ensure_scored = scores[scores > 0]
    if len(ensure_scored) > 0:
        min_positive = np.min(ensure_scored)
        threshold = max(threshold, min_positive + 0.01)

    return float(np.clip(threshold, 0.0, 1.0))


def compute_adaptive_threshold(
    scores: np.ndarray,
    query_name: str | None = None,
    percentile_base: float = 75.0,
) -> float:
    """Compute adaptive threshold based on score distribution characteristics.

    Uses multiple methods to determine optimal threshold per query type:

    - Score entropy analysis for bimodal/multimodal distributions
    - Outlier-based (IQR) detection for skewed distributions
    - Percentile-based as fallback

    Args:
        scores: Array of classification scores [0,1]
        query_name: Optional name for logging/debugging
        percentile_base: Base percentile for threshold selection (default 75)

    Returns:
        Adaptive threshold value in [0,1]

    """
    if len(scores) == 0:
        return 0.5

    np.percentile(scores, 10)
    p25 = np.percentile(scores, 25)
    p_median = np.median(scores)
    p75 = np.percentile(scores, 75)
    np.percentile(scores, 90)

    iqr = p75 - p25

    threshold = p_median + 0.15 if iqr < 0.05 else p_median + 0.1 * iqr

    threshold += 0.05 * (percentile_base - 75) / 100

    return float(np.clip(threshold, 0.25, 0.8))


def estimate_prediction_confidence(
    score: float,
    scores_distribution: np.ndarray,
    query_scores: np.ndarray | None = None,
    method: str = "distribution",
) -> dict[str, float]:
    """Estimate confidence for a prediction based on score distribution.

    Provides multiple confidence metrics:

    - relative_score: How high is this score vs distribution?
    - z_score: Standard deviations above mean
    - percentile_rank: Percentage of documents with lower scores
    - overlap_confidence: If query_scores provided, measures separation

    Args:
        score: The prediction score [0,1]
        scores_distribution: Scores for all documents
        query_scores: Optional scores specifically for query type
        method: "distribution" uses overall stats, "query" uses query-specific

    Returns:
        Dict with confidence metrics:

    """
    if len(scores_distribution) == 0:
        return {
            "relative_score": score,
            "z_score": 0.0,
            "percentile_rank": int(score * 100),
            "overlap_confidence": 0.5,
            "estimated_accuracy": score,
        }

    mean = np.mean(scores_distribution)
    std = np.std(scores_distribution)

    z_score = 0.0 if std < 1e-06 else (score - mean) / std

    percentile = float(np.mean(scores_distribution <= score)) * 100

    relative_to_range = (score - np.min(scores_distribution)) / max(
        np.max(scores_distribution) - np.min(scores_distribution),
        1e-6,
    )

    if query_scores is not None and len(query_scores) > 0:
        positive_mask = query_scores > np.median(query_scores)
        if positive_mask.sum() > 0:
            positive_mean = np.mean(query_scores[positive_mask])
            overlap_confidence = min(score / max(positive_mean, 1e-6), 1.0)
        else:
            overlap_confidence = score
    else:
        overlap_confidence = score

    estimated_accuracy = min(score + 0.1 * z_score, 0.95)

    return {
        "relative_score": float(relative_to_range),
        "z_score": float(z_score),
        "percentile_rank": int(percentile),
        "overlap_confidence": float(overlap_confidence),
        "estimated_accuracy": float(estimated_accuracy),
    }


def calibrate_thresholds(
    results_df: pd.DataFrame,
    query_names: list[str],
    text_col: str = "body_analysed",
) -> dict[str, float]:
    """Calibrate thresholds for multiple queries based on score distributions.

    Uses automated analysis of score distributions to suggest optimal thresholds
    for each query type. Returns a dictionary suitable for config override.

    Args:
        results_df: Document DataFrame with doctype_score__ columns
        query_names: List of query names to calibrate
        text_col: Column containing document text (for optional GT detection)

    Returns:
        Dict mapping {query_name: optimal_threshold}

    """
    thresholds = {}

    for qname in query_names:
        score_col = f"doctype_score__{qname}"

        if score_col not in results_df.columns:
            continue

        scores = results_df[score_col].values
        opt_threshold = compute_optimal_threshold(scores, method="balanced")
        thresholds[qname] = opt_threshold

    return thresholds


def predict_with_custom_threshold(
    scores: np.ndarray,
    threshold: float | dict[str, float],
    query_names: list[str] | None = None,
) -> np.ndarray:
    """Apply custom thresholds to generate binary predictions.

    Args:
        scores: Score array (1D for single query, 2D for multiple)
        threshold: Float for all queries, or dict mapping query_name -> threshold
        query_names: Optional list of query names for indexing dict thresholds

    Returns:
        Boolean array of predictions

    """
    if isinstance(threshold, dict):
        if query_names is None:
            msg = "query_names required when threshold is dict"
            raise ValueError(msg)
        predictions = np.zeros(len(scores), dtype=bool)
        for i, qname in enumerate(query_names):
            if qname in threshold:
                predictions |= scores[:, i] >= threshold[qname]
        return predictions

    return scores >= threshold


def compute_thresholds_per_query(
    results_df: pd.DataFrame,
    query_names: list[str],
    method: str = "adaptive",
) -> dict[str, float]:
    """Compute optimal thresholds for each query type adaptively.

    Uses distribution-based analysis to find good separation points
    without requiring ground truth labels.

    Args:
        results_df: DataFrame with doctype_score__ columns
        query_names: List of query names to evaluate
        method: "adaptive" uses score distribution characteristics,
               "percentile" uses fixed percentile (75th)

    Returns:
        Dict mapping {query_name: optimal_threshold}

    """
    thresholds = {}

    for qname in query_names:
        score_col = f"doctype_score__{qname}"

        if score_col not in results_df.columns:
            continue

        scores = results_df[score_col].dropna().values
        if len(scores) == 0:
            thresholds[qname] = 0.5
            continue

        if method == "adaptive":
            threshold = compute_adaptive_threshold(scores, query_name=qname)
        else:
            threshold = float(np.percentile(scores, 75))

        thresholds[qname] = float(np.clip(threshold, 0.1, 0.9))

    return thresholds
