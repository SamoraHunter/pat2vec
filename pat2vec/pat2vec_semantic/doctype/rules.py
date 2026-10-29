"""Weak-label rules for document type scoring.

Uses regex patterns and text cues to quickly score documents
without expensive embeddings or LLM calls.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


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
    desc_col: str = "document_description",
) -> np.ndarray:
    """Score documents based on description regex patterns.

    Retrieves patterns from query definition and applies to
    the document description column.
    """
    from .queries import get_standard_query

    query = get_standard_query(query_name)

    if not query or not query.description_patterns:
        return np.zeros(len(df))

    compiled_patterns = query.compile_patterns()

    scores = []
    for _, row in df.iterrows():
        desc = str(row.get(desc_col, ""))
        score = 0.0

        for pattern_re in compiled_patterns.values():
            if pattern_re.search(desc):
                score = max(score, 1.0)

        scores.append(score)

    return np.array(scores)


def score_text_cues(
    df: pd.DataFrame,
    query_name: str,
    text_col: str = "body_analysed",
) -> np.ndarray:
    """Score documents based on text cue matches.

    Positive cues increase score, negative cues decrease it.
    """
    from .queries import get_standard_query

    query = get_standard_query(query_name)

    if not query or (not query.text_cues and not query.negative_cues):
        return np.zeros(len(df))

    scores = []
    for _, row in df.iterrows():
        text = str(row.get(text_col, "")).lower()
        score = 0.0

        for cue in query.text_cues:
            if cue.lower() in text:
                score += 1.0 / len(query.text_cues)

        for cue in query.negative_cues:
            if cue.lower() in text:
                score -= 0.5 / len(query.negative_cues)

        scores.append(max(0.0, min(1.0, score)))

    return np.array(scores)


def compute_rule_scores(
    df: pd.DataFrame,
    query_name: str,
    text_col: str = "body_analysed",
    desc_col: str = "document_description",
) -> dict[str, np.ndarray]:
    """Compute all rule-based scores for a query.

    Returns individual scores and their combination.
    """
    scores = {
        "description_patterns": score_description_patterns(
            df,
            query_name,
            desc_col=desc_col,
        ),
        "text_cues": score_text_cues(df, query_name, text_col=text_col),
    }

    weights = {"description_patterns": 0.3, "text_cues": 0.7}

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
