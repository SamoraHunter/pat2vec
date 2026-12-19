"""Textual pattern detection for clinical documents.

Detects patterns dynamically based on query terms.
All scoring is based on term overlap with query definitions.
Patterns are defined per-query via DocTypeQuery.custom_patterns.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


def extract_dynamic_text_patterns(
    text: str,
    custom_patterns: dict[str, list[str]] | None = None,
) -> dict[str, int]:
    """Extract pattern matches from text using query-defined patterns.

    Args:
        text: Document text to analyze
        custom_patterns: Dict of {pattern_name: [regex_patterns]} from query

    Returns:
        Dict with count for each pattern category

    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return {}

    if not custom_patterns:
        return {}

    counts = {}
    text_lower = text.lower()

    for pattern_name, patterns in custom_patterns.items():
        match_count = 0
        for pattern in patterns:
            try:
                matches = re.findall(pattern, text_lower)
                match_count += len(matches)
            except re.error:
                continue
        counts[pattern_name] = match_count

    return counts


def score_by_custom_patterns(
    df: pd.DataFrame,
    query_name: str,
    custom_patterns: dict[str, list[str]] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on user-defined regex patterns.

    Args:
        df: Document DataFrame
        query_name: Query name (used for logging/debugging)
        custom_patterns: Dict of {pattern_name: [regex_patterns]}

    Returns:
        Dict with 'custom_pattern_score' containing normalized scores [0,1]

    """
    if not custom_patterns:
        return {"custom_pattern_score": np.zeros(len(df), dtype=np.float32)}

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))

        counts = extract_dynamic_text_patterns(text, custom_patterns)

        total_matches = sum(counts.values())
        pattern_types_matched = len([k for k, v in counts.items() if v > 0])

        base_score = min(total_matches * 0.05, 0.6)
        bonus = min(pattern_types_matched * 0.1, 0.3)

        scores.append(min(base_score + bonus, 1.0))

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"custom_pattern_score": np.clip(normalized_scores, 0.0, 1.0)}


DEFAULT_DATE_PATTERNS = [
    r"\d{2}/\d{2}/\d{4}",  # DD/MM/YYYY
    r"\d{4}-\d{2}-\d{2}",  # YYYY-MM-DD
]


def detect_temporal_markers(
    text: str,
    date_patterns: list[str] | None = None,
) -> dict[str, Any]:
    """Detect temporal markers in text.

    Args:
        text: Document text to analyze
        date_patterns: Optional list of regex patterns for dates (uses defaults if None)

    Returns:
        Dict with 'dates_found' and 'date_count'

    """
    if not isinstance(text, str):
        return {"dates_found": [], "date_count": 0}

    patterns_to_use = date_patterns or DEFAULT_DATE_PATTERNS

    all_dates = []
    for pattern in patterns_to_use:
        matches = re.findall(pattern, text)
        all_dates.extend(matches)

    return {
        "dates_found": list(set(all_dates)),
        "date_count": len(set(all_dates)),
    }


def score_by_temporal_density(
    df: pd.DataFrame,
    query_name: str,
    date_patterns: list[str] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on temporal marker density.

    Args:
        df: Document DataFrame
        query_name: Query name (unused, kept for API consistency)
        date_patterns: Optional custom regex patterns for date detection

    Returns:
        Dict with 'temporal_score' containing [0,1] scores

    """
    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))

        temporal_info = detect_temporal_markers(text, date_patterns=date_patterns)
        date_count = temporal_info["date_count"]

        if date_count == 0:
            score = 0.0
        elif date_count < 2:
            score = 0.2
        elif date_count < 5:
            score = 0.4 + (date_count - 2) * 0.1
        else:
            score = min(0.7 + (date_count - 5) * 0.05, 0.9)

        scores.append(score)

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"temporal_score": np.clip(normalized_scores, 0.0, 1.0)}


def score_by_section_consistency(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
    custom_patterns: dict[str, list[str]] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on section header consistency.

    Uses dynamic pattern extraction from query definitions.
    Falls back to generic pattern extraction if no custom patterns provided.

    Args:
        df: Document DataFrame
        query_name: Query name for context
        definition: Query definition text
        aliases: Optional list of query aliases
        custom_patterns: Optional custom regex patterns

    Returns:
        Dict with 'section_consistency_score' containing [0,1] scores

    """
    if aliases is None:
        aliases = []

    all_text = f"{query_name} {definition} {' '.join(aliases)}".lower()

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))
        lines = text.split("\n")

        sections_found = set()
        section_keywords = set(all_text.lower().split())

        for line in lines:
            line_upper = line.upper().strip()

            if len(line_upper) < 3:
                continue

            for kw in section_keywords:
                if len(kw) > 2 and kw.upper() in line_upper:
                    sections_found.add(kw)

        score = min(len(sections_found) * 0.15, 0.6)

        scores.append(score)

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"section_consistency_score": np.clip(normalized_scores, 0.0, 1.0)}
