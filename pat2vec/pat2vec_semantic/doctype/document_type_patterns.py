"""Document type pattern detection for clinical documents.

Detects document structures using generic patterns:
1. Report headers (detects format patterns dynamically)
2. Section structure (findings, impression, etc.)
3. Document metadata patterns

All scoring is based on term overlap with query definitions.
Patterns are defined per-query via DocTypeQuery.custom_patterns.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


def extract_document_type_headers(text: str) -> list[str]:
    """Extract document type headers from clinical text.

    Uses dynamic pattern extraction based on query-defined patterns.
    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return []

    def is_header_line(line: str) -> bool:
        stripped = line.strip()
        if not stripped or len(stripped) < 3:
            return False
        parts = stripped.rstrip(":").split()
        if len(parts) > 6:
            return False
        first_word = parts[0]
        return len(first_word) >= 2 and (
            first_word[0].isupper() or first_word.isupper()
        )

    headers = []
    lines = text.split("\n")

    for line in lines:
        if is_header_line(line):
            stripped = line.strip().lower()
            words = re.findall(r"\b(\w+)\b", stripped)
            headers.extend([h.strip() for h in words if len(h.strip()) > 2])

    return list(set(headers))


def score_by_document_type_headers(
    df: pd.DataFrame,
    query_name: str,
    aliases: list[str] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on document type header overlap with query.

    Uses dynamic header detection without hard-coded types.

    Args:
        df: Document DataFrame
        query_name: Query name for matching
        aliases: List of query aliases

    Returns:
        Dict with 'doctype_header_score' containing [0,1] scores

    """
    if aliases is None:
        aliases = []

    all_text = f"{query_name} {' '.join(aliases)}".lower()
    required_terms = set(all_text.split())

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))
        found_headers = extract_document_type_headers(text)
        headers_lower = [h.lower() for h in found_headers]

        matched_terms = sum(
            1 for term in required_terms if any(term in h for h in headers_lower)
        )

        score = 0.0
        if matched_terms > 0:
            coverage = min(matched_terms / max(len(required_terms), 1), 0.95)
            score = coverage

        scores.append(score)

    return {"doctype_header_score": np.array(scores)}


def detect_report_format(text: str) -> dict[str, Any]:
    """Detect report format structure using generic patterns.

    Returns structured info about document layout without type assumptions.
    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return {
            "is_report": False,
            "has_section_structure": False,
            "section_count": 0,
            "sections_found": [],
            "header_count": 0,
        }

    def is_header_line(line: str) -> bool:
        stripped = line.strip()
        if not stripped or len(stripped) < 3:
            return False
        parts = stripped.rstrip(":").split()
        if len(parts) > 6:
            return False
        first_word = parts[0]
        return len(first_word) >= 2 and (
            first_word[0].isupper() or first_word.isupper()
        )

    sections = []
    lines = text.split("\n")

    for line in lines:
        if is_header_line(line):
            section_name = re.sub(r"[:,\s-]+$", "", line.strip()).lower()
            section_name = re.sub(r"\s+", "_", section_name)
            if 2 < len(section_name) < 50:
                sections.append(section_name)

    section_set = set(sections)

    return {
        "is_report": len(sections) >= 2,
        "has_section_structure": len(sections) >= 2,
        "section_count": len(sections),
        "sections_found": list(section_set),
        "header_count": len(sections),
    }


def score_by_report_format(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on report format structure.

    Uses dynamic pattern extraction from query definitions.

    Args:
        df: Document DataFrame
        query_name: Query name
        definition: Query definition text
        aliases: List of query aliases

    Returns:
        Dict with 'report_format_score' containing [0,1] normalized scores

    """
    if aliases is None:
        aliases = []

    format_info = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))
        info = detect_report_format(text)
        format_info.append(info)

    required_terms = set(
        f"{query_name} {definition} {' '.join(aliases)}".lower().split(),
    )

    scores = []
    for info in format_info:
        if not info["is_report"]:
            scores.append(0.0)
            continue

        section_names_lower = {s.lower() for s in info["sections_found"]}
        matched_terms = sum(1 for term in required_terms if term in section_names_lower)

        score = min(info["section_count"] * 0.15, 0.6)
        if matched_terms > 0:
            score += min(matched_terms * 0.1, 0.3)

        scores.append(min(score, 1.0))

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"report_format_score": np.clip(normalized_scores, 0.0, 1.0)}


def score_by_document_metadata(
    df: pd.DataFrame,
    query_name: str,
    desc_col: str = "document_description",
) -> dict[str, np.ndarray]:
    """Score documents based on document description/metadata patterns.

    Uses query-driven matching without hard-coded types.

    Args:
        df: Document DataFrame
        query_name: Query name for matching
        desc_col: Column containing document description

    Returns:
        Dict with 'metadata_score' containing [0,1] scores

    """
    scores = []
    required_terms = set(query_name.lower().split())

    for _, row in df.iterrows():
        desc = str(row.get(desc_col, "")).lower()

        matched_terms = sum(1 for term in required_terms if term in desc)

        score = 0.0
        if matched_terms > 0:
            coverage = min(matched_terms / max(len(required_terms), 1), 0.8)
            score = coverage

        scores.append(score)

    return {"metadata_score": np.array(scores)}
