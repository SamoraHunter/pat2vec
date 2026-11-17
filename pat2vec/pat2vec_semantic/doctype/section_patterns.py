"""Section header detection for document classification.

Extracts section headers from clinical text to score documents based on
structural patterns rather than keywords. Uses generic patterns that work
for any document type without hard-coded type assumptions.
Patterns are defined per-query via DocTypeQuery.custom_patterns.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


def extract_section_headers_dynamic(
    text: str,
    custom_sections: list[str] | None = None,
) -> dict[str, list[str]]:
    """Extract section headers and content from clinical text.

    Uses dynamic pattern extraction based on query-defined sections.
    Falls back to generic header detection if no custom sections provided.

    Args:
        text: Document text to analyze
        custom_sections: Optional list of section names to look for

    Returns:
        Dict mapping lowercase section names to their content lists

    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return {}

    lines = text.split("\n")

    sections = {}
    current_section, content = None, []

    def is_header_line(line: str) -> bool:
        stripped = line.strip()
        if not stripped or len(stripped) < 3:
            return False

        parts = stripped.rstrip(":").split()
        if len(parts) > 6:
            return False

        first_word = parts[0]
        if len(first_word) < 2:
            return False

        return first_word[0].isupper() or first_word.isupper()

    for line in lines:
        if not line.strip():
            continue

        is_header = is_header_line(line)
        stripped_line = line.strip()

        if is_header and current_section and content:
            sections[current_section] = list(set(content))
            content = []

        if is_header:
            header_name = re.sub(r"[:,\-]+$", "", stripped_line).strip().lower()
            header_name = re.sub(r"\s+", "_", header_name)
            if len(header_name) > 1 and len(header_name) < 50:
                current_section = header_name
            else:
                current_section = None
        elif current_section:
            content.append(stripped_line)

    if current_section and content:
        sections[current_section] = list(set(content))

    return sections


def score_by_section_patterns(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
    config: dict[str, Any] | None = None,
    custom_sections: list[str] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on section header detection.

    Uses dynamic pattern extraction from query definition.
    Falls back to generic section detection if no custom sections provided.

    Args:
        df: Document DataFrame
        query_name: Query name (for logging)
        definition: Query definition for term extraction
        aliases: Optional query aliases
        config: Optional configuration dict
        custom_sections: Optional list of section names from query

    Returns:
        Dict with 'section_score' containing [0,1] normalized scores

    """
    if aliases is None:
        aliases = []

    all_query_terms = f"{query_name} {definition} {' '.join(aliases)}".lower().split()
    required_sections = {
        t
        for t in all_query_terms
        if len(t) > 3 and t not in {"the", "and", "for", "or"}
    }

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))
        found_sections = extract_section_headers_dynamic(text, custom_sections)

        section_names_lower = {k.lower() for k in found_sections}
        matched_required = len(required_sections & section_names_lower)

        if matched_required > 0:
            coverage = min(matched_required / max(len(required_sections), 1), 0.6)
            bonus = min(len(found_sections) * 0.05, 0.3)
            score = min(coverage + bonus, 1.0)
        else:
            score = min(len(found_sections) * 0.1, 0.4)

        scores.append(score)

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"section_score": np.clip(normalized_scores, 0.0, 1.0)}


def get_query_section_patterns(
    query_definition: str,
    aliases: list[str],
) -> dict[str, list]:
    """Generate section patterns based on query concept terms.

    Deprecated - kept for backward compatibility during transition.
    Use custom_sections parameter instead.

    Args:
        query_definition: Query definition text
        aliases: List of query aliases

    Returns:
        Dict mapping pattern names to regex patterns (legacy format)

    """
    all_text = f"{query_definition} {' '.join(aliases)}".lower()

    sections_found = set(all_text.split())
    matched = {}

    for term in sections_found:
        if len(term) > 3:
            pattern_name = term.replace(" ", "_")
            matched[pattern_name] = [rf"\b{re.escape(term)}\b"]

    return matched


def score_by_section_coverage(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on coverage of expected sections.

    Uses dynamic pattern generation from query terms rather than hard-coded types.
    Falls back to generic section detection if no custom patterns provided.

    Args:
        df: Document DataFrame
        query_name: Query name
        definition: Query definition text
        aliases: Optional list of query aliases
        config: Optional configuration dict

    Returns:
        Dict with 'section_coverage_score' containing [0,1] scores

    """
    if aliases is None:
        aliases = []

    all_query_terms = f"{query_name} {definition} {' '.join(aliases)}".lower().split()
    expected_sections = {
        t
        for t in all_query_terms
        if len(t) > 3 and t not in {"the", "and", "for", "or"}
    }

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))
        found_sections = extract_section_headers_dynamic(text)

        sections_lower = {k.lower() for k in found_sections}
        matched_count = len(expected_sections & sections_lower)

        if not expected_sections:
            scores.append(0.0)
            continue

        coverage = min(matched_count / max(len(expected_sections), 1), 1.0)
        bonus = min(len(found_sections) * 0.02, 0.1)

        scores.append(min(coverage + bonus, 1.0))

    return {"section_coverage_score": np.array(scores, dtype=np.float32)}
