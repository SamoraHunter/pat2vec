"""Section-aware document classification using header and structure detection.

This module implements a pattern-based classification method that focuses on
extracting sections from body_analysed text and matching against query-specific
section requirements derived dynamically from the query definition.

Key concepts:
- Section extraction: Detect headers followed by content (e.g., "Findings:", "Impression:")
- Query-specific section matching: Sections are extracted and matched based on term overlap
- Generic scoring: Uses term-based matching without hard-coded type logic
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


@dataclass
class SectionMatchResult:
    """Result of section matching for a single document."""

    query_name: str
    match_score: float
    confidence: float
    required_matches: int
    required_total: int
    secondary_matches: int
    secondary_total: int
    sections_found: list[str]


def extract_section_headers_dynamic(
    text: str,
) -> dict[str, str]:
    """Extract section headers and their content from clinical text.

    Uses dynamic header detection based on document structure patterns.
    No hard-coded section names - works for any document type.

    Args:
        text: Document text to analyze

    Returns:
        Dict mapping lowercase header names to their content strings

    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return {}

    normalized = re.sub(r"\r\n", "\n", text)
    normalized = re.sub(r"[ \t]+", " ", normalized)

    sections = {}
    lines = normalized.split("\n")

    current_section = None
    content_lines = []

    def is_section_header(line: str) -> bool:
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

    for line in lines:
        stripped = line.strip()

        if not stripped:
            continue

        if is_section_header(line):
            if current_section and content_lines:
                sections[current_section] = " ".join(content_lines[:10])
            header_name = re.sub(r"[:,\-]+$", "", stripped).strip().lower()
            header_name = re.sub(r"\s+", "_", header_name)
            if 2 < len(header_name) < 50:
                current_section = header_name
                content_lines = []
        elif current_section:
            if not re.match(r"^[A-Z][a-z]+,\s+[A-Z]", stripped):
                content_lines.append(stripped)

    if current_section and content_lines:
        sections[current_section] = " ".join(content_lines[:10])

    return sections


def match_sections_to_requirements(
    sections: dict[str, str],
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
) -> SectionMatchResult:
    """Match extracted sections against query-derived requirements.

    Uses term overlap between section names and query terms to determine relevance.
    No hard-coded section lists - fully query-driven.

    Args:
        sections: Dict of {section_name: content}
        query_name: Query name for context
        definition: Query definition text
        aliases: Optional list of query aliases

    Returns:
        SectionMatchResult with match scores and confidence

    """
    if aliases is None:
        aliases = []

    all_query_terms = f"{query_name} {definition} {' '.join(aliases)}".lower().split()
    required_terms = {
        t
        for t in all_query_terms
        if len(t) > 3 and t not in {"the", "and", "for", "or"}
    }

    sections_lower = {k: v.lower() for k, v in sections.items()}
    section_matches = []

    found_terms = []
    for section_name, content in sections_lower.items():
        section_words = set(section_name.split() + content.split())
        matching_terms = [
            t for t in required_terms if any(t in w for w in section_words)
        ]
        if matching_terms:
            found_terms.extend(matching_terms)
            section_matches.append(section_name)

    required_matches = len(set(found_terms))
    required_total = max(len(required_terms), 1)

    weight_required = min(0.6, required_matches / max(required_total, 1) * 0.8)
    match_score = required_matches / max(required_total, 1) * weight_required

    confidence = 0.5
    if required_matches > 0:
        confidence = min(0.95, 0.5 + required_matches * 0.1)

    return SectionMatchResult(
        query_name=query_name,
        match_score=round(float(match_score), 4),
        confidence=round(float(confidence), 4),
        required_matches=required_matches,
        required_total=required_total,
        secondary_matches=0,
        secondary_total=0,
        sections_found=list(set(section_matches)),
    )


def classify_by_sections(
    df: pd.DataFrame,
    query_name: str,
    text_col: str = "body_analysed",
    definition: str = "",
    aliases: list[str] | None = None,
) -> pd.DataFrame:
    """Classify documents by section matching against query-derived terms.

    Args:
        df: Document DataFrame to classify
        query_name: Name of the document type to match
        text_col: Column containing document text
        definition: Query definition for term extraction
        aliases: Optional aliases

    Returns:
        DataFrame with classification results in columns:
        - section_match_score_<query>: Match score [0,1]
        - section_confidence_<query>: Confidence score [0,1]
        - sections_found_<query]: Comma-separated list of matched sections

    """
    results_df = df.copy()

    if aliases is None:
        aliases = []

    scores = []
    confidences = []
    found_sections_list = []
    required_match_counts = []

    for _idx, row in df.iterrows():
        text = str(row.get(text_col, "") or "")
        sections = extract_section_headers_dynamic(text)
        result = match_sections_to_requirements(
            sections,
            query_name,
            definition=definition,
            aliases=aliases,
        )

        scores.append(result.match_score)
        confidences.append(result.confidence)
        found_sections_list.append(",".join(sorted(set(result.sections_found))))
        required_match_counts.append(result.required_matches)

    results_df[f"section_match_score__{query_name}"] = scores
    results_df[f"section_confidence__{query_name}"] = confidences
    results_df[f"sections_found__{query_name}"] = found_sections_list
    results_df[f"section_required_matches__{query_name}"] = required_match_counts

    threshold = 0.35
    results_df[f"section_pred__{query_name}"] = np.array(scores) >= threshold

    return results_df


def classify_by_sections_batch(
    df: pd.DataFrame,
    query_names: list[str] | None = None,
    text_col: str = "body_analysed",
) -> pd.DataFrame:
    """Classify documents against multiple section-based queries.

    Args:
        df: Document DataFrame
        query_names: List of query names (uses all available if None)
        text_col: Column containing document text

    Returns:
        DataFrame with classifications for all queries

    """
    results_df = df.copy()

    for query_name in query_names or []:
        results_df = classify_by_sections(
            results_df,
            query_name=query_name,
            text_col=text_col,
        )

    return results_df


def combine_section_and_embedding_scores(
    section_scores: np.ndarray,
    embedding_scores: np.ndarray | None = None,
    threshold: float = 0.4,
) -> tuple[np.ndarray, np.ndarray]:
    """Combine section-based and embedding-based scores.

    Strategy:
    - If section match score >= threshold: use section score (high confidence)
    - Else if embedding available: blend section + embedding
    - Else: fallback to embedding only

    Args:
        section_scores: Section match scores [0,1]
        embedding_scores: Optional embedding similarity scores [0,1]
        threshold: Section-only classification threshold

    Returns:
        Tuple of (combined_scores, confidence_adjusted)

    """
    if embedding_scores is None:
        return section_scores.copy(), np.clip(section_scores * 1.2, 0, 1)

    section_only = section_scores >= threshold

    combined = np.where(
        section_only,
        section_scores,
        0.5 * section_scores + 0.5 * embedding_scores,
    )

    confidence_adjusted = np.where(
        section_only,
        np.clip(section_scores * 1.15, 0.4, 0.95),
        np.clip((combined + section_scores) / 2, 0.3, 0.8),
    )

    return combined, confidence_adjusted


def get_section_stats_for_doc(
    text: str,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
) -> dict[str, Any]:
    """Get detailed section matching statistics for a single document.

    Args:
        text: Document text to analyze
        query_name: Query name to match against
        definition: Query definition
        aliases: Optional aliases

    Returns:
        Dict with sections found, match details, and confidence metrics

    """
    if aliases is None:
        aliases = []

    sections = extract_section_headers_dynamic(text)
    result = match_sections_to_requirements(
        sections,
        query_name,
        definition=definition,
        aliases=aliases,
    )

    return {
        "query_name": query_name,
        "document_sections": list(sections.keys()),
        "matched_required": result.required_matches,
        "total_required": result.required_total,
        "matched_secondary": result.secondary_matches,
        "total_secondary": result.secondary_total,
        "match_score": result.match_score,
        "confidence": result.confidence,
        "full_match": result.match_score >= 0.9,
    }
