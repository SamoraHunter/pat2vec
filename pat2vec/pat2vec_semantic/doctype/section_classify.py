"""Section-aware document classification using header and structure detection.

This module implements a pattern-based classification method that focuses on
extracting sections from body_analysed text and matching against query-specific
section requirements. This addresses the limitation where embeddings cannot
distinguish between clinical notes based solely on semantic similarity.

Key concepts:
- Section extraction: Detect headers followed by content (e.g., "Findings:", "Impression:")
- Query-specific section matching: Each document type has expected sections
- Fallback to embeddings: If section matching is inconclusive, use embedding similarity

Query Requirements Mapping:

radiology_report:
    Required: ["findings", "impression"]
    Secondary: ["request", "history", "comparison", "technique"]

discharge_summary:
    Required: ["admission", "discharge"]
    Secondary: ["diagnosis", "treatment", "medications", "follow-up"]

microbiology_report:
    Required: ["culture", "sensitivity"]
    Secondary: ["organism", "antibiotic", "interpretation"]

liver_histology_report:
    Required: ["accession no", "biopsy specimen", "gross description"]
    Secondary: ["microscopic description", "diagnosis", "comment"]
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


SECTION_DETECTION_PATTERNS = {
    # Common clinical document headers
    "section_header": r"(?i)^(?:^|\n)\s*([a-z][\w\s]+:)(?:\s*\n|$)",
    "subheader": r"(?i)^(?:^|\n)\s{2,}([a-z][\w\s]+:)(?:\s*\n|$)",
    # Specific clinical patterns
    "findings_header": r"(?i)(?:^|\n)\s*(findings?|observations?|results?|exam findings?)(?:\s*[:\-]?\s*(?:\n|$))",
    "impression_header": r"(?i)(?:^|\n)\s*(impression|assessment|conclusion|interpretation)(?:\s*[:\-]?\s*(?:\n|$))",
    "admission_header": r"(?i)(?:^|\n)\s*(admission(?: date)?|adm\.|hospital admission)(?:\s*[:\-]?\s*(?:\n|$))",
    "discharge_header": r"(?i)(?:^|\n)\s*(discharge(?: date)?|disch\.| hospital discharge)(?:\s*[:\-]?\s*(?:\n|$))",
    "culture_header": r"(?i)(?:^|\n)\s*culture(?:\s*[:\-]?\s*(?:\n|$))",
    "sensitivity_header": r"(?i)(?:^|\n)\s*sensitivity(?:\s*[:\-]?\s*(?:\n|$))",
    "accession_header": r"(?i)[Aa]ccession[\s_]*[Nn][Oo]?\.?\s*[\-:]?",
    "biopsy_header": r"(?i)[Bb]iopsy[\s_]*(?:specimen|gross)?(?:\s*[:\-]?\s*(?:\n|$))",
}

QUERY_SECTION_REQUIREMENTS = {
    "radiology_report": {
        "required": ["findings", "impression"],
        "secondary": ["request", "history", "comparison", "technique", "results"],
        "weight_required": 0.6,
        "weight_secondary": 0.2,
    },
    "discharge_summary": {
        "required": ["admission", "discharge"],
        "secondary": ["diagnosis", "treatment", "medications", "follow-up", "summary"],
        "weight_required": 0.6,
        "weight_secondary": 0.2,
    },
    "microbiology_report": {
        "required": ["culture", "sensitivity"],
        "secondary": ["organism", "antibiotic", "interpretation", "results", "growth"],
        "weight_required": 0.6,
        "weight_secondary": 0.2,
    },
    "liver_histology_report": {
        "required": ["accession no", "biopsy specimen", "gross description"],
        "secondary": [
            "microscopic description",
            "diagnosis",
            "comment",
            "clinical history",
        ],
        "weight_required": 0.6,
        "weight_secondary": 0.2,
    },
}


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


def extract_sections(text: str) -> dict[str, str]:
    """Extract section headers and their content from clinical text.

    Looks for patterns like:
    - "Findings:" followed by content until next section or end
    - Section headers with colon suffix
    - Numbered/bullet point lists that may indicate sections

    Args:
        text: Document text to analyze

    Returns:
        Dict mapping lowercase header names to their content strings

    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return {}

    # Normalize line endings and whitespace
    normalized = re.sub(r"\r\n", "\n", text)
    normalized = re.sub(r"[ \t]+", " ", normalized)

    sections = {}
    lines = normalized.split("\n")

    section_boundaries = set()

    # Precompute patterns for efficiency
    [re.compile(pattern, re.IGNORECASE) for pattern in header_patterns]

    # First pass: identify potential header patterns
    header_patterns = [
        r"(?i)^(findings?|observations?|results?)\s*[:\-]?$",
        r"(?i)^(impression|assessment|conclusion|interpretation)\s*[:\-]?$",
        r"(?i)^(admission(?: date)?|discharge(?: date)?)\s*[:\-]?$",
        r"(?i)^(history|background|clinical history)\s*[:\-]?$",
        r"(?i)^(request|indication|reason for study)\s*[:\-]?$",
        r"(?i)^(technique|method)\s*[:\-]?$",
        r"(?i)^([Cc]omparison|[Pp]rior [Ii]mage[s]?|comparison studies?)\s*[:\-]?$",
        r"(?i)^(culture|sensitivity)\s*[:\-]?$",
        r"(?i)^(organism|bacteria|fungus|results?)\s*[:\-]?$",
        r"(?i)^(antibiotic|agent|drug)\s*[:\-]?(?: sensitivity)?\s*$",
        r"(?i)^([Ii]nterpretation|[Ss]usceptibility])\s*[:\-]?$",
        r"(?i)^([Aa]ccession[\s_]*[Nn][Oo]?\.?)\s*[:\-]?$",
        r"(?i)^(biopsy specimen|pathology report)\s*[:\-]?$",
        r"(?i)^(gross description|macroscopic description)\s*[:\-]?$",
        r"(?i)^(microscopic description|microscopic findings)\s*[:\-]?$",
        r"(?i)^(diagnosis|histological diagnosis)\s*[:\-]?$",
        r"(?i)^([Cc]omment|[Ee]valuation)\s*[:\-]?$",
        r"(?i)^(follow-up|recommendations?)\s*[:\-]?$",
        r"(?i)^([Mm]edications?|[Pp]rescriptions?)\s*[:\-]?$",
        r"(?i)^([Ss]ummary)\s*[:\-]?$",
    ]

    for i, line in enumerate(lines):
        stripped = line.strip()
        if not stripped:
            continue
        for pattern in header_patterns:
            if re.match(pattern, stripped):
                section_boundaries.add(i)
                break

    # Second pass: extract sections based on boundaries
    boundary_list = sorted(section_boundaries)
    if len(boundary_list) > 0:
        boundary_list.append(len(lines))  # End marker

        for i, start_line in enumerate(boundary_list[:-1]):
            end_line = boundary_list[i + 1]
            header_content = lines[start_line].strip()
            content_lines = []

            for j in range(start_line + 1, min(end_line, len(lines))):
                line_stripped = lines[j].strip()
                if line_stripped and not re.match(
                    r"^[A-Z][a-z]+,\s+[A-Z]",
                    line_stripped,
                ):
                    # Skip name patterns that look like signatures
                    content_lines.append(line_stripped)
                elif line_stripped:
                    break

            if content_lines or end_line == len(lines):
                header_name = re.sub(r"[:,\-]+$", "", header_content).strip().lower()
                header_name = re.sub(r"\s+", "_", header_name)

                if len(header_name) > 2 and len(header_name) < 50:
                    sections[header_name] = " ".join(content_lines[:10])

    # Fallback: simple regex extraction
    if len(sections) == 0:
        fallback_patterns = {
            r"(?i)(findings?)\s*[:\-]?\s*(.*?)(?=\n\n|$)": "findings",
            r"(?i)(impression|assessment)\s*[:\-]?\s*(.*?)(?=\n\n|$)": "impression",
            r"(?i)(admission)\s*[:\-]?\s*(.*?)(?=\n\n|$)": "admission",
            r"(?i)(discharge)\s*[:\-]?\s*(.*?)(?=\n\n|$)": "discharge",
            r"(?i)(culture)\s*[:\-]?\s*(.*?)(?=\n\n|$)": "culture",
            r"(?i)(sensitivity)\s*[:\-]?\s*(.*?)(?=\n\n|$)": "sensitivity",
        }

        for pattern, section_name in fallback_patterns.items():
            matches = re.findall(pattern, normalized, re.DOTALL)
            if matches:
                sections[section_name] = str(matches[0][1]) if len(matches) > 0 else ""

    return sections


def match_sections_to_requirements(
    sections: dict[str, str],
    query_name: str,
    requirements: dict | None = None,
) -> SectionMatchResult:
    """Match extracted sections against query-specific requirements.

    Args:
        sections: Dict of section names (lowercase) to content
        query_name: Name of the document type query
        requirements: Optional override for default requirements

    Returns:
        SectionMatchResult with scores and matching details

    """
    if requirements is None:
        requirements = QUERY_SECTION_REQUIREMENTS.get(query_name, {})

    required_sections = {s.lower() for s in requirements.get("required", [])}
    secondary_sections = {s.lower() for s in requirements.get("secondary", [])}

    found_required = []
    found_secondary = []

    for section_name in sections:
        section_lower = section_name.lower()

        # Check exact match
        if section_lower in required_sections:
            found_required.append(section_lower)
        elif section_lower in secondary_sections:
            found_secondary.append(section_lower)
        else:
            # Check partial matches
            for req in required_sections:
                if req in section_lower or section_lower in req:
                    if section_lower not in found_required:
                        found_required.append(section_lower)
                    break
            else:
                for sec in secondary_sections:
                    if sec in section_lower or section_lower in sec:
                        if section_lower not in found_secondary:
                            found_secondary.append(section_lower)
                        break

    required_matches = len(found_required)
    required_total = len(required_sections)
    secondary_matches = len(found_secondary)
    secondary_total = len(secondary_sections)

    # Compute weighted score
    weight_required = requirements.get("weight_required", 0.6)
    weight_secondary = requirements.get("weight_secondary", 0.2)

    required_score = (required_matches / max(required_total, 1)) * weight_required
    secondary_score = (secondary_matches / max(secondary_total, 1)) * weight_secondary

    # Base match score (before confidence adjustments)
    match_score = required_score + secondary_score

    # Confidence based on strength of match
    if required_matches >= max(2, required_total * 0.5):
        confidence = min(1.0, required_score / weight_required * 0.85)
    elif required_matches > 0:
        confidence = required_score / weight_required * 0.6
    else:
        confidence = secondary_score / max(weight_secondary, 0.01) * 0.4

    # Boost confidence for strong matches
    if match_score >= weight_required * 0.8:
        confidence = min(0.95, confidence + 0.1)
    elif match_score >= weight_required * 0.5:
        confidence = min(0.75, confidence + 0.05)

    return SectionMatchResult(
        query_name=query_name,
        match_score=round(float(match_score), 4),
        confidence=round(float(confidence), 4),
        required_matches=required_matches,
        required_total=required_total,
        secondary_matches=secondary_matches,
        secondary_total=secondary_total,
        sections_found=list(set(found_required + found_secondary)),
    )


def classify_by_sections(
    df: pd.DataFrame,
    query_name: str,
    text_col: str = "body_analysed",
    requirements: dict | None = None,
) -> pd.DataFrame:
    """Classify documents by section matching.

    This method extracts sections from the body_analysed text and matches
    against document-type-specific section requirements. Falls back to
    embedding similarity if the match score is inconclusive.

    Args:
        df: Document DataFrame to classify
        query_name: Name of the document type to match
        text_col: Column containing document text
        requirements: Optional custom section requirements

    Returns:
        DataFrame with classification results in columns:
        - section_match_score_<query>: Match score [0,1]
        - section_confidence_<query>: Confidence score [0,1]
        - sections_found_<query>: Comma-separated list of matched sections
        - section_required_matches_<query>: Number of required sections found

    """
    if query_name not in QUERY_SECTION_REQUIREMENTS and requirements is None:
        msg = f"Unknown query name: {query_name}. Must be one of: {list(QUERY_SECTION_REQUIREMENTS.keys())}"
        raise ValueError(msg)

    results_df = df.copy()

    scores = []
    confidences = []
    found_sections_list = []
    required_match_counts = []

    for _idx, row in df.iterrows():
        text = str(row.get(text_col, "") or "")
        sections = extract_sections(text)
        result = match_sections_to_requirements(
            sections,
            query_name,
            requirements=requirements,
        )

        scores.append(result.match_score)
        confidences.append(result.confidence)
        found_sections_list.append(",".join(sorted(set(result.sections_found))))
        required_match_counts.append(result.required_matches)

    # Add result columns
    results_df[f"section_match_score__{query_name}"] = scores
    results_df[f"section_confidence__{query_name}"] = confidences
    results_df[f"sections_found__{query_name}"] = found_sections_list
    results_df[f"section_required_matches__{query_name}"] = required_match_counts

    # Add binary prediction column (threshold 0.5 for section matching)
    threshold = 0.35  # Lower threshold since section matching is stringent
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
    if query_names is None:
        query_names = list(QUERY_SECTION_REQUIREMENTS.keys())

    results_df = df.copy()

    for query_name in query_names:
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
        section_scores,  # Trust section match
        0.5 * section_scores + 0.5 * embedding_scores,  # Blend for uncertain
    )

    confidence_adjusted = np.where(
        section_only,
        np.clip(
            section_scores * 1.15,
            0.4,
            0.95,
        ),  # Boost high-confidence section matches
        np.clip(
            (combined + section_scores) / 2,
            0.3,
            0.8,
        ),  # Moderate confidence for blends
    )

    return combined, confidence_adjusted


def get_section_stats_for_doc(
    text: str,
    query_name: str,
) -> dict[str, Any]:
    """Get detailed section matching statistics for a single document.

    Args:
        text: Document text to analyze
        query_name: Query name to match against

    Returns:
        Dict with sections found, match details, and confidence metrics

    """
    sections = extract_sections(text)
    requirements = QUERY_SECTION_REQUIREMENTS.get(query_name, {})
    result = match_sections_to_requirements(sections, query_name, requirements)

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


# Default queries for backward compatibility
DEFAULT_SECTION_QUERIES = list(QUERY_SECTION_REQUIREMENTS.keys())
