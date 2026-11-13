"""Document type pattern detection for clinical documents.

Detects specific document types by identifying characteristic patterns:
1. Report headers ( Radiology Report, Discharge Summary)
2. Section structure (Findings, Impression, etc.)
3. Document metadata patterns
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


def extract_document_type_headers(text: str) -> list[str]:
    """Extract document type headers from clinical text.

    Looks for standardized report headers like:
    - "Radiology Report"
    - "Discharge Summary"
    - "MDT Note"
    - "Pathology Report"
    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return []

    patterns = [
        r"(?i)(?:^|\n)\s*(Radiology\s*Report|Imaging\s*Report)",
        r"(?i)(?:^|\n)\s*(Discharge\s*Summary|Summary\s*Discharge)",
        r"(?i)(?:^|\n)\s*(MDT\s*Note|Multidisciplinary\s*Team)",
        r"(?i)(?:^|\n)\s*(Pathology\s*Report|Histopathology\s*Report)",
        r"(?i)(?:^|\n)\s*(clinic\s*letter|clinical\s*note)",
        r"(?i)(?:^|\n)\s*(Admission\s*Note|Consultation\s*Note)",
    ]

    headers = []
    for pattern in patterns:
        matches = re.findall(pattern, text)
        headers.extend([str(h).strip() for h in matches])

    return list(set(headers))


def score_by_document_type_headers(
    df: pd.DataFrame,
    query_name: str,
    aliases: list[str] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on document type headers.

    If a report header matches the expected type, scores higher.

    Args:
        df: Document DataFrame
        query_name: Query name for matching
        aliases: List of query aliases

    Returns:
        Dict with 'doctype_header_score' containing [0,1] scores

    """
    if aliases is None:
        aliases = []

    # Build expected headers from query and aliases
    all_text = f"{query_name} {' '.join(aliases)}".lower()

    type_patterns = {
        "radiology": ["Radiology Report", "Imaging Report"],
        "discharge": ["Discharge Summary", "Summary Discharge"],
        "liver_histology": ["Pathology Report", "Histopathology Report"],
    }

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))
        found_headers = extract_document_type_headers(text)

        score = 0.0
        for doc_type, expected_headers in type_patterns.items():
            if doc_type.lower() in all_text or any(
                p.lower() in text.lower() for p in expected_headers
            ):
                # Found matching header - boost score
                if any(h in found_headers for h in expected_headers):
                    score = max(score, 0.95)
                else:
                    score = max(score, 0.4)

        scores.append(score)

    return {"doctype_header_score": np.array(scores)}


def detect_report_format(text: str) -> dict[str, Any]:
    """Detect report format structure.

    Returns structured info about document layout.
    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return {
            "is_report": False,
            "has_section_structure": False,
            "section_count": 0,
            "sections_found": [],
            "likely_type": None,
        }

    sections = []

    # Section header patterns
    section_patterns = [
        (r"(?i)^(?:findings|results)[:\s]", "FINDINGS"),
        (r"(?i)^(?:impression|conclusion|assessment)[:\s]", "IMPRESSION"),
        (r"(?i)^(?:indication|reason)[:\s]", "INDICATION"),
        (r"^(?i)admission\s*date[:\s]", "ADMISSION DATE"),
        (r"^(?i)discharge\s*date[:\s]", "DISCHARGE DATE"),
        (r"(?i)^DIAGNOSIS[:\s]", "DIAGNOSIS"),
    ]

    lines = text.split("\n")
    for line in lines:
        if not line.strip():
            continue
        for pattern, section_name in section_patterns:
            if re.match(pattern, line):
                sections.append(section_name)
                break

    # Determine likely report type
    likely_type = None
    _radiology_keywords = ["FINDINGS", "IMPRESSION", "INDICATION", "RADIOLOGY"]
    discharge_keywords = ["ADMISSION DATE", "DISCHARGE DATE", "SUMMARY"]

    if all(k in sections for k in ["FINDINGS", "IMPRESSION"]):
        likely_type = "radiology"
    elif any(k in sections for k in discharge_keywords):
        likely_type = "discharge"

    return {
        "is_report": len(sections) >= 2,
        "has_section_structure": len(sections) >= 2,
        "section_count": len(sections),
        "sections_found": list(set(sections)),
        "likely_type": likely_type,
    }


def score_by_report_format(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on report format structure.

    Clinical reports have characteristic structures with sections.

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

    # Score based on section count and expected type
    scores = []
    query_lower = f"{query_name} {definition} {' '.join(aliases)}".lower()

    for info in format_info:
        if not info["is_report"]:
            scores.append(0.0)
            continue

        # Base score from section count
        score = min(info["section_count"] * 0.15, 0.6)

        # Boost if expected type matches
        likely_type = info.get("likely_type")
        if likely_type:
            for template_type in ["radiology", "discharge"]:
                if template_type in query_lower and likely_type == template_type:
                    score += 0.3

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

    Document descriptions often contain type indicators like:
    - "Radiology Report"
    - "Discharge Summary"
    """
    scores = []
    query_lower = query_name.lower()

    for _, row in df.iterrows():
        desc = str(row.get(desc_col, "")).lower()

        score = 0.0

        # Direct match in description
        if query_lower in desc:
            score = max(score, 0.8)

        # Partial keyword matching
        keywords = ["report", "summary", "letter", "note"]
        for kw in keywords:
            if kw in query_lower and kw in desc:
                score = max(score, 0.5)

        scores.append(score)

    return {"metadata_score": np.array(scores)}
