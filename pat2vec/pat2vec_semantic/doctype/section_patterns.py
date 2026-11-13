"""Section header detection for document classification.

Extracts section headers from clinical text to score documents based on
structural patterns rather than keywords.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


def extract_section_headers(text: str) -> dict[str, list[str]]:
    """Extract section headers and content from clinical text.

    Handles various report formats including echocardiograms, discharge summaries,
    pathology reports, etc.
    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return {}

    patterns = [
        # Pathology/common clinical
        (r"^DIAGNOSIS[:\s]*$", "diagnosis"),
        (r"^FINAL DIAGNOSIS[:\s]*$", "final_diagnosis"),
        (r"^ADMISSION DATE[:\s]*$", "admission_date"),
        (r"^DISCHARGE DATE[:\s]*$", "discharge_date"),
        # Standard headers
        (r"^(Findings|Results)[:\s]*$", "findings"),
        (r"^(Impression|Conclusion|Assessment)[:\s]*$", "impression"),
        (r"^(Indication|Reason for study)[:\s]*$", "indication"),
        # Echocardiogram
        (r"^Left Ventricle[:\s]*$", "left_ventricle"),
        (r"^Right Ventricle[:\s]*$", "right_ventricle"),
        (r"^Atria[:\s]*$", "atria"),
        (r"^Mitral Valve[:\s]*$", "mitral_valve"),
        (r"^Tricuspid Valve[:\s]*$", "tricuspid_valve"),
    ]

    sections = {}
    lines = text.split("\n")
    current_section, content = None, []

    for line in lines:
        matched = False
        stripped_line = line.strip()

        for pattern, name in patterns:
            if re.match(pattern, line):
                if current_section and content:
                    sections[current_section] = list(set(content))
                current_section, content = name, [stripped_line]
                matched = True
                break

        if not matched and current_section and stripped_line:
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
) -> dict[str, np.ndarray]:
    """Score documents based on section header detection.

    Uses absolute thresholds instead of percentile normalization to preserve
    the semantic signal from structural patterns.

    Args:
        df: Document DataFrame
        query_name: Query name (for potential future expansion)
        definition: Query definition
        aliases: List of aliases
        config: Optional config

    Returns:
        Dict with 'section_score' containing [0,1] scores

    """
    if aliases is None:
        aliases = []

    # Count sections in each document
    section_counts = [
        len(extract_section_headers(str(row.get("body_analysed", ""))))
        for _, row in df.iterrows()
    ]

    # Absolute scoring with thresholds (no percentile normalization)
    # Clinical reports typically have multiple structured sections
    scores = []
    for count in section_counts:
        if count >= 4:
            score = 1.0  # 4+ sections = fully structured clinical report
        elif count == 3:
            score = 0.95  # Well-structured
        elif count == 2:
            score = 0.85  # Good structure
        elif count == 1:
            score = 0.6  # Limited structure (may be minimal report or clinical note)
        else:
            score = 0.0  # No sections detected

        scores.append(score)

    return {"section_score": np.array(scores, dtype=np.float32)}


def get_query_section_patterns(
    query_definition: str,
    aliases: list[str],
) -> dict[str, list]:
    """Generate section patterns based on query concept type."""
    all_text = f"{query_definition} {' '.join(aliases)}".lower()

    concept_templates = {
        "radiology": [("INDICATION",), ("FINDINGS",), ("IMPRESSION",)],
        "pathology": [("Specimen",), ("DIAGNOSIS",)],
        "discharge": [("Admission Date",), ("Discharge Date",), ("Final Diagnosis",)],
    }

    matched = {}
    for concept, patterns in concept_templates.items():
        words = all_text.split()
        if any(
            concept.lower() in words or concept[:3].lower() == word[:3]
            for word in words
            if len(word) > 2
        ):
            for p in patterns:
                section_name = p[0].lower().replace(" ", "_")
                matched[section_name] = [f"\\b{p[0]}\\b"]

    return matched


def score_by_section_coverage(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on coverage of expected sections."""
    if aliases is None:
        aliases = []

    expected_sections = get_query_section_patterns(definition, aliases)

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))
        found_sections = extract_section_headers(text)

        if not expected_sections:
            scores.append(0.0)
            continue

        matched = sum(
            1
            for section_name in expected_sections
            if any(
                re.search(pattern, "\n".join(lines), re.IGNORECASE)
                for lines in found_sections.values()
                for pattern in expected_sections[section_name]
            )
        )

        coverage = (
            min(matched / len(expected_sections), 1.0) if expected_sections else 0.0
        )
        score = coverage + (0.05 * len(found_sections))

        scores.append(min(score, 1.0))

    return {"section_coverage_score": np.array(scores, dtype=np.float32)}
