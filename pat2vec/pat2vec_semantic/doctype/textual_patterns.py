"""Textual pattern detection for clinical documents.

Detects domain-specific patterns:
1. Clinical terminology (medications, procedures)
2. Temporal markers (dates, time periods)
3. Medical abbreviations and acronyms
4. Measurement patterns
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


# Clinical concept patterns
CLINICAL_PATTERNS = {
    "medication": [
        r"\b(?:paracetamol|aspirin|ibuprofen|amoxicillin|prednisolone)\b",
        r"\b\d+(?:\.\d+)?\s*(?:mg|g|ml|mcg)\b",
        r"\b(?:oral|intravenous|intramuscular|topical)\b",
    ],
    "procedure": [
        r"(?i)(?:Biopsy|Resection|Lavage|Incision|Drainage)",
        r"(?i)(?:CT\s*scan|MRI\s*(?:scan)?|X[-\s]?ray|Ultrasound)",
        r"\b(?:operation|surgery|procedure)\b",
    ],
    "liver": [
        r"(?i)(?:liver|hepatic|portal|choledochal)",
        r"(?i)(?:ALT|AST|ALP|GGT|bilirubin|albumin)",
        r"\b(?:cirrhosis|fibrosis|steatosis|hemangioma)\b",
    ],
    "discharge": [
        r"(?i)(?:discharge\s*(?:date|summary))",
        r"(?i)(?:admission\s*(?:date|note))",
        r"\b(?:follow[-\s]?up|outpatient)\b",
    ],
}


def count_clinical_patterns(text: str) -> dict[str, int]:
    """Count matches for each clinical pattern category."""
    counts = {}

    if not isinstance(text, str) or len(text.strip()) == 0:
        return dict.fromkeys(CLINICAL_PATTERNS.keys(), 0)

    for category, patterns in CLINICAL_PATTERNS.items():
        match_count = sum(len(re.findall(p, text)) for p in patterns)
        counts[category] = match_count

    return counts


def score_by_clinical_patterns(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
) -> dict[str, np.ndarray]:
    """Score documents based on clinical content patterns.

    Documents for specific types contain characteristic medical terms:
    - Radiology: imaging terms (CT, MRI, X-ray)
    - Discharge: admission/discharge dates
    - Liver histology: liver-specific markers

    Args:
        df: Document DataFrame
        query_name: Query name
        definition: Query definition text

    Returns:
        Dict with 'clinical_pattern_score' containing normalized scores

    """
    query_lower = f"{query_name} {definition}".lower()

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))

        counts = count_clinical_patterns(text)

        # Score based on clinical content density
        total_pattern_count = sum(counts.values())

        # Base score from pattern abundance
        base_score = min(total_pattern_count * 0.05, 0.7)

        # Boost for domain-specific patterns if matching query type
        query_type_patterns = []
        if "radiology" in query_lower or "imaging" in query_lower:
            query_type_patterns.extend(["procedure", "medication"])
        elif "discharge" in query_lower:
            query_type_patterns.extend(["discharge"])
        elif "liver" in query_lower or "histology" in query_lower:
            query_type_patterns.extend(["liver"])

        for pattern_type in query_type_patterns:
            if counts.get(pattern_type, 0) > 2:
                base_score += 0.15

        scores.append(min(base_score, 1.0))

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"clinical_pattern_score": np.clip(normalized_scores, 0.0, 1.0)}


def detect_temporal_markers(text: str) -> dict[str, Any]:
    """Detect temporal markers in text.

    Returns info about date/time patterns found.
    """
    if not isinstance(text, str):
        return {"dates_found": [], "date_count": 0}

    # Date pattern (DD/MM/YYYY or YYYY-MM-DD)
    date_patterns = [
        r"\d{2}/\d{2}/\d{4}",  # DD/MM/YYYY
        r"\d{4}-\d{2}-\d{2}",  # YYYY-MM-DD
        r"\d{2}\.\d{2}\.\d{4}",  # DD.MM.YYYY
    ]

    all_dates = []
    for pattern in date_patterns:
        matches = re.findall(pattern, text)
        all_dates.extend(matches)

    return {
        "dates_found": list(set(all_dates)),
        "date_count": len(set(all_dates)),
    }


def score_by_temporal_density(
    df: pd.DataFrame,
    query_name: str,
) -> dict[str, np.ndarray]:
    """Score documents based on temporal marker density.

    Clinical reports have many dates (admission, discharge, test dates).

    Args:
        df: Document DataFrame
        query_name: Query name

    Returns:
        Dict with 'temporal_score' containing normalized scores [0,1]

    """
    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))

        temporal_info = detect_temporal_markers(text)

        # Clinical reports typically have 3-10 dates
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


def extract_medical_abbreviations(text: str) -> list[str]:
    """Extract common medical abbreviations."""
    if not isinstance(text, str):
        return []

    # Common medical abbreviations
    abbr_patterns = [
        r"\b(?:PRN|PRN|NPO|N/A)\b",
        r"\b(?:BMP|CMP|LFT|RFT|CBC|WBC|RBC|Hgb|Hct)\b",
        r"\b(?:ED|ICU|ITU|HDU)\b",
        r"\b(?:GMT|BST|UTC)\b",  # Time zones
    ]

    abbreviations = []
    for pattern in abbr_patterns:
        matches = re.findall(pattern, text)
        abbreviations.extend(matches)

    return list(set(abbreviations))


def score_by_medical_abbreviations(
    df: pd.DataFrame,
    query_name: str,
) -> dict[str, np.ndarray]:
    """Score documents based on medical abbreviation density.

    Medical reports contain many standardized abbreviations.

    Args:
        df: Document DataFrame
        query_name: Query name

    Returns:
        Dict with 'abbr_score' containing normalized scores [0,1]

    """
    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))

        abbreviations = extract_medical_abbreviations(text)

        abbr_density = len(abbreviations)

        if abbr_density == 0:
            score = 0.0
        elif abbr_density < 2:
            score = 0.1
        elif abbr_density < 5:
            score = 0.3 + (abbr_density - 2) * 0.1
        else:
            score = min(0.6 + (abbr_density - 5) * 0.08, 0.9)

        scores.append(score)

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"abbr_score": np.clip(normalized_scores, 0.0, 1.0)}


def score_by_section_consistency(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on section header consistency with expected structure.

    Different document types have characteristic sections:
    - Radiology: INDICATION, FINDINGS, IMPRESSION
    - Discharge: ADMISSION/DISCHARGE DATE, FINAL DIAGNOSIS

    Args:
        df: Document DataFrame
        query_name: Query name
        definition: Query definition text
        aliases: List of query aliases

    Returns:
        Dict with 'section_consistency_score' containing [0,1] scores

    """
    if aliases is None:
        aliases = []

    # Expected sections by document type
    expected_sections = {
        "radiology": ["INDICATION", "FINDINGS", "IMPRESSION"],
        "pathology": ["SPECIMEN", "DIAGNOSIS"],
        "discharge": ["ADMISSION DATE", "DISCHARGE DATE", "FINAL DIAGNOSIS"],
    }

    scores = []
    query_lower = f"{query_name} {definition} {' '.join(aliases)}".lower()

    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))

        # Get found sections
        sections_found = set()
        lines = text.split("\n")
        for line in lines:
            line_upper = line.upper().strip()

            if re.match(r"^(?:INDICATION|FINDINGS|IMPRESSION):", line_upper):
                sections_found.add("RADIOLOGY_SECTIONS")
            elif re.match(
                r"^(?:ADMISSION\s*DATE|DISCHARGE\s*DATE|FINAL\s*DIAGNOSIS)[:\s]",
                line_upper,
            ):
                sections_found.add("DISCHASE_SECTIONS")

        # Calculate consistency score
        score = 0.0

        for doc_type in expected_sections:
            if any(dt.lower() in query_lower for dt in [doc_type]):
                if len(sections_found) > 0:
                    score += 0.5 + (len(sections_found) - 1) * 0.2
                else:
                    score += 0.1

        scores.append(min(score, 1.0))

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"section_consistency_score": np.clip(normalized_scores, 0.0, 1.0)}
