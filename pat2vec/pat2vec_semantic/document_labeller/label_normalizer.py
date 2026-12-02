"""Label normalization utilities for mapping fine-grained labels to coarse categories."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pandas as pd


def normalize_document_description(desc: str) -> str:
    """Normalize document descriptions to canonical coarse-level forms.

    Extracts the top-level category from fine-grained label names by:

    1. Removing technical prefixes (e.g., "aomrc_", "icu_")
    2. Converting snake_case to formatted text
    3. Mapping specific labels to general categories

    Args:
        desc: Document description string (e.g., "aomrc_clinicalsummary_ft")

    Returns:
        Normalized coarse category (e.g., "Clinical Summary")

    """
    if not isinstance(desc, str):
        return ""

    original = desc
    desc = desc.lower().strip()

    # Common prefix patterns to remove
    prefixes_to_remove = [
        "aomrc_",
        "icu_",
        "md_",
        "dr_",
        "mr_",
        "ms_",
        "mrs_",
        "miss_",
    ]

    for prefix in prefixes_to_remove:
        if desc.startswith(prefix):
            desc = desc[len(prefix) :]
            break

    # Remove only specific technical suffixes that are clearly extra
    # Keep _summary, _report etc. as they're meaningful parts of label names
    suffix_pattern = r"_+(ft|epr)$"
    desc_stem = re.sub(suffix_pattern, "", desc)

    # Special handling: if "clinicalsummary" appears without space, add one
    if "clinicalsummary" in desc_stem:
        desc_stem = desc_stem.replace("clinicalsummary", "clinical summary")

    # Convert snake_case to spaces and title case
    result = " ".join(
        word.capitalize() if len(word) > 0 else ""
        for word in desc_stem.replace("_", " ").split()
    ).strip()

    # Normalize common clinical document types to canonical names
    label_mapping = {
        "clinical note": "Clinical Note",
        "clinical notes": "Clinical Note",
        "clinical summary": "Clinical Summary",
        "discharge summary": "Discharge Summary",
        "consultation letter": "Consultation Letter",
        "referral letter": "Referral Letter",
        "progress note": "Progress Note",
        "nursing note": "Nursing Note",
        "nursing notes": "Nursing Note",
        "nursing shift note": "Nursing Shift Note",
        "nursing progress note": "Nursing Progress Note",
        "radiology report": "Radiology Report",
        "ct scan report": "CT Scan Report",
        "mri report": "MRI Report",
        "echo report": "Echocardiogram Report",
        "echocardiogram report": "Echocardiogram Report",
        "pathology report": "Pathology Report",
        "biopsy report": "Biopsy Report",
        "lab report": "Laboratory Report",
        "blood test report": "Blood Test Report",
        "diagnostic lab report": "Laboratory Report",
        "prescription": "Prescription",
        "medication order": "Prescription",
        "operative report": "Operative Report",
        "surgical report": "Operative Report",
        "discharge letter": "Discharge Summary",
        "hospital discharge note": "Discharge Summary",
        "specialist note": "Consultation Letter",
        "consultation report": "Consultation Letter",
    }

    # Try to match normalized description
    if result in label_mapping:
        return label_mapping[result]

    # Check for partial matches (contains relationship)
    for key, value in label_mapping.items():
        if result in key or key in result:
            return value

    # If no mapping found, return the processed text
    return result or original.strip().title()


def get_label_hierarchy(labels: list[str] | None = None) -> dict[str, str]:
    """Get label hierarchy mapping fine-grained to coarse labels.

    Args:
        labels: Optional list of labels to include. If None, uses common labels.

    Returns:
        Dict mapping {fine_grained_label: coarse_category}

    """
    base_mapping = {
        "aomrc_clinicalsummary_ft": "Clinical Summary",
        "icu discharge summary": "Discharge Summary",
        "discharge summary": "Discharge Summary",
        "clinical note": "Clinical Note",
        "consultation letter": "Consultation Letter",
        "nursing note": "Nursing Note",
        "radiology report": "Radiology Report",
        "pathology report": "Pathology Report",
        "lab report": "Laboratory Report",
        "prescription": "Prescription",
    }

    if labels is None:
        return base_mapping

    # Filter to only requested labels
    return {k: v for k, v in base_mapping.items() if k in labels}


def infer_coarse_label(desc: str) -> str:
    """Infer the coarse category from a fine-grained label.

    Args:
        desc: Fine-grained document description

    Returns:
        Coarse label category

    """
    normalized = normalize_document_description(desc)

    # Check for clinical documents
    clinical_keywords = [
        "clinical",
        "consultation",
        "note",
        "progress",
        "visit",
        "assessment",
        "planning",
    ]

    if any(kw in normalized.lower() for kw in clinical_keywords):
        return "Clinical Note"

    # Check for discharge-related
    discharge_keywords = ["discharge", "handover", "summary"]
    if any(kw in normalized.lower() for kw in discharge_keywords):
        return "Discharge Summary"

    # Check for nursing
    nursing_keywords = ["nursing", "shift", "care plan"]
    if any(kw in normalized.lower() for kw in nursing_keywords):
        return "Nursing Note"

    # Check for diagnostic reports
    diagnostic_keywords = [
        "radiology",
        "ct scan",
        "mri",
        "x-ray",
        "ultrasound",
        "lab",
        "pathology",
        "biopsy",
        "echo",
        "echocardiogram",
    ]

    if any(kw in normalized.lower() for kw in diagnostic_keywords):
        return "Diagnostic Report"

    # Default
    return normalized


def normalize_labels_in_dataframe(
    df: pd.DataFrame,
    column: str = "document_description",
) -> pd.Series:
    """Normalize all labels in a DataFrame column.

    Args:
        df: Input DataFrame
        column: Column name to normalize

    Returns:
        Series with normalized labels

    """
    return df[column].apply(normalize_document_description)
