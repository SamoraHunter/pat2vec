"""Label loading utilities for document classification taxonomy."""

from __future__ import annotations

import json
from pathlib import Path


def load_standard_labels() -> list[dict[str, Any]]:
    """Load standard medical document label definitions.

    Returns:
        List of label definitions with id, name, description,
        aliases, parent_id, and active fields.

    """
    return [
        {
            "id": "discharge_summary",
            "name": "Hospital Discharge Summary",
            "description": (
                "A clinical document prepared when a patient leaves hospital, "
                "summarising the admission, diagnoses, treatment, clinical progress, "
                "medications and follow-up arrangements."
            ),
            "aliases": [
                "Discharge Letter",
                "Hospital Discharge Note",
                "Discharge Report",
            ],
            "parent_id": "clinical_document",
            "active": True,
        },
        {
            "id": "radiology_report",
            "name": "Radiology Report",
            "description": (
                "A report documenting the findings and interpretation of a diagnostic "
                "imaging examination such as an MRI, CT scan, ultrasound or X-ray."
            ),
            "aliases": [
                "Imaging Report",
                "MRI Report",
                "CT Report",
                "X-ray Report",
            ],
            "parent_id": "diagnostic_report",
            "active": True,
        },
        {
            "id": "pathology_report",
            "name": "Pathology Report",
            "description": (
                "A report documenting the examination of tissue or fluid samples "
                "to diagnose disease, including gross description, microscopic "
                "findings, and diagnostic conclusions."
            ),
            "aliases": [
                "Biopsy Report",
                "Histopathology Report",
                "Cytopathology Report",
            ],
            "parent_id": "diagnostic_report",
            "active": True,
        },
        {
            "id": "lab_report",
            "name": "Laboratory Report",
            "description": (
                "A report documenting laboratory test results including blood counts, "
                "chemistry panels, microbial cultures, and other diagnostic tests."
            ),
            "aliases": [
                "Lab Results",
                "Blood Test Report",
                "Diagnostic Lab Report",
            ],
            "parent_id": "diagnostic_report",
            "active": True,
        },
        {
            "id": "referral_letter",
            "name": "Referral Letter",
            "description": (
                "A letter from a primary care provider to a specialist requesting "
                "clinical consultation or transfer of care, including patient history "
                "and reason for referral."
            ),
            "aliases": [
                "Referral Note",
                "Specialist Referral",
                "Consultation Request",
            ],
            "parent_id": "clinical_document",
            "active": True,
        },
        {
            "id": "consultation_note",
            "name": "Clinical Consultation Note",
            "description": (
                "A note documenting a specialist consultation, including patient "
                "assessment, differential diagnosis, and management recommendations."
            ),
            "aliases": [
                "Specialist Note",
                "Consultation Report",
                "Referral Follow-up Note",
            ],
            "parent_id": "clinical_document",
            "active": True,
        },
        {
            "id": "prescription",
            "name": "Prescription",
            "description": (
                "A written or electronic order for medication including drug name, "
                "dose, route, frequency, and duration of therapy."
            ),
            "aliases": [
                "Medication Order",
                "Drug Prescription",
                "Pharmacy Prescription",
            ],
            "parent_id": "clinical_document",
            "active": True,
        },
        {
            "id": "operative_report",
            "name": "Operative Report",
            "description": (
                "A detailed account of a surgical procedure including pre-operative "
                "diagnosis, operative findings, procedure steps, and post-operative "
                "condition."
            ),
            "aliases": [
                "Surgical Report",
                "Operation Note",
                "Surgeon's Report",
            ],
            "parent_id": "clinical_document",
            "active": True,
        },
    ]


def save_labels_to_json(
    labels: list[dict[str, Any]],
    filepath: str | Path,
) -> None:
    """Save label definitions to JSON file.

    Args:
        labels: List of label definition dictionaries.
        filepath: Output file path.

    """
    filepath = Path(filepath)
    filepath.parent.mkdir(parents=True, exist_ok=True)

    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(labels, f, indent=2)


def load_labels_from_json(filepath: str | Path) -> list[dict[str, Any]]:
    """Load label definitions from JSON file.

    Args:
        filepath: Path to JSON file containing labels.

    Returns:
        List of label definition dictionaries.

    """
    with open(filepath, encoding="utf-8") as f:
        return json.load(f)
