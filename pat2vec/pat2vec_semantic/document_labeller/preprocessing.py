"""Document preprocessing utilities."""

from __future__ import annotations


def normalize_whitespace(text: str) -> str:
    """Normalize whitespace in text."""
    if not isinstance(text, str):
        return ""

    import re

    text = text.strip()
    return re.sub(r"\s+", " ", text)


def truncate_text(text: str, max_length: int = 8000) -> str:
    """Truncate text to maximum length."""
    if not isinstance(text, str):
        return ""

    if len(text) <= max_length:
        return text

    return text[:max_length] + "..."


def clean_document_text(
    text,
    max_length: int = 8000,
    min_length: int = 50,
) -> str | None:
    """Clean and validate document text."""
    if not isinstance(text, str):
        return None

    text = text.strip()

    if len(text) < min_length:
        return None

    text = normalize_whitespace(text)
    text = truncate_text(text, max_length)

    if len(text) < min_length:
        return None

    return text


def normalize_document_description(desc) -> str:
    """Normalize document descriptions to canonical forms."""
    if not isinstance(desc, str):
        return ""

    desc = desc.lower().strip()

    clinical_note_variants = [
        "clinical note",
        "clinical notes",
        "clinical note chunk",
    ]

    for variant in clinical_note_variants:
        if desc == variant or desc.startswith(variant + " "):
            return "clinical note"

    return desc
