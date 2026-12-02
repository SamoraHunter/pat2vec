"""Label matching utilities for document classification."""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def normalize_label_name(name: str) -> str:
    """Normalize label name for comparison.

    Converts to lowercase, replaces special characters with underscores,
    and removes extra whitespace.

    Args:
        name: Original label name.

    Returns:
        Normalized label name.

    """
    if not name:
        return ""

    import re

    normalized = name.lower().strip()

    normalized = re.sub(r"[^a-z0-9\s_]", "_", normalized)

    normalized = re.sub(r"\s+", " ", normalized)

    normalized = re.sub(r"_+", "_", normalized)

    return normalized.strip("_")


def find_matching_labels(
    text: str,
    registry: Any,
    threshold: float = 0.8,
) -> list[tuple[str, float]]:
    """Find labels whose names match text content.

    Uses token-based similarity to detect when document text
    contains label-related terminology.

    Args:
        text: Document text to search.
        registry: LabelRegistry instance.
        threshold: Minimum similarity score (0-1).

    Returns:
        List of (label_id, score) tuples sorted by score.

    """
    from difflib import SequenceMatcher

    active_labels = registry.get_active_labels()

    matches = []

    for label in active_labels:
        name = label.get("name", "")
        normalized_name = normalize_label_name(name)

        text_normalized = normalize_label_name(text)

        if not normalized_name or not text_normalized:
            continue

        similarity = SequenceMatcher(
            None,
            normalized_name,
            text_normalized,
        ).ratio()

        if similarity >= threshold:
            matches.append((label["id"], similarity))

    matches.sort(key=lambda x: x[1], reverse=True)

    return matches


def resolve_label_from_text(
    text: str,
    registry: Any,
) -> str | None:
    """Try to match document text to a known label.

    Args:
        text: Document text or summary.
        registry: LabelRegistry instance.

    Returns:
        Resolved label ID or None if no clear match.

    """
    matches = find_matching_labels(text, registry, threshold=0.9)

    if not matches:
        return None

    best_label_id, score = matches[0]

    logger.debug(f"Resolved label '{best_label_id}' with confidence {score:.2f}")

    return best_label_id


def merge_similar_labels(
    labels: list[str],
    registry: Any,
) -> list[str]:
    """Remove duplicate or similar labels from list.

    Args:
        labels: List of label names.
        registry: LabelRegistry instance for reference.

    Returns:
        Deduplicated list of canonical label names.

    """
    seen_names = set()
    result = []

    for label_name in labels:
        normalized = normalize_label_name(label_name)

        if normalized not in seen_names:
            seen_names.add(normalized)
            result.append(label_name)

    return result
