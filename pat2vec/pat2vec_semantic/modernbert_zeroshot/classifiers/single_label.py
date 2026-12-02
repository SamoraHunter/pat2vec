#!/usr/bin/env python3
"""Single-label classification wrapper for ModernBERT."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from transformers import pipeline as pipeline_type

logger = logging.getLogger(__name__)


def classify_single(
    text: str,
    candidate_labels: list[str],
    pipeline: pipeline_type,
    hypothesis_template: str = "This document is a {}.",
) -> dict[str, Any]:
    """Classify document with exactly one predicted label.

    Args:
        text: Document text to classify.
        candidate_labels: List of possible label names.
        pipeline: ModernBERT zero-shot classification pipeline.
        hypothesis_template: Template for constructing hypotheses using {} placeholder.

    Returns:
        Dict with:
            - predicted_label: Most likely single label
            - score: Confidence score (0-1)
            - all_scores: Scores for all candidates
            - ranked_labels: All labels sorted by score

    """
    result = pipeline(
        text,
        candidate_labels=candidate_labels,
        hypothesis_template=hypothesis_template,
        multi_label=False,
    )

    predicted_label = result["labels"][0]
    score = float(result["scores"][0])

    all_scores = [
        {"label": label, "score": float(score_val)}
        for label, score_val in zip(result["labels"], result["scores"], strict=True)
    ]

    return {
        "predicted_label": predicted_label,
        "score": score,
        "all_scores": all_scores,
        "ranked_labels": result["labels"],
    }


def classify_single_with_descriptions(
    text: str,
    label_definitions: dict[str, str],
    pipeline: pipeline_type,
    hypothesis_template: str = "This document is a {}.",
) -> dict[str, Any]:
    """Classify using label name + description combinations."""
    logger.debug(f"Single-label classification starting for text length {len(text)}")

    candidate_labels = list(label_definitions.keys())
    logger.debug(
        f"Evaluating {len(candidate_labels)} candidate labels: {candidate_labels}",
    )

    result = pipeline(
        text,
        candidate_labels=candidate_labels,
        hypothesis_template=hypothesis_template,
        multi_label=False,
    )

    original_names = list(label_definitions.keys())
    ordered_scores = _reorder_to_original_order(result, original_names)

    logger.debug(f"Classification complete. Top label: {ordered_scores['labels'][0]}")

    return {
        "predicted_label": ordered_scores["labels"][0],
        "score": float(ordered_scores["scores"][0]),
        "all_scores": [
            {"label": label, "score": float(score_val)}
            for label, score_val in zip(
                ordered_scores["labels"],
                ordered_scores["scores"],
                strict=True,
            )
        ],
        "ranked_labels": ordered_scores["labels"],
    }


def _reorder_to_original_order(
    result: dict[str, Any],
    original_names: list[str],
) -> dict[str, list]:
    label_map = {}
    for desc, score in zip(result["labels"], result["scores"], strict=True):
        short_name = _extract_short_label(desc, original_names)
        label_map[short_name] = score

    ordered_scores = [label_map.get(name, 0.0) for name in original_names]

    return {
        "labels": original_names,
        "scores": ordered_scores,
    }


def _extract_short_label(description: str, candidates: list[str]) -> str:
    if not description:
        return "unknown"

    parts = description.split(":", 1)
    if len(parts) >= 2:
        short_name = parts[0].strip()
        if short_name in candidates:
            return short_name

    for candidate in candidates:
        if candidate in description:
            return candidate

    return description[:50]
