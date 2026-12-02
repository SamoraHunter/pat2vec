#!/usr/bin/env python3
"""Multi-label classification wrapper for ModernBERT."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from transformers import pipeline as pipeline_type

logger = logging.getLogger(__name__)


def classify_multi(
    text: str,
    candidate_labels: list[str],
    pipeline: pipeline_type,
    hypothesis_template: str = "This document is a {}.",
    threshold: float = 0.5,
) -> dict[str, Any]:
    """Classify document with multiple possible labels.

    Each label is evaluated independently using entailment vs not-entailment
    scoring. Labels above the threshold are included in predictions.

    Args:
        text: Document text to classify.
        candidate_labels: List of possible label names.
        pipeline: ModernBERT zero-shot classification pipeline.
        hypothesis_template: Template for constructing hypotheses using {} placeholder.
        threshold: Minimum score for a label to be included in predictions.

    Returns:
        Dict with:
            - predicted_labels: Labels meeting or exceeding threshold
            - scores: Corresponding scores
            - all_scores: Scores for all candidates
            - rejected_labels: Labels below threshold

    """
    result = pipeline(
        text,
        candidate_labels=candidate_labels,
        hypothesis_template=hypothesis_template,
        multi_label=True,
    )

    labels = result["labels"]
    scores = result["scores"]

    predicted_labels = []
    predicted_scores = []
    rejected_labels = []
    rejected_scores = []

    for label, score in zip(labels, scores, strict=True):
        if score >= threshold:
            predicted_labels.append(label)
            predicted_scores.append(float(score))
        else:
            rejected_labels.append(label)
            rejected_scores.append(float(score))

    all_scores = [
        {"label": label, "score": float(score_val)}
        for label, score_val in zip(labels, scores, strict=True)
    ]

    return {
        "predicted_labels": predicted_labels,
        "scores": predicted_scores,
        "all_scores": all_scores,
        "rejected_labels": rejected_labels,
        "rejected_scores": rejected_scores,
        "threshold_used": threshold,
    }


def classify_multi_with_descriptions(
    text: str,
    label_definitions: dict[str, str],
    pipeline: pipeline_type,
    hypothesis_template: str = "This document is a {}.",
    threshold: float = 0.5,
) -> dict[str, Any]:
    """Classify using label name + description combinations."""
    logger.debug(f"Multi-label classification starting for text length {len(text)}")

    candidates = list(label_definitions.keys())
    logger.debug(
        f"Evaluating {len(candidates)} candidate labels with threshold {threshold}",
    )

    result = pipeline(
        text,
        candidate_labels=candidates,
        hypothesis_template=hypothesis_template,
        multi_label=True,
    )

    original_names = list(label_definitions.keys())
    ordered_scores = _reorder_to_original_order(result, original_names)

    predicted_labels = []
    predicted_scores = []

    for label, score in zip(
        ordered_scores["labels"],
        ordered_scores["scores"],
        strict=True,
    ):
        if score >= threshold:
            predicted_labels.append(label)
            predicted_scores.append(float(score))

    logger.debug(
        f"Classification complete. {len(predicted_labels)} labels passed threshold",
    )

    return {
        "predicted_labels": predicted_labels,
        "scores": predicted_scores,
        "all_scores": [
            {"label": label, "score": float(score_val)}
            for label, score_val in zip(
                ordered_scores["labels"],
                ordered_scores["scores"],
                strict=True,
            )
        ],
        "threshold_used": threshold,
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
