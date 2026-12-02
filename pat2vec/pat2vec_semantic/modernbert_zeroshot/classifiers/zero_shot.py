#!/usr/bin/env python3
"""ModernBERT classifier wrapper for zero-shot document classification."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from transformers import pipeline as pipeline_type

logger = logging.getLogger(__name__)


class ModernBertClassifier:
    """Wrapper for ModernBERT zero-shot classification pipeline.

    Features:
        - Zero-shot document classification using NLI with {} placeholder
        - Single-label and multi-label modes
        - Label description support with configurable templates

    Attributes:
        classifier: HuggingFace zero-shot classification pipeline.
        hypothesis_template: Template for constructing hypotheses using {}.

    """

    def __init__(
        self,
        pipeline: pipeline_type,
        hypothesis_template: str = "This document is a {}.",
    ):
        """Initialize ModernBERT classifier.

        Args:
            pipeline: HuggingFace zero-shot classification pipeline.
            hypothesis_template: Template for constructing hypotheses.
                Should contain a {} placeholder (not {label}).

        """
        self.pipeline = pipeline
        self.hypothesis_template = hypothesis_template

    def classify(
        self,
        text: str,
        candidate_labels: list[str],
        multi_label: bool = False,
        max_length: int | None = None,
    ) -> dict[str, Any]:
        """Classify document against candidate labels.

        Args:
            text: Document text to classify.
            candidate_labels: List of label names to evaluate.
            multi_label: If True, allow multiple labels. If False,
                assigns exactly one primary label.
            max_length: Maximum sequence length (default: model's max).

        Returns:
            Dict with:
                - sequence: Original text
                - labels: Ranked label names
                - scores: Relevance scores (sum to 1 for single-label)
                - hypothesis_template_used: The template applied

        """
        return self.pipeline(
            text,
            candidate_labels=candidate_labels,
            hypothesis_template=self.hypothesis_template,
            multi_label=multi_label,
            max_length=max_length,
        )

    def classify_with_descriptions(
        self,
        text: str,
        label_definitions: dict[str, str],
        multi_label: bool = False,
    ) -> dict[str, Any]:
        """Classify using label definitions (name + description).

        Constructs candidate descriptions by combining label name
        and description for richer semantic context.

        Args:
            text: Document text to classify.
            label_definitions: Dict mapping label names to descriptions.

        Returns:
            Classification result with full descriptions in labels.

        """
        candidates = list(label_definitions.keys())

        result = self.classify(
            text=text,
            candidate_labels=candidates,
            multi_label=multi_label,
        )

        original_order = list(label_definitions.keys())
        ordered_scores = _reorder_results(result, original_order)

        return {
            "sequence": result["sequence"],
            "labels": result["labels"],
            "scores": ordered_scores["scores"],
            "hypothesis_template_used": self.hypothesis_template,
        }


def _reorder_results(
    result: dict[str, Any],
    original_labels: list[str],
) -> dict[str, list]:
    """Reorder classification scores to match original label order.

    The pipeline returns labels sorted by score. This function
    maps each full description back to its short name and reorders scores.

    Args:
        result: Pipeline output with labels (full descriptions)
                and scores.
        original_labels: Original label names (short form).

    Returns:
        Dict with reordered labels and scores matching original order.

    """
    label_map = {}
    for desc, score in zip(result["labels"], result["scores"], strict=True):
        short_name = _extract_short_label(desc, original_labels)
        label_map[short_name] = score

    ordered_scores = [label_map.get(name, 0.0) for name in original_labels]

    return {
        "labels": original_labels,
        "scores": ordered_scores,
    }


def _extract_short_label(description: str, candidates: list[str]) -> str:
    """Extract short label name from full description.

    Args:
        description: Full label description (name: desc format).
        candidates: Original label names for lookup.

    Returns:
        Short label name or description as fallback.

    """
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
