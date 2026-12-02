"""Hard negative sampling utilities for NLI training."""

from __future__ import annotations

import logging
import random
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .label_registry import LabelRegistry


logger = logging.getLogger(__name__)


class HardNegativeSampler:
    """Samples hard negatives for contrastive learning.

    Selects negative examples that are semantically similar
    to the positive example to make training more challenging.
    """

    def __init__(self, registry: LabelRegistry):
        """Initialize sampler with label registry.

        Args:
            registry: LabelRegistry containing label definitions.

        """
        self.registry = registry

    def sample_negatives(
        self,
        positive_description: str,
        n_samples: int = 2,
    ) -> list[str]:
        """Sample hard negative descriptions.

        Strategy:
            1. If positive has a parent category, sample from siblings
            2. Otherwise, sample from the same main category

        Args:
            positive_description: Positive label description.
            n_samples: Number of negatives to generate.

        Returns:
            List of negative description strings.

        """
        if not self.registry:
            return []

        all_active = self.registry.get_active_labels()

        if len(all_active) <= 1:
            return []

        negatives = []
        attempts = 0
        max_attempts = n_samples * 5

        while len(negatives) < n_samples and attempts < max_attempts:
            attempts += 1

            candidate = random.choice(all_active)

            if self._is_similar(positive_description, candidate):
                neg_desc = self._build_label_description(candidate)
                if neg_desc not in negatives:
                    negatives.append(neg_desc)

        return negatives[:n_samples]

    def sample_from_category(
        self,
        parent_id: str,
        exclude_ids: list[str] | None = None,
        n_samples: int = 2,
    ) -> list[str]:
        """Sample negatives from a specific category.

        Args:
            parent_id: Parent category ID.
            exclude_ids: Label IDs to exclude.
            n_samples: Number of samples.

        Returns:
            List of negative descriptions.

        """
        if exclude_ids is None:
            exclude_ids = []

        children = self.registry.get_children(parent_id)

        candidates = [c for c in children if c["id"] not in exclude_ids]

        if len(candidates) < n_samples:
            all_active = self.registry.get_active_labels()
            additional = [
                c
                for c in all_active
                if c["id"] not in exclude_ids and c["id"] != parent_id
            ]
            candidates.extend(additional)

        import random

        selected = random.sample(
            candidates,
            min(n_samples, len(candidates)),
        )

        return [self._build_label_description(c) for c in selected]

    def _is_similar(
        self,
        description: str,
        candidate: dict[str, Any],
    ) -> bool:
        """Check if candidate is semantically similar.

        Args:
            description: Positive label description.
            candidate: Candidate label definition.

        Returns:
            True if likely similar category.

        """
        import re

        desc_lower = description.lower()
        cand_name = (candidate.get("name") or "").lower()

        for pattern in [
            r"report",
            r"note",
            r"summary",
            r"description",
            r"examination",
        ]:
            if re.search(pattern, desc_lower) and re.search(pattern, cand_name):
                return True

        return False

    def _build_label_description(
        self,
        label: dict[str, Any],
    ) -> str:
        """Build full description for a label.

        Args:
            label: Label definition.

        Returns:
            Combined name and description string.

        """
        name = label.get("name", "unknown")
        desc_text = label.get("description", "")

        if desc_text:
            return f"{name}, which is {desc_text}"

        return name
