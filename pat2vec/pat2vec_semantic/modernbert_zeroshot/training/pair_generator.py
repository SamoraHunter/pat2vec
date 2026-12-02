"""Training pair generation utilities."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .label_registry import LabelRegistry


logger = logging.getLogger(__name__)


def create_positive_pair(
    text: str,
    label_or_desc: str | dict,
    description: str | None = None,
) -> tuple[str, str] | None:
    """Create a positive (text, description) pair.

    Args:
        text: Document text.
        label_or_desc: Label ID or label definition dict.
        description: Optional explicit description.

    Returns:
        (text, full_description) tuple or None if invalid.

    """
    if not text or not text.strip():
        return None

    if isinstance(label_or_desc, dict):
        name = label_or_desc.get("name", "unknown")
        desc_text = label_or_desc.get("description", "")
        description = _build_description(name, desc_text)
    elif description:
        name = label_or_desc
        description = _build_description(name, description)
    else:
        description = f"A {label_or_desc} document."

    return (text.strip(), description)


def create_nli_sample(
    text: str,
    label_def: dict[str, Any],
    is_entailment: bool = True,
) -> dict[str, str]:
    """Create an NLI training sample.

    Args:
        text: Document text.
        label_def: Label definition with name and description.
        is_entailment: If True, positive example; else negative.

    Returns:
        Sample dict with premise, hypothesis, and label.

    """
    name = label_def.get("name", "unknown")
    desc_text = label_def.get("description", "")
    full_description = _build_description(name, desc_text)

    hypothesis = f"This document is a {full_description}."

    return {
        "premise": text.strip(),
        "hypothesis": hypothesis,
        "label": "entailment" if is_entailment else "not_entailment",
    }


def _build_description(name: str, description: str) -> str:
    """Build descriptive label text.

    Combines name and description for richer semantic context.

    Args:
         name: Label name.
         description: Label description.

    Returns:
         Combined description string.

    """
    if description:
        return f"{name}, which is {description}"

    return name


def generate_hard_negative(
    label_def: dict[str, Any],
    registry: LabelRegistry,
) -> str | None:
    """Generate a hard negative example for contrastive learning.

    Args:
        label_def: Positive label definition.
        registry: Label registry for reference.

    Returns:
        Hard negative description or None if none available.

    """
    parent_id = label_def.get("parent_id")
    if not parent_id:
        return None

    siblings = registry.get_children(parent_id)

    other_labels = [s for s in siblings if s["id"] != label_def.get("id")]

    if not other_labels:
        categories = list(registry.by_category.keys())
        for cat_id in categories:
            if cat_id != parent_id:
                siblings = registry.get_children(cat_id)
                if siblings:
                    other_labels = siblings
                    break

    if not other_labels:
        return None

    import random

    selected = random.choice(other_labels)

    name = selected.get("name", "unknown")
    desc = selected.get("description", "")

    return _build_description(name, desc)
