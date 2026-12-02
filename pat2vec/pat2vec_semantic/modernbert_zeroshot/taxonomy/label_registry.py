"""Label registry for document classification taxonomy."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class LabelRegistry:
    """Manages a collection of document classification labels.

    Features:
        - Load labels from JSON files
        - Query by ID, name, or alias
        - Filter active/inactive labels
        - Traverse parent-child taxonomy

    Attributes:
        labels: Dict mapping label IDs to label definitions.
        label_id_map: Dict mapping label names/aliases to IDs.
        by_category: Dict mapping parent category IDs to child label IDs.

    """

    def __init__(self):
        """Initialize empty label registry."""
        self.labels: dict[str, dict[str, Any]] = {}
        self.label_id_map: dict[str, str] = {}
        self.by_category: dict[str, list[str]] = {}

    def add_label(self, label_def: dict[str, Any]) -> None:
        """Add a single label definition.

        Args:
            label_def: Label definition with keys like id, name,
                description, aliases, parent_id, active.

        Raises:
            ValueError: If required fields are missing.

        """
        if "id" not in label_def:
            msg = "Label definition must have 'id' field"
            raise ValueError(msg)

        label_id = label_def["id"]
        self.labels[label_id] = label_def

        if label_def.get("active", True):
            self._build_index(label_id)

    def _build_index(self, label_id: str) -> None:
        """Build search index for active label."""
        label = self.labels[label_id]

        name = label.get("name", "")
        if name:
            self.label_id_map[name.lower()] = label_id

        for alias in label.get("aliases", []):
            self.label_id_map[alias.lower()] = label_id

        parent_id = label.get("parent_id")
        if parent_id:
            if parent_id not in self.by_category:
                self.by_category[parent_id] = []
            self.by_category[parent_id].append(label_id)

    def load_from_json_file(self, filepath: str | Path) -> int:
        """Load labels from JSON file.

        File should contain a list of label definitions.

        Args:
            filepath: Path to JSON file.

        Returns:
            Number of labels loaded.

        """
        filepath = Path(filepath)
        if not filepath.exists():
            msg = f"Label file not found: {filepath}"
            raise FileNotFoundError(msg)

        with open(filepath, encoding="utf-8") as f:
            label_list = json.load(f)

        count = 0
        for label_def in label_list:
            self.add_label(label_def)
            count += 1

        logger.info(f"Loaded {count} labels from {filepath}")
        return count

    def load_from_json_string(self, json_str: str) -> int:
        """Load labels from JSON string.

        Args:
            json_str: JSON string containing label definitions.

        Returns:
            Number of labels loaded.

        """
        label_list = json.loads(json_str)
        count = 0
        for label_def in label_list:
            self.add_label(label_def)
            count += 1
        return count

    def get_label(self, identifier: str) -> dict[str, Any] | None:
        """Get label by ID or name.

        Args:
            identifier: Label ID or human-readable name.

        Returns:
            Label definition dict or None if not found.

        """
        if identifier in self.labels:
            return self.labels[identifier]

        lookup_key = identifier.lower()
        if lookup_key in self.label_id_map:
            label_id = self.label_id_map[lookup_key]
            return self.labels[label_id]

        return None

    def get_label_by_id(self, label_id: str) -> dict[str, Any] | None:
        """Get label by stable ID.

        Args:
            label_id: Label identifier.

        Returns:
            Label definition dict or None.

        """
        return self.labels.get(label_id)

    def search_labels(
        self,
        query: str,
        active_only: bool = True,
    ) -> list[dict[str, Any]]:
        """Search labels by name or description.

        Args:
            query: Search string (case-insensitive).
            active_only: If True, only return active labels.

        Returns:
            List of matching label definitions.

        """
        query_lower = query.lower()
        results = []

        for label in self.labels.values():
            if active_only and not label.get("active", True):
                continue

            name = (label.get("name") or "").lower()
            desc = (label.get("description") or "").lower()

            if query_lower in name or query_lower in desc:
                results.append(label)

        return results

    def get_active_labels(self) -> list[dict[str, Any]]:
        """Get all active labels.

        Returns:
            List of active label definitions.

        """
        return [label for label in self.labels.values() if label.get("active", True)]

    def get_label_names(self) -> list[str]:
        """Get all label names.

        Returns:
            List of human-readable label names.

        """
        return [label.get("name", "") for label in self.labels.values()]

    def to_dict(self) -> dict[str, Any]:
        """Convert registry to dictionary representation.

        Returns:
            Dict with labels and metadata.

        """
        return {
            "num_labels": len(self.labels),
            "active_labels": len(
                [label for label in self.labels.values() if label.get("active", True)],
            ),
            "categories": list(self.by_category.keys()),
            "labels": self.labels,
        }

    def get_children(self, parent_id: str) -> list[dict[str, Any]]:
        """Get child labels of a category.

        Args:
            parent_id: Parent category ID.

        Returns:
            List of child label definitions.

        """
        child_ids = self.by_category.get(parent_id, [])
        return [self.labels[cid] for cid in child_ids if cid in self.labels]
