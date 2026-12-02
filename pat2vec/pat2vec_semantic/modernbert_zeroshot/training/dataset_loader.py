"""Training dataset loading utilities for ModernBERT fine-tuning."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import pandas as pd


logger = logging.getLogger(__name__)


class NVIDatasetLoader:
    """Loads and prepares NLI-style training datasets.

    Supports:
        - Direct document-description pairs (positive examples)
        - Negative sampling for contrastive learning
        - Hard negative selection from similar categories

    Attributes:
        positive_pairs: List of (text, description, entailment) tuples.
        label_registry: LabelRegistry instance for reference.

    """

    def __init__(self):
        """Initialize dataset loader."""
        self.positive_pairs: list[tuple[str, str]] = []
        self.negative_triplets: list[tuple[str, str, str]] = []
        self.label_registry: Any | None = None

    def load_from_dataframe(
        self,
        df: pd.DataFrame,
        text_column: str = "body_analysed",
        label_column: str = "label",
        desc_column: str | None = None,
    ) -> int:
        """Load training data from DataFrame.

        Args:
            df: DataFrame with documents and labels.
            text_column: Column containing document text.
            label_column: Column containing document type labels.
            desc_column: Optional column with labels' descriptions.

        Returns:
            Number of positive pairs created.

        """
        if text_column not in df.columns:
            msg = f"Text column '{text_column}' not found"
            raise ValueError(msg)

        if label_column not in df.columns:
            msg = f"Label column '{label_column}' not found"
            raise ValueError(msg)

        from .pair_generator import PairGenerator

        generator = PairGenerator()

        positive_pairs = []
        for _, row in df.iterrows():
            text = str(row.get(text_column, ""))
            label = row[label_column]

            description = None
            if desc_column and desc_column in df.columns:
                description = row.get(desc_column)

            pair = generator.create_positive_pair(text, label, description)
            if pair:
                positive_pairs.append(pair)

        self.positive_pairs.extend(positive_pairs)

        logger.info(f"Loaded {len(positive_pairs)} positive pairs")

        return len(positive_pairs)

    def load_from_json_file(self, filepath: str | Path) -> int:
        """Load NLI-style pairs from JSON file.

        Expected format:
            [
                {
                    "text": "...",
                    "description": "...",
                    "label": "entailment"
                },
                ...
            ]

        Args:
            filepath: Path to JSON file.

        Returns:
            Number of pairs loaded.

        """
        filepath = Path(filepath)
        if not filepath.exists():
            msg = f"File not found: {filepath}"
            raise FileNotFoundError(msg)

        with open(filepath, encoding="utf-8") as f:
            data = json.load(f)

        count = 0
        for item in data:
            text = item.get("text", "")
            description = item.get("description", "")

            if text and description:
                item.get("label", "entailment")
                self.positive_pairs.append((text, description))
                count += 1

        logger.info(f"Loaded {count} NLI pairs from {filepath}")

        return count

    def add_negative_samples(
        self,
        num_negatives_per_positive: int = 2,
    ) -> None:
        """Generate negative samples from positive pairs.

        Uses hard negative sampling - selects labels that are
        semantically similar to the correct label.

        Args:
            num_negatives_per_positive: Negative samples per positive.

        """
        if not self.positive_pairs or not self.label_registry:
            logger.warning("No positive pairs or registry available")
            return

        from .negative_sampler import HardNegativeSampler

        sampler = HardNegativeSampler(self.label_registry)

        for text, positive_desc in self.positive_pairs:
            negative_descriptions = sampler.sample_negatives(
                positive_desc,
                num_negatives_per_positive,
            )

            for neg_desc in negative_descriptions:
                triplet = (text, positive_desc, neg_desc)
                self.negative_triplets.append(triplet)

        logger.info(f"Generated {len(self.negative_triplets)} negative triplets")

    def get_formatted_examples(
        self,
        use_hypothesis_template: bool = True,
    ) -> list[dict[str, str]]:
        """Format examples for model training.

        Args:
            use_hypothesis_template: If True, wraps descriptions
                with hypothesis template.

        Returns:
            List of sample dicts with premise, hypothesis, label.

        """
        samples = []

        for text, description in self.positive_pairs:
            premise = text
            if use_hypothesis_template:
                hypothesis = f"This document is a {description}."
            else:
                hypothesis = description

            samples.append(
                {
                    "premise": premise,
                    "hypothesis": hypothesis,
                    "label": "entailment",
                },
            )

        return samples

    def get_train_test_split(
        self,
        test_size: float = 0.2,
        random_state: int = 42,
    ) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
        """Split examples into train/test sets.

        Args:
            test_size: Fraction of data for testing.
            random_state: Random seed for splitting.

        Returns:
            Tuple of (train_examples, test_examples).

        """
        import random

        random.seed(random_state)

        samples = self.get_formatted_examples()
        random.shuffle(samples)

        split_idx = int(len(samples) * (1 - test_size))

        train_samples = samples[:split_idx]
        test_samples = samples[split_idx:]

        return train_samples, test_samples
