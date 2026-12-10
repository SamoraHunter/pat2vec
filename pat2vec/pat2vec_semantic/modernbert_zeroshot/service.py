#!/usr/bin/env python3
"""ModernBERT zero-shot classification service."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from tqdm import tqdm

logger = logging.getLogger(__name__)


class ModernBertService:
    """High-level service for document classification.

    Features:
        - Model singleton pattern
        - Label registry integration
        - Single and multi-label modes
        - Threshold configuration
        - Consistent JSON output format

    Attributes:
        model_path: Path to model cache or version string.
        classifier: Main inference pipeline instance.

    """

    _instance: Any | None = None

    def __init__(
        self,
        model_name: str = "MoritzLaurer/ModernBERT-large-zeroshot-v2.0",
        cache_dir: str | Path | None = None,
        hypothesis_template: str = "This document is a {}.",
        force_cpu: bool = True,
    ):
        """Initialize classification service.

        Args:
            model_name: HuggingFace model identifier.
            cache_dir: Model cache directory.
            hypothesis_template: Template for hypothesis construction with {} placeholder.
            force_cpu: Force CPU mode (default=True).

        """
        if force_cpu:
            import os

            os.environ["CUDA_VISIBLE_DEVICES"] = ""

        self.model_name = model_name
        self.cache_dir = Path(cache_dir) if cache_dir else None
        self.hypothesis_template = hypothesis_template

        self._pipeline: PipelineType | None = None
        self.label_registry: Any = None
        self.is_initialized = False

    @classmethod
    def get_instance(cls, **kwargs) -> ModernBertService:
        """Get or create singleton service instance.

        Args:
            **kwargs: Service configuration.

        Returns:
            Service instance.

        """
        if cls._instance is None:
            cls._instance = cls(**kwargs)
        return cls._instance

    def initialize(self) -> ModernBertService:
        """Initialize model and internal state.

        Must be called before classify() operations.

        Returns:
            Self for method chaining.

        """
        from .classifiers.zero_shot import ModernBertClassifier
        from .models.model_loader import MODEL_NAME, load_classifier_model

        logger.debug("Starting service initialization")
        init_args = getattr(self, "_pipeline_init_args", {})

        if "model_path" in init_args:
            logger.debug(f"Loading model from custom path: {init_args['model_path']}")
            self._pipeline = load_classifier_model(
                model_name=MODEL_NAME,
                model_path=Path(init_args["model_path"]),
            )
        else:
            logger.debug(
                f"Loading model: {self.model_name}, cache_dir={self.cache_dir}",
            )
            self._pipeline = load_classifier_model(self.model_name, self.cache_dir)

        self.classifier = ModernBertClassifier(
            pipeline=self._pipeline,
            hypothesis_template=self.hypothesis_template,
        )

        from .taxonomy.label_loader import load_standard_labels
        from .taxonomy.label_registry import LabelRegistry

        logger.debug("Loading standard labels")
        registry = LabelRegistry()
        standard_labels = load_standard_labels()
        for label in tqdm(
            standard_labels,
            desc="Loading labels",
            total=len(standard_labels),
            leave=False,
        ):
            registry.add_label(label)
        self.label_registry = registry
        logger.info(f"Loaded {len(self.label_registry.labels)} labels into registry")

        self.is_initialized = True

        logger.info("ModernBertService initialized successfully")
        return self

    def classify(
        self,
        text: str,
        labels: list[str],
        mode: str = "single",
        threshold: float = 0.5,
        use_descriptions: bool = True,
    ) -> dict[str, Any]:
        """Classify document against label set."""
        logger.debug(f"Starting classify: {len(labels)} labels, mode={mode}")

        if not self.is_initialized:
            logger.debug("Service not initialized, calling initialize()")
            self.initialize()

        label_defs = {}
        for label_id in tqdm(
            labels,
            desc=f"Building label definitions ({mode})",
            total=len(labels),
            leave=False,
        ):
            label_def = self.label_registry.get_label_by_id(label_id)
            if label_def:
                name = label_def["name"]
                desc = label_def.get("description", "")
                label_defs[name] = desc
            else:
                label_defs[label_id] = f"A {label_id} document."

        logger.debug(f"Built {len(label_defs)} label definitions")

        if mode == "single":
            return self._classify_single(text, label_defs)
        return self._classify_multi(text, label_defs, threshold)

    def _classify_single(
        self,
        text: str,
        label_defs: dict[str, str],
    ) -> dict[str, Any]:
        """Single-label classification."""
        logger.debug(f"Classifying with {len(label_defs)} label definitions")

        from .classifiers.single_label import classify_single_with_descriptions

        result = classify_single_with_descriptions(
            text=text,
            label_definitions=label_defs,
            pipeline=self._pipeline,
            hypothesis_template=self.hypothesis_template,
        )

        return {
            "document_id": self._generate_doc_id(text),
            "model": self.model_name,
            "classification_mode": "single",
            "predicted_label": {
                "id": result["predicted_label"],
                "name": result["predicted_label"],
                "score": result["score"],
            },
            "alternative_labels": [
                {"id": a["label"], "name": a["label"], "score": a["score"]}
                for a in result["all_scores"][1:]
            ],
            "abstained": False,
            "model_version": self._get_model_version(),
        }

    def _classify_multi(
        self,
        text: str,
        label_defs: dict[str, str],
        threshold: float,
    ) -> dict[str, Any]:
        """Multi-label classification."""
        logger.debug(
            f"Classifying with {len(label_defs)} label definitions, threshold={threshold}",
        )

        from .classifiers.multi_label import classify_multi_with_descriptions

        result = classify_multi_with_descriptions(
            text=text,
            label_definitions=label_defs,
            pipeline=self._pipeline,
            hypothesis_template=self.hypothesis_template,
            threshold=threshold,
        )

        predicted_labels = [
            {"id": label, "name": label, "score": score}
            for label, score in zip(
                result["predicted_labels"],
                result["scores"],
                strict=True,
            )
        ]

        return {
            "document_id": self._generate_doc_id(text),
            "model": self.model_name,
            "classification_mode": "multi",
            "threshold_used": threshold,
            "predicted_labels": predicted_labels,
            "alternative_labels": [
                {"id": label, "name": label, "score": score}
                for label, score in zip(
                    result["rejected_labels"],
                    result["rejected_scores"],
                    strict=True,
                )
            ],
            "abstained": len(predicted_labels) == 0,
            "model_version": self._get_model_version(),
        }

    def batch_classify(
        self,
        texts: list[str],
        labels: list[str],
        mode: str = "single",
        threshold: float = 0.5,
    ) -> list[dict[str, Any]]:
        """Classify multiple documents."""
        logger.info(
            f"Starting batch classification: {len(texts)} documents, {len(labels)} labels, mode={mode}",
        )

        results = []
        for i, text in enumerate(
            tqdm(
                texts,
                desc=f"Batch classify ({mode}-label)",
                total=len(texts),
                unit="doc",
            ),
        ):
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    f"Processing document {i + 1}/{len(texts)} (length: {len(text)})",
                )
            results.append(self.classify(text, labels, mode, threshold))

        logger.info(
            f"Batch classification complete. Processed {len(results)} documents",
        )
        return results

    def _get_model_version(self) -> str:
        """Get model version string."""
        return "v2.0"

    def _generate_doc_id(self, text: str) -> str:
        """Generate document ID from text content.

        Args:
            text: Document text.

        Returns:
            Short hash-based identifier (MD5 for non-security document ID generation).

        """
        import hashlib

        clean_text = text[:100].strip()
        doc_hash = hashlib.sha256(
            clean_text.encode(),
        ).hexdigest()[
            :8
        ]  # SHA256 for non-security document ID

        return f"doc_{doc_hash}"


def classify_documents(
    texts: list[str],
    labels: list[str],
    mode: str = "single",
    model_path: Path | str | None = None,
) -> list[dict[str, Any]]:
    """Convenience function for batch classification.

    Args:
        texts: List of document texts.
        labels: List of label IDs/names.
        mode: Classification mode.
        model_path: Optional path to custom ModernBERT model (absolute path).

    Returns:
        List of classification results.

    """
    service = ModernBertService()

    if model_path is not None:
        # User provided a specific path - pass it directly
        service._pipeline_init_args = {"model_path": str(Path(model_path))}
    else:
        service = ModernBertService.get_instance()

    if not hasattr(service, "_pipeline_init_args"):
        service._pipeline_init_args = {}

    return service.batch_classify(texts, labels, mode)
