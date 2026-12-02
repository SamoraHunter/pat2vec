"""ModernBERT zero-shot document classification.

Provides NLI-based document classification using the ModernBERT model:

- MoritzLaurer/ModernBERT-large-zeroshot-v2.0
- Natural Language Inference (NLI) approach
- Zero-shot and fine-tunable

Main components:
    - ModelLoader: Load and configure ModernBERT pipeline
    - LabelRegistry: Manage document classification labels
    - ModernBertClassifier: Core classification interface
    - DocumentChunker: Handle long documents via chunking
    - NLI FineTuner: Fine-tune model on custom data

Usage:
    >>> from pat2vec.pat2vec_semantic.modernbert_zeroshot.service import (
    ...     ModernBertService,
    ...)

    >>> service = ModernBertService()
    >>> result = service.classify(
    ...     text="The patient was admitted with chest pain...",
    ...     labels=["discharge_summary", "radiology_report"],
    ... )

Model: MoritzLaurer/ModernBERT-large-zeroshot-v2.0
"""

from __future__ import annotations

from .classifiers.zero_shot import ModernBertClassifier
from .models.model_loader import (
    MODEL_NAME,
    get_device,
    get_model_version,
    load_classifier_model,
)
from .service import ModernBertService, classify_documents
from .taxonomy.label_loader import (
    load_labels_from_json,
    load_standard_labels,
    save_labels_to_json,
)
from .taxonomy.label_registry import LabelRegistry

__all__ = [
    "MODEL_NAME",
    "LabelRegistry",
    "ModernBertClassifier",
    "ModernBertService",
    "classify_documents",
    "get_device",
    "get_model_version",
    "load_classifier_model",
    "load_labels_from_json",
    "load_standard_labels",
    "save_labels_to_json",
]
