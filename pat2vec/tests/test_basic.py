"""Basic tests for ModernBERT zero-shot classification."""

from __future__ import annotations

import sys

sys.path.insert(0, "../pat2vec")


def test_imports():
    """Test that all modules can be imported."""
    try:
        from pat2vec.pat2vec_semantic.modernbert_zeroshot.models.model_loader import (
            MODEL_NAME,
        )
        from pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_registry import (
            LabelRegistry,
        )
        from pat2vec.pat2vec_semantic.modernbert_zeroshot.classifiers.zero_shot import (
            ModernBertClassifier,
        )
        from pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_loader import (
            load_standard_labels,
        )

        assert True
    except ImportError as e:
        raise AssertionError(f"Import failed: {e}")


def test_label_registry():
    """Test label registry operations."""
    from pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_registry import (
        LabelRegistry,
    )
    from pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_loader import (
        load_standard_labels,
    )

    registry = LabelRegistry()
    labels = load_standard_labels()

    for label in labels:
        registry.add_label(label)

    assert len(registry.labels) > 0

    discharge = registry.get_label_by_id("discharge_summary")
    assert discharge is not None
    assert "Hospital Discharge Summary" in discharge["name"]


def test_model_loader():
    """Test model loader utilities."""
    from pat2vec.pat2vec_semantic.modernbert_zeroshot.models.model_loader import (
        MODEL_NAME,
        get_device,
        load_classifier_model,
        get_model_version,
    )

    assert "ModernBERT" in MODEL_NAME
    assert get_model_version() == "v2.0"

    device = get_device()
    assert device in [0, -1]


if __name__ == "__main__":
    print("Running basic tests...")

    try:
        test_imports()
        print("✓ Imports test passed")
    except Exception as e:
        print(f"✗ Imports test failed: {e}")
        sys.exit(1)

    try:
        test_label_registry()
        print("✓ Label registry test passed")
    except Exception as e:
        print(f"✗ Label registry test failed: {e}")

    try:
        test_model_loader()
        print("✓ Model loader test passed")
    except Exception as e:
        print(f"✗ Model loader test failed: {e}")
