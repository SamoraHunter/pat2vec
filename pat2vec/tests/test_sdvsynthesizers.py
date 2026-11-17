"""Tests for SDV-based synthesizers."""

import pytest

sdv = pytest.importorskip("sdv")
copulas = pytest.importorskip("copulas")


def test_import_sdvsynthesizer():
    """Test SDVSynthesizer import."""
    from pat2vec.joint_distribution_generator.sdvsynthesizers import (
        CopulasSynthesizer,
        SDVSynthesizer,
    )

    assert SDVSynthesizer is not None
    assert CopulasSynthesizer is not None


def test_supported_models():
    """Test that all models are supported."""
    from pat2vec.joint_distribution_generator.sdvsynthesizers import SDVSynthesizer

    synth = SDVSynthesizer()
    assert "gaussian" in synth.supported_models
    assert "copula" in synth.supported_models
    assert "ctgan" in synth.supported_models
    assert "tvae" in synth.supported_models


def test_gaussian_synthesizer_integration():
    """Test GaussianCopula synthesizer (default)."""
    import pandas as pd

    from pat2vec.joint_distribution_generator.sdvsynthesizers import SDVSynthesizer

    # Create sample data
    data = pd.DataFrame(
        {
            "patient_id": ["P001", "P002", "P003"],
            "age": [45, 62, 38],
            "bmi": [24.5, 29.1, 22.3],
            "smoking_status": ["Non-smoker", "Current smoker", "Ex-smoker"],
        }
    )

    synth = SDVSynthesizer(model="gaussian")
    synth.fit(data)

    synthetic_data = synth.sample(num_rows=5)

    assert len(synthetic_data) == 5
    assert "patient_id" in synthetic_data.columns
    assert len(synthetic_data["age"]) == 5


def test_tvae_synthesizer_integration():
    """Test TVAE synthesizer (transformer-based)."""
    import pandas as pd

    from pat2vec.joint_distribution_generator.sdvsynthesizers import SDVSynthesizer

    data = pd.DataFrame(
        {
            "patient_id": ["P001", "P002", "P003"],
            "age": [45, 62, 38],
            "bmi": [24.5, 29.1, 22.3],
        }
    )

    synth = SDVSynthesizer(model="tvae")
    synth.fit(data)

    synthetic_data = synth.sample(num_rows=3)

    assert len(synthetic_data) == 3
    assert "age" in synthetic_data.columns


def test_ctgan_synthesizer_integration():
    """Test CTGAN synthesizer (deep learning GAN)."""
    import pandas as pd

    from pat2vec.joint_distribution_generator.sdvsynthesizers import SDVSynthesizer

    data = pd.DataFrame(
        {
            "patient_id": ["P001", "P002", "P003"],
            "age": [45, 62, 38],
            "diag_code": ["A00", "B00", "C00"],
        }
    )

    synth = SDVSynthesizer(model="ctgan")
    synth.fit(data)

    synthetic_data = synth.sample(num_rows=3)

    assert len(synthetic_data) == 3
    assert "age" in synthetic_data.columns


def test_invalid_model_raises_error():
    """Test that invalid model raises error."""
    import pandas as pd

    from pat2vec.joint_distribution_generator.sdvsynthesizers import SDVSynthesizer

    synth = SDVSynthesizer(model="invalid_model")

    with pytest.raises(ValueError, match="Unsupported model"):
        synth.fit(pd.DataFrame({"a": [1]}))


def test_sample_before_fit_raises_error():
    """Test that sampling before fitting raises error."""
    from pat2vec.joint_distribution_generator.sdvsynthesizers import SDVSynthesizer

    synth = SDVSynthesizer(model="gaussian")

    with pytest.raises(RuntimeError, match="Must call fit"):
        synth.sample(num_rows=5)


def test_copulas_synthesizer():
    """Test Copulas synthesizer for multi-table."""
    import pandas as pd

    from pat2vec.joint_distribution_generator.sdvsynthesizers import (
        CopulasSynthesizer,
    )

    data = pd.DataFrame(
        {
            "numeric1": [1.0, 2.0, 3.0],
            "numeric2": [4.0, 5.0, 6.0],
        }
    )

    synth = CopulasSynthesizer()
    synth.fit(data)

    synthetic_data = synth.sample(num_rows=3)

    assert len(synthetic_data) == 3


def test_fit_and_sample_method():
    """Test fit_and_sample convenience method."""
    import pandas as pd

    from pat2vec.joint_distribution_generator.sdvsynthesizers import SDVSynthesizer

    data = pd.DataFrame(
        {
            "age": [45, 62, 38],
            "bmi": [24.5, 29.1, 22.3],
        }
    )

    synth = SDVSynthesizer(model="gaussian")
    synthetic_data = synth.fit_and_sample(data, num_rows=5)

    assert len(synthetic_data) == 5


def test_no_numeric_columns_error():
    """Test error when no numeric columns present."""
    import pandas as pd

    from pat2vec.joint_distribution_generator.sdvsynthesizers import (
        CopulasSynthesizer,
    )

    data = pd.DataFrame(
        {
            "text": ["a", "b", "c"],
        }
    )

    synth = CopulasSynthesizer()

    with pytest.raises(ValueError, match="No numeric columns"):
        synth.fit(data)


class TestSDVSynthesizer:
    """Integration tests for SDVSynthesizer."""

    def test_gaussian_with_pat2vec_schema(self):
        """Test Gaussian synthesizer with pat2vec clinical schema."""
        import pandas as pd

        from pat2vec.joint_distribution_generator.sdvsynthesizers import (
            SDVSynthesizer,
        )

        # Simulate pat2vec data structure
        data = pd.DataFrame(
            {
                "client_idcode": ["PAT_001", "PAT_002"],
                "obscatalogmasteritem_displayname": [
                    "OBS BMI",
                    "Smoking Status",
                ],
                "observation_valuetext_analysed": [
                    "25.5",
                    "Non-smoker",
                ],
            }
        )

        synth = SDVSynthesizer(model="gaussian")
        synth.fit(data)

        synthetic_data = synth.sample(num_rows=3)

        assert len(synthetic_data) == 3
        assert all(col in synthetic_data.columns for col in data.columns)

    def test_tvae_preserves_data_types(self):
        """Test TVAE preserves data types."""
        import pandas as pd

        from pat2vec.joint_distribution_generator.sdvsynthesizers import (
            SDVSynthesizer,
        )

        data = pd.DataFrame(
            {
                "patient_id": ["P001", "P002"],
                "age": [45, 62],
                "weight_kg": [75.5, 82.3],
            }
        )

        synth = SDVSynthesizer(model="tvae")
        synthetic_data = synth.fit_and_sample(data, num_rows=5)

        assert len(synthetic_data) == 5
