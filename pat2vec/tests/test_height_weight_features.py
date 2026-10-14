"""Unit tests for height and weight get methods."""

import numpy as np
import pandas as pd
import pytest

from pat2vec.pat2vec_get_methods.get_method_height import (
    calculate_height_features,
    search_height_observations,
)
from pat2vec.pat2vec_get_methods.get_method_weight import (
    calculate_weight_features,
    search_weight_observations,
)


class TestHeightWeightFeatures:
    """Tests for height and weight feature calculation."""

    def test_calculate_height_features_basic(self):
        """Test basic height feature calculation."""
        height_sample = pd.DataFrame(
            {"observation_valuetext_analysed": ["175.5", "180.0", "165.2"]}
        )
        features = calculate_height_features(height_sample, "height")

        assert "height_mean" in features
        assert "height_median" in features
        assert "height_std" in features
        assert "height_max" in features
        assert "height_min" in features

        np.testing.assert_almost_equal(
            features["height_mean"], 173.5666666666667, decimal=5
        )
        assert features["height_median"] == 175.5
        assert features["height_max"] == 180.0
        assert features["height_min"] == 165.2

    def test_calculate_height_features_empty(self):
        """Test height feature calculation with empty data."""
        height_sample = pd.DataFrame({"observation_valuetext_analysed": []})
        features = calculate_height_features(height_sample, "height")

        assert "height_mean" not in features
        assert "height_median" not in features

    def test_calculate_height_features_with_nan(self):
        """Test height feature calculation with negate_biochem=True."""
        height_sample = pd.DataFrame({"observation_valuetext_analysed": []})
        features = calculate_height_features(
            height_sample, "height", negate_biochem=True
        )

        assert features["height_mean"] is np.nan
        assert features["height_median"] is np.nan
        assert features["height_std"] is np.nan

    def test_calculate_weight_features_basic(self):
        """Test basic weight feature calculation."""
        weight_sample = pd.DataFrame(
            {"observation_valuetext_analysed": ["75.5", "80.2", "70.1"]}
        )
        features = calculate_weight_features(weight_sample, "weight")

        assert "weight_mean" in features
        assert "weight_median" in features
        assert "weight_std" in features
        assert "weight_max" in features
        assert "weight_min" in features

        np.testing.assert_almost_equal(
            features["weight_mean"], 75.26666666666667, decimal=5
        )
        assert features["weight_median"] == 75.5
        assert features["weight_max"] == 80.2
        assert features["weight_min"] == 70.1

    def test_calculate_weight_features_empty(self):
        """Test weight feature calculation with empty data."""
        weight_sample = pd.DataFrame({"observation_valuetext_analysed": []})
        features = calculate_weight_features(weight_sample, "weight")

        assert "weight_mean" not in features
        assert "weight_median" not in features

    def test_calculate_weight_features_with_nan(self):
        """Test weight feature calculation with negate_biochem=True."""
        weight_sample = pd.DataFrame({"observation_valuetext_analysed": []})
        features = calculate_weight_features(
            weight_sample, "weight", negate_biochem=True
        )

        assert features["weight_mean"] is np.nan
        assert features["weight_median"] is np.nan
        assert features["weight_std"] is np.nan

    def test_search_height_observations_signature(self):
        """Test search_height_observations function signature."""
        assert callable(search_height_observations)

    def test_search_weight_observations_signature(self):
        """Test search_weight_observations function signature."""
        assert callable(search_weight_observations)
