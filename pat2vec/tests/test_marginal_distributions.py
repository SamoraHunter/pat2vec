"""Tests for marginal distribution analyzer."""

import pandas as pd
import pytest

from pat2vec.joint_distribution_generator.statistical_analysis.marginal_distributions import (
    MarginalDistributionAnalyzer,
)


class TestMarginalDistributionAnalyzer:
    """Tests for MarginalDistributionAnalyzer."""

    def test_initialization(self):
        """Test analyzer initialization."""
        data = pd.DataFrame({"col1": [1, 2, 3], "col2": ["a", "b", "c"]})
        analyzer = MarginalDistributionAnalyzer(data)
        assert len(analyzer.data) == 3
        assert analyzer.value_column == "observation_valuetext_analysed"
        assert analyzer.category_column is None

    def test_initialization_with_custom_params(self):
        """Test analyzer initialization with custom parameters."""
        data = pd.DataFrame({"value": [1, 2, 3], "category": ["a", "b", "c"]})
        analyzer = MarginalDistributionAnalyzer(
            data,
            value_column="value",
            category_column="category",
        )
        assert analyzer.value_column == "value"
        assert analyzer.category_column == "category"

    def test_analyze_categorical_missing_column(self):
        """Test analyze_categorical with missing column."""
        data = pd.DataFrame({"col1": [1, 2, 3]})
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.analyze_categorical(column="nonexistent")
        assert result == {}

    def test_analyze_categorical_valid(self):
        """Test analyze_categorical with valid column."""
        data = pd.DataFrame(
            {"category": ["A", "B", "A", "C", "A", "B"]},
        )
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.analyze_categorical(column="category")
        assert len(result) == 3
        assert "A" in result
        assert result["A"] == 0.5

    def test_analyze_numeric_missing_column(self):
        """Test analyze_numeric with missing column."""
        data = pd.DataFrame({"col1": [1, 2, 3]})
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.analyze_numeric(column="nonexistent")
        assert result == {}

    def test_analyze_numeric_valid(self):
        """Test analyze_numeric with valid numeric column."""
        data = pd.DataFrame({"values": [10.0, 20.0, 30.0, 40.0, 50.0]})
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.analyze_numeric(column="values")
        assert "count" in result
        assert result["count"] == 5
        assert result["mean"] == 30.0
        assert result["min"] == 10.0
        assert result["max"] == 50.0

    def test_analyze_numeric_with_non_numeric(self):
        """Test analyze_numeric with non-numeric data."""
        data = pd.DataFrame({"values": ["a", "b", "c", "d", "e"]})
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.analyze_numeric(column="values")
        assert result == {}

    def test_analyze_numeric_empty_column(self):
        """Test analyze_numeric with empty column after dropping NaN."""
        data = pd.DataFrame({"values": [None, None, None]})
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.analyze_numeric(column="values")
        assert result == {}

    def test_group_by_category_no_category_column(self):
        """Test group_by_category when no category column is set."""
        data = pd.DataFrame({"value": [1, 2, 3], "other": [4, 5, 6]})
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.group_by_category()
        assert len(result) == 1
        assert "all" in result

    def test_group_by_category_with_provided_column(self):
        """Test group_by_category with provided category column."""
        data = pd.DataFrame(
            {
                "value": [1, 2, 3, 4],
                "category": ["A", "A", "B", "B"],
            },
        )
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.group_by_category(category_column="category")
        assert len(result) == 2
        assert "A" in result
        assert "B" in result
        assert len(result["A"]) == 2
        assert len(result["B"]) == 2

    def test_group_by_category_with_instance_category(self):
        """Test group_by_category with category set in constructor."""
        data = pd.DataFrame(
            {
                "value": [1, 2, 3, 4],
                "category": ["X", "X", "Y", "Y"],
            },
        )
        analyzer = MarginalDistributionAnalyzer(data, category_column="category")
        result = analyzer.group_by_category()
        assert len(result) == 2
        assert "X" in result
        assert "Y" in result

    def test_compare_distributions_empty(self):
        """Test compare_distributions with empty distributions."""
        analyzer = MarginalDistributionAnalyzer(pd.DataFrame())
        result = analyzer.compare_distributions({}, {})
        assert result["similarity"] == 0.0

    def test_compare_distributions_no_overlap(self):
        """Test compare_distributions with no overlapping keys."""
        dist1 = {"A": 0.5, "B": 0.5}
        dist2 = {"C": 0.5, "D": 0.5}
        analyzer = MarginalDistributionAnalyzer(pd.DataFrame())
        result = analyzer.compare_distributions(dist1, dist2)
        assert result["similarity"] == 0.0
        assert result["overlap_ratio"] == 0.0

    def test_compare_distributions_partial_overlap(self):
        """Test compare_distributions with partial overlap."""
        dist1 = {"A": 0.5, "B": 0.5}
        dist2 = {"A": 0.3, "C": 0.7}
        analyzer = MarginalDistributionAnalyzer(pd.DataFrame())
        result = analyzer.compare_distributions(dist1, dist2)
        assert "js_distance" in result
        assert "similarity" in result
        # Overlap Ratio: common keys / max(total keys) = 1/2 = 0.5
        assert result["overlap_ratio"] == 0.5

    def test_compare_distributions_identical(self):
        """Test compare_distributions with identical distributions."""
        dist = {"A": 0.5, "B": 0.5}
        analyzer = MarginalDistributionAnalyzer(pd.DataFrame())
        result = analyzer.compare_distributions(dist, dist)
        assert result["js_distance"] == 0.0
        assert result["similarity"] == 1.0

    def test_analyze_categorical_with_na_values(self):
        """Test analyze_categorical handles NA values."""
        data = pd.DataFrame(
            {"category": ["A", "B", None, "A", "C", None]},
        )
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.analyze_categorical(column="category")
        assert len(result) == 3
        assert "A" in result

    def test_analyze_numeric_with_na_values(self):
        """Test analyze_numeric handles NA values."""
        data = pd.DataFrame({"values": [10.0, None, 30.0, None, 50.0]})
        analyzer = MarginalDistributionAnalyzer(data)
        result = analyzer.analyze_numeric(column="values")
        assert result["count"] == 3
        assert result["mean"] == 30.0
