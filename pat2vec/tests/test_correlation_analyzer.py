"""Tests for correlation analyzer."""

import pandas as pd

from pat2vec.joint_distribution_generator.statistical_analysis.correlation_analyzer import (
    CorrelationAnalyzer,
)


class TestCorrelationAnalyzer:
    """Tests for CorrelationAnalyzer."""

    def test_initialization(self):
        """Test analyzer initialization."""
        data = pd.DataFrame({"col1": [1, 2, 3], "col2": ["a", "b", "c"]})
        analyzer = CorrelationAnalyzer(data)
        assert len(analyzer.data) == 3
        assert analyzer.feature_columns == []

    def test_identify_numeric_features_empty(self):
        """Test identify_numeric_features with empty DataFrame."""
        data = pd.DataFrame({"cat": ["a", "b", "c"]})
        analyzer = CorrelationAnalyzer(data)
        result = analyzer.identify_numeric_features()
        assert len(result) == 0

    def test_identify_numeric_features(self):
        """Test identify_numeric_features with valid numeric columns."""
        data = pd.DataFrame(
            {
                "value1": [1.0, 2.0, 3.0],
                "value2": [4.0, 5.0, 6.0],
                "cat": ["a", "b", "c"],
            },
        )
        analyzer = CorrelationAnalyzer(data)
        result = analyzer.identify_numeric_features()
        assert "value1" in result
        assert "value2" in result

    def test_identify_numeric_features_source_table_excluded(self):
        """Test that source_table is excluded from numeric features."""
        data = pd.DataFrame(
            {"source_table": ["a", "b", "c"], "value": [1.0, 2.0, 3.0]},
        )
        analyzer = CorrelationAnalyzer(data)
        result = analyzer.identify_numeric_features()
        assert "source_table" not in result
        assert "value" in result

    def test_analyze_time_patterns_missing_column(self):
        """Test analyze_time_patterns with missing time column."""
        data = pd.DataFrame({"value": [1.0, 2.0, 3.0]})
        analyzer = CorrelationAnalyzer(data)
        result = analyzer.analyze_time_patterns(time_col="nonexistent")
        assert result == {}

    def test_analyze_time_patterns_valid(self):
        """Test analyze_time_patterns with valid timestamps."""
        data = pd.DataFrame(
            {
                "timestamp": pd.to_datetime(
                    ["2023-01-01 10:00", "2023-01-01 14:00", "2023-01-02 08:00"],
                ),
            },
        )
        analyzer = CorrelationAnalyzer(data)
        result = analyzer.analyze_time_patterns(time_col="timestamp")
        assert "total_records" in result
        assert "valid_records" in result

    def test_compute_cross_table_valid(self):
        """Test compute_cross_table with valid columns."""
        data = pd.DataFrame(
            {
                "col1": ["A", "B", "A", "B"],
                "col2": ["X", "Y", "X", "Y"],
            },
        )
        analyzer = CorrelationAnalyzer(data)
        result = analyzer.compute_cross_table("col1", "col2")
        assert len(result) == 2
