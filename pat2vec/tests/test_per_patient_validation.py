"""Tests for per-patient and comprehensive validation."""

import pytest

from pat2vec.joint_distribution_generator.validation import (
    per_patient_comparison,
)


@pytest.fixture
def sample_dataframe():
    """Create a sample DataFrame for testing."""
    import pandas as pd

    data = {
        "client_idcode": ["PAT_001", "PAT_001", "PAT_002", "PAT_002", "PAT_003"],
        "source_table": [
            "observations",
            "basic_observations",
            "observations",
            "basic_observations",
            "observations",
        ],
        "obscatalogmasteritem_displayname": [
            "Sodium",
            "Potassium",
            "Sodium",
            "Glucose",
            "Chloride",
        ],
        "basicobs_value_numeric": [140.5, 4.2, 138.0, 95.0, 102.0],
    }

    return pd.DataFrame(data)


@pytest.fixture
def sample_cohort():
    """Create a sample cohort for testing."""
    return [
        {
            "patient_id": "PAT_001",
            "num_records": 2,
            "records": [
                {
                    "record_id": "REC_001",
                    "source_table": "observations",
                    "obscatalogmasteritem_displayname": "Sodium",
                    "basicobs_value_numeric": 142.0,
                },
                {
                    "record_id": "REC_002",
                    "source_table": "basic_observations",
                    "obscatalogmasteritem_displayname": "Potassium",
                    "basicobs_value_numeric": 4.5,
                },
            ],
        },
        {
            "patient_id": "PAT_002",
            "num_records": 2,
            "records": [
                {
                    "record_id": "REC_003",
                    "source_table": "observations",
                    "obscatalogmasteritem_displayname": "Sodium",
                    "basicobs_value_numeric": 145.0,
                },
                {
                    "record_id": "REC_004",
                    "source_table": "basic_observations",
                    "obscatalogmasteritem_displayname": "Glucose",
                    "basicobs_value_numeric": 98.0,
                },
            ],
        },
    ]


class TestPerPatientComparison:
    """Tests for per-patient comparison functions."""

    def test_extract_patient_records(self, sample_dataframe):
        """Test extraction of records grouped by patient."""
        result = per_patient_comparison.extract_patient_records(sample_dataframe)

        assert isinstance(result, dict)
        assert "PAT_001" in result
        assert "PAT_002" in result
        assert len(result["PAT_001"]) == 2

    def test_extract_cohort_patient_records(self, sample_cohort):
        """Test extraction of records from cohort."""
        result = per_patient_comparison.extract_cohort_patient_records(sample_cohort)

        assert isinstance(result, dict)
        assert "PAT_001" in result
        assert len(result["PAT_002"]) == 2

    def test_compare_patient_record_counts(self, sample_dataframe, sample_cohort):
        """Test record count comparison between original and synthetic."""
        result = per_patient_comparison.compare_patient_record_counts(
            sample_dataframe,
            sample_cohort,
        )

        assert "original_records_per_patient" in result
        assert "synthetic_records_per_patient" in result
        assert result["original_patient_count"] == 3

    def test_compare_blood_test_results(self, sample_dataframe, sample_cohort):
        """Test blood test results comparison."""
        result = per_patient_comparison.compare_blood_test_results(
            sample_dataframe,
            sample_cohort,
        )

        assert "original_blood_tests_count" in result
        assert "synthetic_blood_tests_count" in result

    def test_evaluate_per_patient_fidelity(self, sample_dataframe, sample_cohort):
        """Test comprehensive per-patient fidelity evaluation."""
        result = per_patient_comparison.evaluate_per_patient_fidelity(
            sample_dataframe,
            sample_cohort,
        )

        assert "per_patient_scores" in result
        assert "overall_summary" in result

        overall_summary = result["overall_summary"]
        assert "mean_fidelity_score" in overall_summary

    def test_compare_categorical_joint_distribution(
        self, sample_dataframe, sample_cohort
    ):
        """Test joint categorical distribution comparison."""
        result = per_patient_comparison.compare_categorical_joint_distribution(
            sample_dataframe,
            sample_cohort,
        )

        assert "original_categorical_combinations" in result
        assert "synthetic_categorical_combinations" in result
