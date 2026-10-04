import unittest
from io import StringIO
from unittest.mock import patch

import pandas as pd

from pat2vec.util.analysis import DataQualityChecker


class TestDataQualityChecker(unittest.TestCase):
    def test_initialization_no_patient_column(self):
        """Test initialization with default patient_id_column detection (numeric)."""
        df = pd.DataFrame(
            {
                "client_idcode": ["P1", "P1", "P2"],
                "feature_a": [1, 2, 3],
                "feature_b": [4.0, 5.0, 6.0],
            }
        )
        checker = DataQualityChecker(df)
        self.assertEqual(checker.patient_id_column, "client_idcode")
        pd.testing.assert_frame_equal(checker.df, df)

    def test_initialization_with_patient_column(self):
        """Test initialization with explicit patient_id_column."""
        df = pd.DataFrame({"pat_id": ["A1", "A2"], "value": [10, 20]})
        checker = DataQualityChecker(df, patient_id_column="pat_id")
        self.assertEqual(checker.patient_id_column, "pat_id")

    def test_check_patient_completeness_structure(self):
        """Test check_patient_completeness returns correct DataFrame structure."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P1", "P2"],
                "feature_a": [1, 2, None],
                "feature_b": [4.0, None, 6.0],
            }
        )
        checker = DataQualityChecker(df, patient_id_column="patient_id")
        result = checker.check_patient_completeness()

        self.assertIsInstance(result, pd.DataFrame)
        expected_columns = [
            "patient_id",
            "total_expected_features",
            "actual_features",
            "missingness_ratio",
            "batch_completeness",
        ]
        for col in expected_columns:
            self.assertIn(col, result.columns)

    def test_check_patient_completeness_all_missing(self):
        """Test patient with all missing features returns missingness_ratio of 1.0."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "feature_a": [None, None],
                "feature_b": [None, 5.0],
            }
        )
        checker = DataQualityChecker(df, patient_id_column="patient_id")
        result = checker.check_patient_completeness()

        p1_row = result[result["patient_id"] == "P1"].iloc[0]
        self.assertEqual(p1_row["total_expected_features"], 2)
        self.assertEqual(p1_row["actual_features"], 0)
        self.assertAlmostEqual(p1_row["missingness_ratio"], 1.0)

        p2_row = result[result["patient_id"] == "P2"].iloc[0]
        self.assertEqual(p2_row["missingness_ratio"], 0.5)

    def test_check_patient_completeness_single_feature(self):
        """Test patient with single feature fully present."""
        df = pd.DataFrame({"patient_id": ["P1"], "feature_a": [42]})
        checker = DataQualityChecker(df, patient_id_column="patient_id")
        result = checker.check_patient_completeness()

        row = result.iloc[0]
        self.assertEqual(row["actual_features"], 1)
        self.assertAlmostEqual(row["missingness_ratio"], 0.0)

    def test_check_feature_consistency_complete_data(self):
        """Test check_feature_consistency with complete data."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3"],
                "feature_a": [1, 2, 3],
                "feature_b": [4.0, 5.0, 6.0],
            }
        )
        checker = DataQualityChecker(df, patient_id_column="patient_id")
        result = checker.check_feature_consistency()

        self.assertIsInstance(result, dict)
        expected_keys = [
            "total_features",
            "features_fully_present",
            "features_fully_missing",
            "features_partially_complete",
        ]
        for key in expected_keys:
            self.assertIn(key, result)

    def test_check_feature_consistency_all_missing(self):
        """Test check_feature_consistency with all features missing."""
        df = pd.DataFrame(
            {"patient_id": ["P1"], "feature_a": [None], "feature_b": [None]}
        )
        checker = DataQualityChecker(df, patient_id_column="patient_id")
        result = checker.check_feature_consistency()

        self.assertEqual(result["features_fully_missing"], 2)
        self.assertEqual(result["features_fully_present"], 0)

    def test_check_feature_consistency_partial(self):
        """Test check_feature_consistency with partially complete features."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "feature_a": [1, None],
                "feature_b": [4.0, 5.0],
            }
        )
        checker = DataQualityChecker(df, patient_id_column="patient_id")
        result = checker.check_feature_consistency()

        self.assertEqual(result["features_fully_present"], 1)
        self.assertEqual(result["features_partially_complete"], 1)

    def test_check_feature_consistency_with_nan_values(self):
        """Test check_feature_consistency treats NaN as missing."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "feature_a": [1.0, float("nan")],
                "feature_b": [4.0, 5.0],
            }
        )
        checker = DataQualityChecker(df, patient_id_column="patient_id")
        result = checker.check_feature_consistency()

        self.assertEqual(result["features_fully_missing"], 0)
        self.assertEqual(result["features_partially_complete"], 1)

    @patch("pandas.DataFrame.to_csv")
    def test_export_patient_quality_report_creates_file(self, mock_to_csv):
        """Test export_patient_quality_report creates CSV file."""
        df = pd.DataFrame({"patient_id": ["P1"], "feature_a": [1]})
        checker = DataQualityChecker(df, patient_id_column="patient_id")

        output_path = "/tmp/test_quality_report.csv"
        checker.export_patient_quality_report(output_path)

        mock_to_csv.assert_called_once()

    def test_export_patient_quality_report_content(self):
        """Test export_patient_quality_report CSV content structure."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "feature_a": [1, None],
                "feature_b": [4.0, 5.0],
            }
        )
        checker = DataQualityChecker(df, patient_id_column="patient_id")

        output_path = "/tmp/test_quality_report.csv"
        checker.export_patient_quality_report(output_path)

        with open(output_path) as f:
            content = f.read()

        expected_columns = [
            "patient_id",
            "total_expected_features",
            "actual_features",
            "missingness_ratio",
            "batch_completeness",
        ]
        header = content.split("\n")[0]
        for col in expected_columns:
            self.assertIn(col, header)


if __name__ == "__main__":
    unittest.main()
