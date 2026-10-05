import unittest

import numpy as np
import pandas as pd

from pat2vec.util.analysis import AnomalyDetector


class TestAnomalyDetector(unittest.TestCase):
    def test_initialization_with_default_patient_column(self):
        """Test initialization auto-detects patient_id_column."""
        df = pd.DataFrame(
            {
                "client_idcode": ["P1", "P2"],
                "age": [65, 45],
            }
        )
        detector = AnomalyDetector(df)
        self.assertEqual(detector.patient_id_column, "client_idcode")

    def test_initialization_with_explicit_patient_column(self):
        """Test initialization with explicit patient_id_column."""
        df = pd.DataFrame(
            {
                "pat_id": ["A1", "A2"],
                "value": [10, 20],
            }
        )
        detector = AnomalyDetector(df, patient_id_column="pat_id")
        self.assertEqual(detector.patient_id_column, "pat_id")

    def test_detect_zscore_outliers_basic(self):
        """Test z-score outlier detection finds values > threshold std deviations."""
        df = pd.DataFrame(
            {
                "patient_id": [
                    "P1",
                    "P2",
                    "P3",
                    "P4",
                    "P5",
                    "P6",
                    "P7",
                    "P8",
                    "P9",
                    "P10",
                ],
                "age": [65, 70, 68, 72, 69, 71, 67, 73, 66, 999],
            }
        )
        detector = AnomalyDetector(
            df, patient_id_column="patient_id", zscore_threshold=2.0
        )
        anomalies = detector.detect_zscore_outliers()

        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0]["feature"], "age")
        self.assertEqual(anomalies[0]["value"], 999)

    def test_detect_zscore_outliers_no_outliers(self):
        """Test no outliers detected when all values within threshold."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3"],
                "age": [65, 70, 68],
            }
        )
        detector = AnomalyDetector(df, patient_id_column="patient_id")
        anomalies = detector.detect_zscore_outliers()

        self.assertEqual(len(anomalies), 0)

    def test_detect_zscore_outliers_high_severity(self):
        """Test high severity assigned for |z| > 2.5 (achievable max with n=10 ~2.8)."""
        df = pd.DataFrame(
            {
                "patient_id": [
                    "P1",
                    "P2",
                    "P3",
                    "P4",
                    "P5",
                    "P6",
                    "P7",
                    "P8",
                    "P9",
                    "P10",
                ],
                "value": [50, 52, 51, 53, 50, 52, 51, 53, 50, 9999],
            }
        )
        detector = AnomalyDetector(
            df, patient_id_column="patient_id", zscore_threshold=2.0
        )
        anomalies = detector.detect_zscore_outliers()

        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0]["severity"], "high")

    def test_detect_iqr_outliers_basic(self):
        """Test IQR outlier detection with extreme outlier."""
        df = pd.DataFrame(
            {
                "patient_id": [
                    "P1",
                    "P2",
                    "P3",
                    "P4",
                    "P5",
                    "P6",
                    "P7",
                    "P8",
                    "P9",
                    "P10",
                ],
                "weight": [70, 75, 72, 73, 74, 71, 76, 70, 72, 999],
            }
        )
        detector = AnomalyDetector(df, patient_id_column="patient_id")
        anomalies = detector.detect_iqr_outliers()

        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0]["feature"], "weight")
        self.assertIn("lower_bound", anomalies[0])
        self.assertIn("upper_bound", anomalies[0])

    def test_detect_constant_features(self):
        """Test detection of features with constant values."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3"],
                "constant_feature": [42, 42, 42],
                "variable_feature": [10, 20, 30],
            }
        )
        detector = AnomalyDetector(df, patient_id_column="patient_id")
        anomalies = detector.detect_constant_features()

        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0]["feature"], "constant_feature")
        self.assertEqual(anomalies[0]["unique_count"], 1)

    def test_detect_constant_features_all_missing(self):
        """Test detection of features with all missing values."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "all_missing": [np.nan, np.nan],
            }
        )
        detector = AnomalyDetector(df, patient_id_column="patient_id")
        anomalies = detector.detect_constant_features()

        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0]["feature"], "all_missing")
        self.assertEqual(anomalies[0]["issue_type"], "all_missing")

    def test_detect_suspicious_missingness_zero_percent(self):
        """Test detection of features with exactly 0% missing."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "zero_missing": [1, 2],
            }
        )
        detector = AnomalyDetector(df, patient_id_column="patient_id")
        anomalies = detector.detect_susicious_missingness_patterns()

        self.assertEqual(len(anomalies), 1)
        self.assertEqual(anomalies[0]["issue_type"], "zero_missing")

    def test_detect_all_integration(self):
        """Test detect_all combines all anomaly types."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3"],
                "age": [65, 70, 999],
                "constant_feature": [42, 42, 42],
                "zero_missing": [1, 2, 3],
            }
        )
        detector = AnomalyDetector(df, patient_id_column="patient_id")
        results = detector.detect_all()

        self.assertIn("zscore_outliers", results)
        self.assertIn("constant_features", results)
        self.assertIn("suspicious_missingness", results)

    def test_report_anomalies_no_anomalies(self):
        """Test report when no anomalies are found."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1"],
                "value": [42],
            }
        )
        detector = AnomalyDetector(df, patient_id_column="patient_id")
        results = detector.detect_all()
        report = detector.report_anomalies()

        self.assertIn("PAT2VEC ANOMALY DETECTION REPORT", report)
        self.assertIn("Total Anomalies:", report)

    def test_export_report_csv_structure(self):
        """Test export_report creates valid CSV with correct structure."""
        import tempfile

        df = pd.DataFrame(
            {
                "patient_id": ["P1"],
                "value": [42],
            }
        )
        detector = AnomalyDetector(df, patient_id_column="patient_id")
        results = detector.detect_all()

        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
            output_path = f.name

        detector.export_report(output_path)

        with open(output_path) as f:
            content = f.read()

        self.assertIn("anomaly_category", content)

    def test_empty_dataframe_handling(self):
        """Test handling of empty DataFrames."""
        df = pd.DataFrame()
        detector = AnomalyDetector(df)

        self.assertEqual(len(detector.detect_zscore_outliers()), 0)
        self.assertEqual(len(detector.detect_iqr_outliers()), 0)
        self.assertEqual(len(detector.detect_constant_features()), 0)
        self.assertEqual(len(detector.detect_susicious_missingness_patterns()), 0)


if __name__ == "__main__":
    unittest.main()
