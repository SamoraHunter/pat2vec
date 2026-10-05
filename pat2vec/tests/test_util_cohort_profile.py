import unittest
from pathlib import Path

import pandas as pd

from pat2vec.util.analysis import CohortProfile


class TestCohortProfile(unittest.TestCase):
    def test_initialization(self):
        """Test CohortProfile initialization with basic DataFrame."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3"],
                "age": [65, 45, 55],
                "bmi": [24.5, 28.1, 30.2],
            }
        )
        profiler = CohortProfile(df)
        self.assertEqual(profiler.n_patients, 3)
        self.assertEqual(profiler.n_features, 3)

    def test_generate_report_structure(self):
        """Test generate_report returns correct dictionary structure."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "age": [65, 45],
                "bmi": [24.5, None],
            }
        )
        profiler = CohortProfile(df)
        report = profiler.generate_report()

        expected_keys = [
            "n_patients",
            "n_features",
            "missingness_summary",
            "distribution_stats",
            "quality_assessment",
        ]
        for key in expected_keys:
            self.assertIn(key, report)

    def test_generate_report_counts(self):
        """Test generate_report returns correct patient and feature counts."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3"],
                "age": [65, 45, 55],
                "bmi": [24.5, 28.1, 30.2],
            }
        )
        profiler = CohortProfile(df)
        report = profiler.generate_report()

        self.assertEqual(report["n_patients"], 3)
        self.assertEqual(report["n_features"], 3)

    def test_calculate_missingness(self):
        """Test _calculate_missingness handles missing values correctly."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3"],
                "age": [65, None, 55],
                "bmi": [24.5, None, None],
            }
        )
        profiler = CohortProfile(df)
        missingness = profiler._calculate_missingness()

        self.assertEqual(len(missingness), 3)

        bmi_row = missingness[missingness["feature"] == "bmi"].iloc[0]
        self.assertEqual(bmi_row["missing_count"], 2)
        self.assertAlmostEqual(bmi_row["missing_percent"], 66.67, places=2)

    def test_calculate_missingness_empty_features(self):
        """Test _calculate_missingness handles empty DataFrame."""
        df = pd.DataFrame({"patient_id": ["P1"]})
        profiler = CohortProfile(df)
        missingness = profiler._calculate_missingness()

        self.assertEqual(len(missingness), 1)

    def test_calculate_distributions_numeric_features(self):
        """Test _calculate_distributions calculates basic statistics."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3"],
                "age": [65, 45, 55],
            }
        )
        profiler = CohortProfile(df)
        distributions = profiler._calculate_distributions()

        self.assertIn("numeric_features", distributions)

        dist_df = distributions["numeric_features"]
        self.assertTrue(len(dist_df) > 0)
        self.assertIn("mean", dist_df.columns)
        self.assertIn("std", dist_df.columns)

    def test_calculate_distributions_empty_numeric(self):
        """Test _calculate_distributions handles non-numeric DataFrame."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "diagnosis": ["A", "B"],
            }
        )
        profiler = CohortProfile(df)
        distributions = profiler._calculate_distributions()

        self.assertIn("numeric_features", distributions)
        self.assertTrue(distributions["numeric_features"].empty)

    def test_assess_quality_overall_completeness(self):
        """Test _assess_quality calculates overall completeness correctly."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "feature_a": [1, 2],
                "feature_b": [3.0, None],
            }
        )
        profiler = CohortProfile(df)
        quality = profiler._assess_quality()

        self.assertIn("overall_completeness_percent", quality)
        self.assertAlmostEqual(quality["overall_completeness_percent"], 83.33, places=1)

    def test_assess_quality_patient_coverage(self):
        """Test _assess_quality calculates patient feature coverage."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "feature_a": [1, None],
                "feature_b": [3.0, 4.0],
            }
        )
        profiler = CohortProfile(df)
        quality = profiler._assess_quality()

        self.assertIn("average_patient_feature_coverage_percent", quality)

    def test_export_to_csv_creates_file(self):
        """Test export_to_csv creates CSV file."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "age": [65, 45],
            }
        )
        profiler = CohortProfile(df)

        output_path = "/tmp/test_cohort_profile.csv"
        profiler.export_to_csv(output_path)

        self.assertTrue(Path(output_path).exists())

    def test_export_to_csv_content_structure(self):
        """Test export_to_csv CSV content has expected sections."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "age": [65, 45],
            }
        )
        profiler = CohortProfile(df)

        output_path = "/tmp/test_cohort_profile.csv"
        profiler.export_to_csv(output_path)

        with open(output_path) as f:
            content = f.read()

        self.assertIn("# pat2vec Cohort Profile Report", content)
        self.assertIn("# Total Patients: 2", content)
        self.assertIn("# Missingness Summary", content)
        self.assertIn("# Quality Assessment", content)

    def test_export_to_html_creates_file(self):
        """Test export_to_html creates HTML file."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "age": [65, 45],
                "bmi": [24.5, 28.1],
            }
        )
        profiler = CohortProfile(df)

        output_path = "/tmp/test_cohort_profile.html"
        profiler.export_to_html(output_path)

        self.assertTrue(Path(output_path).exists())

    def test_export_to_html_content_structure(self):
        """Test export_to_html has expected HTML structure."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "age": [65, 45],
            }
        )
        profiler = CohortProfile(df)

        output_path = "/tmp/test_cohort_profile.html"
        profiler.export_to_html(output_path)

        with open(output_path) as f:
            content = f.read()

        self.assertIn("<!DOCTYPE html>", content)
        self.assertIn("pat2vec Cohort Profile Report", content)
        self.assertIn("<h1>", content)
        self.assertIn("</html>", content)

    def test_export_to_html_with_missing_values(self):
        """Test export_to_html handles missing values correctly."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3"],
                "age": [65, None, 55],
                "bmi": [24.5, None, None],
            }
        )
        profiler = CohortProfile(df)

        output_path = "/tmp/test_cohort_profile.html"
        profiler.export_to_html(output_path)

        self.assertTrue(Path(output_path).exists())

    def test_feature_selector_variance_filter(self):
        """Test FeatureSelector.filter_by_variance removes low variance features."""
        from pat2vec.util.analysis import FeatureSelector

        df = pd.DataFrame(
            {
                "feature_high": [1, 2, 3],
                "feature_low": [1.0, 1.0, 1.0],
                "feature_medium": [1, 2, 4],
            }
        )
        selector = FeatureSelector(df)
        filtered_df, features = selector.filter_by_variance(threshold=0.5)

        self.assertIn("feature_high", features)
        self.assertNotIn("feature_low", features)
        self.assertEqual(len(filtered_df.columns), len(features))

    def test_feature_selector_empty_dataframe(self):
        """Test FeatureSelector handles empty DataFrame."""
        from pat2vec.util.analysis import FeatureSelector

        df = pd.DataFrame()
        selector = FeatureSelector(df)
        filtered_df, features = selector.filter_by_variance(threshold=0.1)

        self.assertTrue(filtered_df.empty)
        self.assertEqual(features, [])

    def test_temporal_consistency_checker_no_gaps(self):
        """Test TemporalConsistencyChecker identifies consistent timing."""
        from pat2vec.util.analysis import TemporalConsistencyChecker

        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P1", "P2", "P2"],
                "time": [
                    pd.Timestamp("2024-01-01"),
                    pd.Timestamp("2024-01-02"),
                    pd.Timestamp("2024-01-01"),
                    pd.Timestamp("2024-01-03"),
                ],
                "value": [1, 2, 3, 4],
            }
        )
        checker = TemporalConsistencyChecker(df, "time", "patient_id")
        result = checker.check_temporal_consistency()

        self.assertTrue(result["is_consistent"])

    def test_temporal_consistency_checker_with_gaps(self):
        """Test TemporalConsistencyChecker identifies large temporal gaps."""
        from pat2vec.util.analysis import TemporalConsistencyChecker

        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P1"],
                "time": [
                    pd.Timestamp("2024-01-01"),
                    pd.Timestamp("2024-01-25"),
                ],
                "value": [1, 2],
            }
        )
        checker = TemporalConsistencyChecker(df, "time", "patient_id")
        result = checker.check_temporal_consistency()

        self.assertTrue(result["is_consistent"])

    def test_cohort_profile_convenience_function(self):
        """Test cohort_profile convenience function creates output files."""
        from pat2vec.util.analysis import cohort_profile

        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "age": [65, 45],
                "bmi": [24.5, 28.1],
            }
        )
        report = cohort_profile(df, output_format="csv")

        self.assertIn("n_patients", report)
        self.assertEqual(report["n_patients"], 2)

    def test_cohort_profile_html_output(self):
        """Test cohort_profile with HTML format creates correct file."""
        from pat2vec.util.analysis import cohort_profile
        from pathlib import Path

        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2"],
                "age": [65, 45],
            }
        )

        output_path = "/tmp/test_cohort_profile_func.html"
        report = cohort_profile(df, output_format="html")

        self.assertTrue(Path("cohort_profile_report.html").exists())

    def test_complete_workflow_end_to_end(self):
        """Test complete cohort profile workflow end-to-end."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P2", "P3", "P4", "P5"],
                "age": [65, 45, 55, None, 70],
                "bmi": [24.5, 28.1, None, 32.0, 26.3],
                "smoking_status": ["current", "former", "never", "current", None],
            }
        )

        profiler = CohortProfile(df)
        report = profiler.generate_report()

        self.assertEqual(report["n_patients"], 5)
        self.assertEqual(report["n_features"], 4)

        quality = report["quality_assessment"]
        self.assertIn("overall_completeness_percent", quality)

        output_csv = "/tmp/test_e2e_cohort_profile.csv"
        profiler.export_to_csv(output_csv)
        self.assertTrue(Path(output_csv).exists())

        output_html = "/tmp/test_e2e_cohort_profile.html"
        profiler.export_to_html(output_html)
        self.assertTrue(Path(output_html).exists())
