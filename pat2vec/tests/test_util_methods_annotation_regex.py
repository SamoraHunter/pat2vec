import unittest

import pandas as pd

from pat2vec.util.methods_annotation_regex import (
    RegexPatternCache,
    append_regex_term_counts,
    calculate_regex_statistics,
    compile_patterns_cache,
    count_regex_patterns_per_row,
    extract_regex_matches,
    extract_temporal_patterns,
    regex_pattern_classification,
)


class TestMethodsAnnotationRegex(unittest.TestCase):
    def test_append_regex_term_counts(self):
        df = pd.DataFrame(
            {
                "body_analysed": [
                    "Patient has diabetes and hypertension.",
                    "No significant history.",
                    "Diabetes mentioned twice. Diabetes.",
                ],
            },
        )
        terms = ["diabetes", "hypertension", "asthma"]
        result_df = append_regex_term_counts(df, terms)

        self.assertEqual(result_df.iloc[0]["diabetes"], 1)
        self.assertEqual(result_df.iloc[2]["diabetes"], 2)
        self.assertEqual(result_df.iloc[1]["diabetes"], 0)

    def test_append_regex_term_counts_advanced(self):
        """Test with custom column name and debug flag enabled."""
        df = pd.DataFrame(
            {
                "clinical_notes": [
                    "Patient has fever and dry cough. Fever persistent.",
                    "No symptoms recorded.",
                ],
            },
        )
        terms = ["fever", "cough"]

        # Verify that the debug flag triggers logging
        with self.assertLogs(
            "pat2vec.util.methods_annotation_regex",
            level="DEBUG",
        ) as cm:
            result_df = append_regex_term_counts(
                df,
                terms,
                text_column="clinical_notes",
                debug=True,
            )
            self.assertTrue(
                any("append_regex_term_counts df:" in line for line in cm.output),
            )

        self.assertEqual(result_df.iloc[0]["fever"], 2)
        self.assertEqual(result_df.iloc[0]["cough"], 1)
        self.assertEqual(result_df.iloc[1]["fever"], 0)
        self.assertEqual(result_df.iloc[1]["cough"], 0)

    def test_append_regex_term_counts_complex_patterns(self):
        """Test with complex regex patterns and numeric values."""
        df = pd.DataFrame({"body_analysed": ["Weight is 75kg, height is 180cm"]})
        # Match weight or height patterns
        terms = [r"\d+kg", r"\d+cm"]
        result = append_regex_term_counts(df, terms)
        self.assertEqual(result.iloc[0][r"\d+kg"], 1)
        self.assertEqual(result.iloc[0][r"\d+cm"], 1)


class TestExtractRegexMatches(unittest.TestCase):
    def test_extract_first_match(self):
        df = pd.DataFrame(
            {"body_analysed": ["Patient has diabetes type 2.", "Healthy patient."]},
        )
        terms = ["diabetes", "hypertension"]
        result_df = extract_regex_matches(df, terms, return_all=False)

        self.assertEqual(result_df.iloc[0]["diabetes_matches"], "diabetes")
        self.assertIsNone(result_df.iloc[1]["diabetes_matches"])
        self.assertIsNone(result_df.iloc[0]["hypertension_matches"])

    def test_extract_all_matches(self):
        df = pd.DataFrame(
            {"body_analysed": ["Diabetes. Diabetes again.", "No matches."]},
        )
        terms = ["diabetes"]
        result_df = extract_regex_matches(df, terms, return_all=True)

        self.assertEqual(
            result_df.iloc[0]["diabetes_matches"], ["Diabetes", "Diabetes"]
        )
        self.assertIsNone(result_df.iloc[1]["diabetes_matches"])

    def test_case_sensitivity(self):
        df = pd.DataFrame(
            {"body_analysed": ["DIABETES and diabetes.", "Hypertension."]},
        )
        terms = ["diabetes"]

        result_insensitive = extract_regex_matches(df, terms, case_sensitive=False)
        self.assertEqual(result_insensitive.iloc[0]["diabetes_matches"], "DIABETES")

        result_sensitive = extract_regex_matches(df, terms, case_sensitive=True)
        self.assertIsNone(result_sensitive.iloc[1]["diabetes_matches"])


class TestRegexPatternClassification(unittest.TestCase):
    def test_binary_flags_single_pattern(self):
        df = pd.DataFrame(
            {
                "body_analysed": [
                    "Patient has diabetes.",
                    "No disease.",
                    "Diabetes present. Diabetes again.",
                ]
            },
        )
        terms = ["diabetes"]
        result_df = regex_pattern_classification(df, terms)

        self.assertEqual(result_df.iloc[0]["has_diabetes"], 1)
        self.assertEqual(result_df.iloc[1]["has_diabetes"], 0)
        self.assertEqual(result_df.iloc[2]["has_diabetes"], 1)

    def test_multi_label_classification(self):
        df = pd.DataFrame(
            {
                "body_analysed": [
                    "Patient has diabetes and hypertension.",
                    "Only hypertension.",
                    "No known conditions.",
                ],
            },
        )
        terms = ["diabetes", "hypertension"]
        result_df = regex_pattern_classification(df, terms)

        self.assertEqual(result_df.iloc[0]["has_diabetes"], 1)
        self.assertEqual(result_df.iloc[0]["has_hypertension"], 1)
        self.assertEqual(result_df.iloc[1]["has_diabetes"], 0)
        self.assertEqual(result_df.iloc[1]["has_hypertension"], 1)

    def test_custom_threshold(self):
        df = pd.DataFrame(
            {"body_analysed": ["Diabetes. Diabetes.", "Diabetes."]},
        )
        terms = ["diabetes"]

        result_threshold_1 = regex_pattern_classification(df, terms, threshold=1)
        self.assertEqual(result_threshold_1.iloc[0]["has_diabetes"], 1)
        self.assertEqual(result_threshold_1.iloc[1]["has_diabetes"], 1)

        result_threshold_3 = regex_pattern_classification(df, terms, threshold=3)
        self.assertEqual(result_threshold_3.iloc[0]["has_diabetes"], 0)


class TestCalculateRegexStatistics(unittest.TestCase):
    def test_patient_level_aggregates(self):
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P1", "P2"],
                "diabetes_count": [2, 3, 1],
                "hypertension_count": [0, 1, 2],
            },
        )

        result_df = calculate_regex_statistics(
            df,
            patient_id_column="patient_id",
            pattern_columns=["diabetes_count", "hypertension_count"],
        )

        p1_row = result_df[result_df["patient_id"] == "P1"].iloc[0]
        self.assertEqual(p1_row["total_diabetes_count"], 5)
        self.assertEqual(p1_row["avg_diabetes_count_per_doc"], 2.5)
        self.assertEqual(p1_row["max_diabetes_count_single_doc"], 3)

    def test_temporal_statistics(self):
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P1"],
                "diabetes_count": [2, 3],
                "admission_date": ["2024-01-01", "2024-01-15"],
            },
        )

        result_df = calculate_regex_statistics(
            df,
            patient_id_column="patient_id",
            pattern_columns=["diabetes_count"],
            timestamp_column="admission_date",
        )

        p1_row = result_df[result_df["patient_id"] == "P1"].iloc[0]
        self.assertEqual(p1_row["total_diabetes_count"], 5)


class TestCompilePatternsCache(unittest.TestCase):
    def test_compiles_correctly(self):
        patterns = ["diabetes", r"\d+kg"]
        compiled = compile_patterns_cache(patterns)

        self.assertIn("diabetes", compiled)
        self.assertIn(r"\d+kg", compiled)

        result = compiled["diabetes"].findall("Patient has diabetes.")
        self.assertEqual(result, ["diabetes"])

    def test_multiple_calls_same_result(self):
        patterns = ["test"]
        compiled1 = compile_patterns_cache(patterns)
        compiled2 = compile_patterns_cache(patterns)

        self.assertIsNot(compiled1, compiled2)
        self.assertEqual(list(compiled1.keys()), list(compiled2.keys()))


class TestRegexPatternCache(unittest.TestCase):
    def test_get_cached_patterns(self):
        cache = RegexPatternCache()
        patterns = ["diabetes", "hypertension"]

        result1 = cache.get_patterns("epr_docs", patterns)
        result2 = cache.get_patterns("epr_docs", patterns)

        self.assertIn("diabetes", result1)
        self.assertEqual(result1, result2)

    def test_different_data_types(self):
        cache = RegexPatternCache()
        patterns = ["test"]

        result1 = cache.get_patterns("type_a", patterns)
        result2 = cache.get_patterns("type_b", patterns)

        self.assertIsNotNone(result1)
        self.assertIsNotNone(result2)

    def test_clear_cache(self):
        cache = RegexPatternCache()
        patterns = ["diabetes"]

        cache.get_patterns("epr_docs", patterns)
        self.assertIn("epr_docs", cache._cache)

        cache.clear("epr_docs")
        self.assertNotIn("eprdocs", cache._cache)

    def test_clear_all(self):
        cache = RegexPatternCache()

        cache.get_patterns("type_a", ["pattern1"])
        cache.get_patterns("type_b", ["pattern2"])

        cache.clear()
        self.assertEqual(len(cache._cache), 0)


class TestCountRegexPatternsPerRow(unittest.TestCase):
    def test_multiple_pattern_groups(self):
        df = pd.DataFrame(
            {"body_analysed": ["Diabetes and heart failure.", "Healthy patient."]},
        )
        patterns_dict = {
            "cardiovascular": ["diabetes", "heart"],
            "respiratory": ["asthma", "copd"],
        }

        result_df = count_regex_patterns_per_row(df, patterns_dict)

        self.assertEqual(result_df.iloc[0]["cardiovascular_diabetes_count"], 1)
        self.assertEqual(result_df.iloc[0]["cardiovascular_heart_count"], 1)
        self.assertEqual(result_df.iloc[1]["cardiovascular_diabetes_count"], 0)


class TestExtractTemporalPatterns(unittest.TestCase):
    def test_date_extraction(self):
        df = pd.DataFrame(
            {"body_analysed": ["Admission date: 15/03/2024.", "No dates here."]},
        )

        result_df = extract_temporal_patterns(df, pattern_types=["date"])

        self.assertGreater(len(result_df.iloc[0]["date_matches"]), 0)
        self.assertEqual(len(result_df.iloc[1]["date_matches"]), 0)

    def test_time_extraction(self):
        df = pd.DataFrame(
            {"body_analysed": ["Time: 14:30. Another time: 2PM."]},
        )

        result_df = extract_temporal_patterns(df, pattern_types=["time"])

        self.assertGreater(len(result_df.iloc[0]["time_matches"]), 0)

    def test_duration_extraction(self):
        df = pd.DataFrame(
            {"body_analysed": ["Treatment for 5 days. Another session: 2 hours."]},
        )

        result_df = extract_temporal_patterns(df, pattern_types=["duration"])

        self.assertGreater(len(result_df.iloc[0]["duration_matches"]), 0)


if __name__ == "__main__":
    unittest.main()
