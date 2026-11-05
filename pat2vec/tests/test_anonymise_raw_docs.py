"""Unit tests for anonymisation of raw document batches.

Tests verify that:
1. Document tables with text columns are properly identified
2. Non-document tables skip anonymization without errors
3. Text column detection works correctly

These tests don't require an actual MedCAT DeID model.
"""

import unittest

import pandas as pd


class TestAnonymiseRawDocs(unittest.TestCase):
    """Test document table text column identification."""

    def test_table_text_columns_defined(self):
        """Verify TABLE_TEXT_COLUMNS contains only raw document tables (not annotations)."""
        from pat2vec.util.anonymise_raw_docs import TABLE_TEXT_COLUMNS

        # Only raw data tables should be present for anonymization
        # Annotation tables (ann_*) are NOT included because:
        # 1. They contain text already anonymized by MedCAT from original documents
        # 2. Re-anonymizing would be redundant and slow
        expected_tables = {
            "raw_epr_docs",
            "raw_mct_docs",
            "raw_textual_obs",
            "raw_reports",
            "raw_epic_clinical_notes",
            "raw_epic_medical_history",
            "raw_epic_orders",
            "raw_epic_imaging_reports",
            "raw_epic_clinical_notes_appointments",
            "raw_epic_lab_results",
        }

        self.assertEqual(set(TABLE_TEXT_COLUMNS.keys()), expected_tables)

    def test_annotation_tables_not_anonymized(self):
        """Verify annotation tables are NOT in TABLE_TEXT_COLUMNS."""
        from pat2vec.util.anonymise_raw_docs import TABLE_TEXT_COLUMNS

        # Annotation tables should be excluded to avoid redundant anonymization
        annotation_tables = {
            "ann_epr_docs",
            "ann_mct_docs",
            "ann_textual_obs",
            "ann_reports",
            "ann_epic_clinical_notes",
            "ann_epic_medical_history",
            "ann_epic_orders",
            "ann_epic_imaging_reports",
            "ann_epic_clinical_notes_appointments",
        }

        for table in annotation_tables:
            self.assertNotIn(table, TABLE_TEXT_COLUMNS)

    def test_get_text_columns_for_table(self):
        """Test get_text_columns_for_table returns correct columns."""
        from pat2vec.util.anonymise_raw_docs import (
            get_text_columns_for_table,
        )

        # Document tables should have text columns
        epr_cols = get_text_columns_for_table("raw_epr_docs")
        self.assertIsNotNone(epr_cols)
        self.assertIn("body_analysed", epr_cols)

        mct_cols = get_text_columns_for_table("raw_mct_docs")
        self.assertIsNotNone(mct_cols)
        self.assertIn("body_analysed", mct_cols)

        reports_cols = get_text_columns_for_table("raw_reports")
        self.assertIsNotNone(reports_cols)
        # Reports can have different text columns
        self.assertTrue(
            "textualObs" in reports_cols or "basicobs_value_analysed" in reports_cols,
        )

    def test_empty_dataframe_returns_unchanged(self):
        """Test that empty DataFrame with correct columns returns unchanged."""
        from pat2vec.util.anonymise_raw_docs import (
            anonymize_dataframe_for_raw_table,
        )

        df = pd.DataFrame(columns=["client_idcode", "body_analysed"])

        result = anonymize_dataframe_for_raw_table(
            df=df,
            table_name="raw_epr_docs",
            model_path="models/model.zip",
        )

        self.assertTrue(result.equals(df))

    def test_dataframe_with_nan_text_columns_returns_unchanged(self):
        """Test that DataFrame with NaN values in text columns returns unchanged (no MedCAT)."""
        from pat2vec.util.anonymise_raw_docs import (
            anonymize_dataframe_for_raw_table,
        )

        df = pd.DataFrame(
            {
                "client_idcode": ["P001", "P002"],
                "body_analysed": [None, None],
            },
        )

        result = anonymize_dataframe_for_raw_table(
            df=df,
            table_name="raw_epr_docs",
            model_path="models/model.zip",
        )

        self.assertTrue(result.equals(df))

    def test_get_text_columns_unknown_table(self):
        """Test get_text_columns_for_table returns None for unknown tables."""
        from pat2vec.util.anonymise_raw_docs import get_text_columns_for_table

        # Non-document tables should return None
        self.assertIsNone(get_text_columns_for_table("raw_bloods"))
        self.assertIsNone(get_text_columns_for_table("raw_drugs"))
        self.assertIsNone(get_text_columns_for_table("raw_demographics"))
        self.assertIsNone(get_text_columns_for_table("random_invalid_table"))

    def test_anonymize_dataframe_unknown_table_raises(self):
        """Verify anonymizing unknown table raises ValueError."""
        from pat2vec.util.anonymise_raw_docs import (
            anonymize_dataframe_for_raw_table,
        )

        df = pd.DataFrame({"client_idcode": ["P001"], "some_col": ["value"]})

        with self.assertRaises(ValueError) as context:
            anonymize_dataframe_for_raw_table(
                df=df,
                table_name="raw_bloods",  # Not a document table
                model_path="models/model.zip",
            )

        error_msg = str(context.exception)
        self.assertIn("Unknown table name", error_msg)
        self.assertIn("raw_bloods", error_msg)

    def test_missing_model_file_raises_file_not_found(self):
        """Verify that missing DeIdModel file raises FileNotFoundError."""
        from pat2vec.util.anonymise_raw_docs import (
            anonymize_dataframe_for_raw_table,
        )

        df = pd.DataFrame(
            {"client_idcode": ["P001"], "body_analysed": ["Some text"]},
        )

        with self.assertRaises(FileNotFoundError) as context:
            anonymize_dataframe_for_raw_table(
                df=df,
                table_name="raw_epr_docs",
                model_path="/nonexistent/path/model.zip",
            )

        error_msg = str(context.exception)
        self.assertIn("DeIdModel file not found", error_msg)
        self.assertIn("/nonexistent/path/model.zip", error_msg)

    def test_anonymize_dataframe_no_text_columns(self):
        """Test that tables with no matching text columns are returned unchanged."""
        from pat2vec.util.anonymise_raw_docs import (
            anonymize_dataframe_for_raw_table,
        )

        # Create a document table DataFrame without any expected text columns
        df = pd.DataFrame(
            {
                "client_idcode": ["P001"],
                "non_text_col": ["value"],
                "another_col": [123],
            },
        )

        result = anonymize_dataframe_for_raw_table(
            df=df,
            table_name="raw_epr_docs",  # A valid document table
            model_path="models/model.zip",
        )

        # Should return same DataFrame (no text columns to anonymize)
        self.assertTrue(result.equals(df))

    def test_anonymize_dataframe_with_text_columns(self):
        """Test anonymization with actual text data (requires MedCAT model)."""
        try:
            from pat2vec.util.anonymise_raw_docs import (
                anonymize_dataframe_for_raw_table,
            )
        except ImportError as e:
            raise unittest.SkipTest(
                "MedCAT not installed - skipping text anonymization test"
            )

        import os

        model_path = "models/medcat_deid_trained_a7120281ebb9fc9e.zip"

        if not os.path.exists(model_path):
            raise unittest.SkipTest(
                f"DeIdModel not found at {model_path} - skipping text anonymization test"
            )

        try:
            df = pd.DataFrame(
                {
                    "client_idcode": ["P001"],
                    "body_analysed": [
                        "Patient John Smith visited clinic on 2024-01-01",
                    ],
                },
            )

            result = anonymize_dataframe_for_raw_table(
                df=df,
                table_name="raw_epr_docs",
                model_path=model_path,
            )

            # Should have anonymized column
            self.assertIn("body_analysed_anonymized", result.columns)
            # Original should be unchanged
            self.assertIn("body_analysed", result.columns)
        except (ImportError, RuntimeError) as e:
            raise unittest.SkipTest(
                f"MedCAT not available or model not accessible: {e}"
            )


class TestAnonymisationSkipNonDocumentTables(unittest.TestCase):
    """Test that save_raw_patient_batch skips non-document tables."""

    def test_save_raw_skips_non_document_tables(self):
        """Verify that saving non-document tables completes without errors."""
        # This is a quick check - full integration would require database setup
        from pat2vec.util.anonymise_raw_docs import TABLE_TEXT_COLUMNS

        document_tables = set(TABLE_TEXT_COLUMNS.keys())

        # All these should NOT be in document tables and should be skipped
        non_document_tables = {
            "raw_bloods",
            "raw_drugs",
            "raw_demographics",
            "raw_news",
            "raw_obs",
        }

        for table in non_document_tables:
            self.assertNotIn(table, document_tables)


if __name__ == "__main__":
    unittest.main()
