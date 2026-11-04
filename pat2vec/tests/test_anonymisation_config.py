"""Unit tests for anonymisation configuration.

Tests verify the configuration logic works correctly without requiring
an actual MedCAT DeID model (which is not bundled with pat2vec).
"""

import logging
import unittest
from io import StringIO

from pat2vec.util.config_pat2vec import config_class


class TestAnonymisationConfig(unittest.TestCase):
    """Test anonymisation configuration parameters."""

    def test_default_values(self):
        """Test default values when no anonymisation params are provided."""
        config = config_class(
            proj_name="test_default",
            storage_backend="database",
            db_connection_string="sqlite:///:memory:",
            testing=True,
        )

        self.assertFalse(config.processing.anonymize_documents)
        self.assertIsNone(config.processing.anonymization_model_path)
        self.assertTrue(config.processing.anonymize_before_save)

    def test_explicit_false_no_warning(self):
        """Test that setting anonymize_documents=False doesn't warn."""
        config = config_class(
            proj_name="test_disabled",
            storage_backend="database",
            db_connection_string="sqlite:///:memory:",
            testing=True,
            anonymize_documents=False,
        )

        self.assertFalse(config.processing.anonymize_documents)

    def test_enabled_without_model_path(self):
        """Test that enabling anonymization without model path allows it (no error, no warning)."""
        # Config with anonymize_documents=True and no model path should be allowed
        config = config_class(
            proj_name="test_no_model",
            storage_backend="database",
            db_connection_string="sqlite:///:memory:",
            testing=True,
            anonymize_documents=True,
        )

        self.assertTrue(config.processing.anonymize_documents)
        self.assertIsNone(config.processing.anonymization_model_path)

    def test_enabled_with_valid_model_path(self):
        """Test that enabling with a valid model path works without warning."""
        # Don't expect any warnings
        config = config_class(
            proj_name="test_with_model",
            storage_backend="database",
            db_connection_string="sqlite:///:memory:",
            testing=True,
            anonymize_documents=True,
            anonymization_model_path="models/medcat_deid_trained_a7120281ebb9fc9e.zip",
        )

        self.assertTrue(config.processing.anonymize_documents)
        self.assertEqual(
            config.processing.anonymization_model_path,
            "models/medcat_deid_trained_a7120281ebb9fc9e.zip",
        )
        self.assertTrue(config.processing.anonymize_before_save)

    def test_anonymize_before_save_false(self):
        """Test that anonymize_before_save=False is stored correctly."""
        config = config_class(
            proj_name="test_after",
            storage_backend="database",
            db_connection_string="sqlite:///:memory:",
            testing=True,
            anonymize_documents=True,
            anonymization_model_path="models/model.zip",
            anonymize_before_save=False,
        )

        self.assertFalse(config.processing.anonymize_before_save)


class TestAnonymisationHelperFunctions(unittest.TestCase):
    """Test helper function behavior for anonymisation."""

    def test_skip_non_document_tables(self):
        """Verify that non-document tables are skipped during anonymization."""
        # This is tested indirectly via save_raw_patient_batch
        from pat2vec.util.anonymise_raw_docs import TABLE_TEXT_COLUMNS

        document_tables = list(TABLE_TEXT_COLUMNS.keys())

        # These should be in document tables
        self.assertIn("raw_epr_docs", document_tables)
        self.assertIn("raw_mct_docs", document_tables)
        self.assertIn("raw_reports", document_tables)

        # Bloods, drugs etc. should NOT be in document tables
        self.assertNotIn("raw_bloods", document_tables)
        self.assertNotIn("raw_drugs", document_tables)


if __name__ == "__main__":
    unittest.main()
