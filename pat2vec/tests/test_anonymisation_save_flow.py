"""Unit tests for anonymization save flow.

Tests verify that:
1. Document text columns are properly anonymized before saving to DB
2. Original unredacted text columns are dropped after anonymization
3. Anonymized versions (with _anonymized suffix) are preserved

This test uses mocking to avoid requiring an actual DeId model file.
"""

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest


class TestAnonymisationDataFrameOperations:
    """Test that anonymization_dataframe functions work correctly with mocked DeId."""

    @pytest.fixture(autouse=True)
    def setup_mocks(self):
        """Set up mocks for MedCAT and related dependencies."""
        self.mocks = []

        # Mock MEDCAT_AVAILABLE to True so the module doesn't fail on import
        medcat_patcher = patch(
            "pat2vec.util.anonymisation_deid_documents.MEDCAT_AVAILABLE",
            new=True,
        )
        self.mocks.append(medcat_patcher)
        self.mock_medcat_available = medcat_patcher.start()

        # Mock DeIdModel globally for these tests
        deid_patcher = patch("pat2vec.util.anonymisation_deid_documents.DeIdModel")
        self.mocks.append(deid_patcher)
        self.mock_deid_class = deid_patcher.start()

        # Mock spacy
        spacy_patcher = patch("pat2vec.util.anonymisation_deid_documents.spacy")
        self.mocks.append(spacy_patcher)
        self.mock_spacy = spacy_patcher.start()

        # Mock Path.exists globally
        path_patcher = patch("pathlib.Path.exists", return_value=True)
        self.mocks.append(path_patcher)
        path_patcher.start()

        # Yield to allow tests to run, then cleanup
        yield

        # Cleanup all patches
        for mock in reversed(self.mocks):
            mock.stop()

    def test_mct_anonymization_creates_and_preserves_anonymized_columns(self):
        """Test MCT documents get both original and _anonymized columns after anonymization."""
        from pat2vec.util.anonymisation_deid_documents import DeIdAnonymizer

        # Create MCT-like DataFrame
        df = pd.DataFrame(
            {
                "client_idcode": ["P001"],
                "document_guid": ["guid123"],
                "observation_valuetext_analysed": [
                    "Patient John Smith had appointment on 2024-01-01 at St Thomas' Hospital",
                ],
            },
        )

        # Setup mock model instance
        mock_model_instance = MagicMock()
        # deid_multi_texts should be called on the model_instance, not on mock_deid_class
        mock_model_instance.deid_multi_texts.return_value = ["***REDACTED***"]
        mock_model_instance.cat._addl_ner = [MagicMock()]
        mock_model_instance.pii_labels = ["PERSON", "DATE"]
        self.mock_deid_class.load_model_pack.return_value = mock_model_instance

        # Setup spacy mocks
        self.mock_spacy.tokens.Span.has_extension.return_value = False

        # Create anonymizer and load model
        anonymizer = DeIdAnonymizer(model_path="models/test_deid.zip")

        # Anonymize the dataframe
        result = anonymizer.anonymize_dataframe(
            df=df,
            text_columns=["observation_valuetext_analysed"],  # Only this column exists
            suffix="_anonymized",
            inplace=False,
        )

        # Verify the anonymization was called with correct texts
        mock_model_instance.deid_multi_texts.assert_called_once()

        # Get the texts that were passed to deid_multi_texts
        called_args = mock_model_instance.deid_multi_texts.call_args[0][0]
        assert len(called_args) == 1, "Should anonymize one column with one text"
        assert "John Smith" in called_args[0], "Original PII should be present"

        # Check result columns - should have BOTH original and anonymized columns
        assert (
            "observation_valuetext_analysed" in result.columns
        ), "Original column should be present after anonymization"
        assert (
            "observation_valuetext_analysed_anonymized" in result.columns
        ), "Anonymized column should be added with _anonymized suffix"

    def test_textual_obs_anonymization(self):
        """Test textual obs get both original and _anonymized columns."""
        from pat2vec.util.anonymisation_deid_documents import DeIdAnonymizer

        df = pd.DataFrame(
            {
                "client_idcode": ["P001"],
                "textualObs": ["Free text observation about patient condition"],
            },
        )

        mock_model_instance = MagicMock()
        mock_model_instance.deid_multi_texts.return_value = ["***REDACTED***"]
        mock_model_instance.cat._addl_ner = [MagicMock()]
        self.mock_deid_class.load_model_pack.return_value = mock_model_instance
        self.mock_spacy.tokens.Span.has_extension.return_value = False

        anonymizer = DeIdAnonymizer(model_path="models/test_deid.zip")

        result = anonymizer.anonymize_dataframe(
            df=df,
            text_columns=["textualObs"],
            suffix="_anonymized",
            inplace=False,
        )

        # Check result columns
        assert "textualObs" in result.columns, "Original textualObs should be present"
        assert (
            "textualObs_anonymized" in result.columns
        ), "Anonymized textualObs should be added"

    def test_epic_clinical_notes_anonymization(self):
        """Test Epic clinical notes get both original and _anonymized columns."""
        from pat2vec.util.anonymisation_deid_documents import DeIdAnonymizer

        df = pd.DataFrame(
            {
                "client_idcode": ["P001"],
                "document_Name": ["Clinic Note - Dr Smith"],
                "document_Content": [
                    "Detailed clinical note content about patient history",
                ],
            },
        )

        mock_model_instance = MagicMock()

        # Simulate processing multiple texts
        def deid_multi_texts_mock(texts, **kwargs):
            return ["***REDACTED***"] * len(texts)

        mock_model_instance.deid_multi_texts.side_effect = deid_multi_texts_mock
        mock_model_instance.cat._addl_ner = [MagicMock()]
        self.mock_deid_class.load_model_pack.return_value = mock_model_instance
        self.mock_spacy.tokens.Span.has_extension.return_value = False

        anonymizer = DeIdAnonymizer(model_path="models/test_deid.zip")

        result = anonymizer.anonymize_dataframe(
            df=df,
            text_columns=["document_Content", "document_Name"],
            suffix="_anonymized",
            inplace=False,
        )

        # Check result columns
        assert (
            "document_Content" in result.columns
        ), "Original document_Content should be present"
        assert (
            "document_Content_anonymized" in result.columns
        ), "Anonymized document_Content should be added"

    def test_drop_original_columns_after_anonymization(self):
        """Test that original text columns can be dropped while keeping anonymized versions."""
        from pat2vec.util.anonymisation_deid_documents import DeIdAnonymizer
        from pat2vec.util.anonymise_raw_docs import get_text_columns_for_table

        df = pd.DataFrame(
            {
                "client_idcode": ["P001"],
                "document_guid": ["guid123"],
                "observation_valuetext_analysed": [
                    "Patient John Smith had appointment on 2024-01-01",
                ],
            },
        )

        mock_model_instance = MagicMock()
        mock_model_instance.deid_multi_texts.return_value = ["***REDACTED***"]
        mock_model_instance.cat._addl_ner = [MagicMock()]
        self.mock_deid_class.load_model_pack.return_value = mock_model_instance
        self.mock_spacy.tokens.Span.has_extension.return_value = False

        anonymizer = DeIdAnonymizer(model_path="models/test_deid.zip")

        # Step 1: Anonymize (creates _anonymized columns)
        result = anonymizer.anonymize_dataframe(
            df=df,
            text_columns=["observation_valuetext_analysed"],
            suffix="_anonymized",
            inplace=False,
        )

        # Step 2: Simulate the drop logic from helper_functions.py
        text_columns = get_text_columns_for_table("raw_mct_docs")

        cols_to_drop = [
            col
            for col in result.columns
            if col in text_columns and not col.endswith("_anonymized")
        ]

        final_df = result.drop(columns=cols_to_drop)

        # Verify: original column should be dropped, anonymized version remains
        assert (
            "observation_valuetext_analysed" not in final_df.columns
        ), "Original text column should be dropped"
        assert (
            "observation_valuetext_analysed_anonymized" in final_df.columns
        ), "Anonymized column should remain"

    def test_column_mapping_for_text_columns(self):
        """Test that get_text_columns_for_table returns all expected columns."""
        from pat2vec.util.anonymise_raw_docs import get_text_columns_for_table

        # Test each table type
        assert "body_analysed" in get_text_columns_for_table("raw_epr_docs")
        assert "observation_valuetext_analysed" in get_text_columns_for_table(
            "raw_mct_docs",
        ), "MCT docs should have observation_valuetext_analysed listed"
        assert "textualObs" in get_text_columns_for_table(
            "raw_textual_obs",
        ), "Textual obs should have textualObs listed"
        assert "body_analysed" in get_text_columns_for_table(
            "raw_mct_docs",
        ), "MCT docs should also include body_analysed if present"

    def test_unknown_table_raises_error(self):
        """Test that unknown table names raise ValueError."""
        from pat2vec.util.anonymise_raw_docs import anonymize_dataframe_for_raw_table

        df = pd.DataFrame({"client_idcode": ["P001"], "text": ["test"]})

        with pytest.raises(ValueError, match="Unknown table name") as exc_info:
            anonymize_dataframe_for_raw_table(
                df=df, table_name="unknown_table", model_path="models/test_deid.zip"
            )

        assert "Unknown table name" in str(exc_info.value)
        assert "unknown_table" in str(exc_info.value)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
