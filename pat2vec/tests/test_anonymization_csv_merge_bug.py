"""Test for body_analysed becoming NaN in CSV mode after anonymization.

This test reproduces the bug where:
1. Files are saved with _anonymized columns (e.g., body_analysed_anonymized) when anonymize_before_save=True
2. When these CSV files are loaded for building merged documents, the _anonymized columns are NOT renamed back
3. This causes body_analysed to be NaN in the merged output

The bug is that DB mode has renaming logic (lines 1022-1054) but CSV mode (lines 1087+) does not.
"""

import os
import shutil
import tempfile
from unittest.mock import MagicMock

import pandas as pd


class TestAnonymizationCSVMergeBug:
    """Test that anonymized columns are renamed back in CSV mode after merge."""

    def setup_method(self):
        """Set up temporary directory and mock configuration."""
        self.test_dir = tempfile.mkdtemp()
        self.config_obj = MagicMock()
        self.config_obj.root_path = self.test_dir
        self.config_obj.proj_name = "test_project"
        self.config_obj.storage_backend = "csv"
        self.config_obj.include_text_sample_in_annots = False
        self.config_obj.pre_document_batch_path = os.path.join(self.test_dir, "docs")
        self.config_obj.pre_document_batch_path_reports = os.path.join(
            self.test_dir,
            "reports",
        )
        self.config_obj.pre_textual_obs_document_batch_path = os.path.join(
            self.test_dir,
            "textual",
        )

        os.makedirs(self.config_obj.pre_document_batch_path)
        os.makedirs(self.config_obj.pre_textual_obs_document_batch_path)
        os.makedirs(self.config_obj.pre_reports_batch_path)

    def teardown_method(self):
        """Clean up temporary resources."""
        shutil.rmtree(self.test_dir)

    def _create_anonymized_epr_csv(self, patient_id: str, anonymized_dir: str) -> None:
        """Create a dummy EPR CSV with anonymized columns (mimicking save_raw_patient_batch)."""
        os.makedirs(anonymized_dir, exist_ok=True)

        df = pd.DataFrame(
            {
                "client_idcode": [patient_id],
                "document_guid": ["doc_001"],
                "body_analysed_anonymized": ["Patient *** visited clinic on ***"],
                "updatetime": ["2026-01-01T10:00:00"],
            },
        )

        csv_path = os.path.join(anonymized_dir, f"{patient_id}.csv")
        df.to_csv(csv_path, index=False)

    def _create_anonymized_textual_obs_csv(
        self,
        patient_id: str,
        anonymized_dir: str,
    ) -> None:
        """Create a dummy textual obs CSV with anonymized columns."""
        os.makedirs(anonymized_dir, exist_ok=True)

        df = pd.DataFrame(
            {
                "client_idcode": [patient_id],
                "textualObs_anonymized": ["Observation *** recorded"],
                "body_analysed_anonymized": ["Text *** redacted"],
                "updatetime": ["2026-01-01T11:00:00"],
            },
        )

        csv_path = os.path.join(anonymized_dir, f"{patient_id}.csv")
        df.to_csv(csv_path, index=False)

    def _create_anonymized_reports_csv(self, patient_id: str) -> None:
        """Create a dummy reports CSV with anonymized columns."""
        os.makedirs(self.config_obj.pre_document_batch_path_reports, exist_ok=True)

        df = pd.DataFrame(
            {
                "client_idcode": [patient_id],
                "body_analysed_anonymized": ["Report *** completed"],
                "updatetime": ["2026-01-01T12:00:00"],
            },
        )

        csv_path = os.path.join(
            self.config_obj.pre_document_batch_path_reports,
            f"{patient_id}.csv",
        )
        df.to_csv(csv_path, index=False)

    def test_epr_anonymized_columns_renamed_in_csv_mode(self):
        """Test that body_analysed_anonymized is renamed to body_analysed in CSV mode."""
        patient_id = "TEST_001"

        self._create_anonymized_epr_csv(
            patient_id,
            self.config_obj.pre_document_batch_path,
        )

        from pat2vec.util.post_processing_build_methods import retrieve_pat_docs_mct_epr

        result = retrieve_pat_docs_mct_epr(
            patient_id,
            self.config_obj,
            columns_epr=["document_guid", "body_analysed", "updatetime"],
        )

        assert not result.empty, "Expected non-empty DataFrame"
        assert (
            "body_analysed" in result.columns
        ), f"body_analysed column missing. Available columns: {list(result.columns)}"

        body_col = result["body_analysed"]
        assert (
            not body_col.isna().all()
        ), "body_analysed contains only NaN values - anonymized column was not renamed"

        first_value = str(body_col.iloc[0])
        assert (
            "[REDACTED" in first_value or "***" in first_value
        ), f"Expected redacted text, got: {first_value}"

    def test_textual_obs_anonymized_columns_renamed_in_csv_mode(self):
        """Test that textualObs_anonymized and body_analysed_anonymized are renamed in CSV mode."""
        patient_id = "TEST_002"

        self._create_anonymized_textual_obs_csv(
            patient_id,
            self.config_obj.pre_textual_obs_document_batch_path,
        )

        from pat2vec.util.post_processing_build_methods import retrieve_pat_docs_mct_epr

        result = retrieve_pat_docs_mct_epr(
            patient_id,
            self.config_obj,
            columns_to=["textualObs", "body_analysed"],
        )

        assert not result.empty, "Expected non-empty DataFrame"

        assert (
            "textualObs" in result.columns
        ), f"textualObs column missing. Available columns: {list(result.columns)}"

        assert (
            "body_analysed" in result.columns
        ), f"body_analysed column missing. Available columns: {list(result.columns)}"

        text_col = result["textualObs"]
        body_col = result["body_analysed"]

        assert (
            not text_col.isna().all()
        ), "textualObs contains only NaN values - anonymized column was not renamed"

        assert (
            not body_col.isna().all()
        ), "body_analysed contains only NaN values - anonymized column was not renamed"

    def test_reports_anonymized_columns_renamed_in_csv_mode(self):
        """Test that body_analysed_anonymized is renamed in reports CSV mode."""
        patient_id = "TEST_003"

        self._create_anonymized_reports_csv(patient_id)

        from pat2vec.util.post_processing_build_methods import retrieve_pat_docs_mct_epr

        result = retrieve_pat_docs_mct_epr(
            patient_id,
            self.config_obj,
            columns_report=["body_analysed"],
        )

        assert not result.empty, "Expected non-empty DataFrame"

        assert (
            "body_analysed" in result.columns
        ), f"body_analysed column missing. Available columns: {list(result.columns)}"

        body_col = result["body_analysed"]
        assert (
            not body_col.isna().all()
        ), "body_analysed contains only NaN values - anonymized column was not renamed"

    def test_merged_documents_preserve_redacted_text_with_multiple_sources(self):
        """Test that merged documents from multiple sources preserve redacted text."""
        patient_id = "TEST_004"

        self._create_anonymized_epr_csv(
            patient_id,
            self.config_obj.pre_document_batch_path,
        )

        self._create_anonymized_textual_obs_csv(
            patient_id,
            self.config_obj.pre_textual_obs_document_batch_path,
        )

        from pat2vec.util.post_processing_build_methods import retrieve_pat_docs_mct_epr

        result = retrieve_pat_docs_mct_epr(
            patient_id,
            self.config_obj,
            columns_epr=["document_guid", "body_analysed"],
            columns_to=["textualObs", "body_analysed"],
        )

        assert not result.empty, "Expected non-empty DataFrame"

        assert (
            "body_analysed" in result.columns
        ), f"body_analysed column missing after merge. Columns: {list(result.columns)}"

        body_col = result["body_analysed"]

        nan_count = body_col.isna().sum()
        total_count = len(body_col)

        assert (
            nan_count < total_count
        ), f"body_analysed has too many NaN values ({nan_count}/{total_count}) - anonymized columns were not renamed"

        redacted_values = [
            val
            for val in body_col.dropna()
            if "[REDACTED" in str(val) or "***" in str(val)
        ]

        assert (
            len(redacted_values) > 0
        ), f"No redacted values found in body_analysed: {body_col.tolist()}"
