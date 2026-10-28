"""Tests for get_annotations_by_cui function."""

import os
import sys

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(TESTS_DIR)

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import shutil
import tempfile
import unittest

import pandas as pd

from pat2vec.util.config_pat2vec import config_class
from pat2vec.util.helper_functions import save_annotations_to_db
from pat2vec.util.post_processing_annotations import get_annotations_by_cui


class TestGetAnnotationsByCui(unittest.TestCase):
    """Test get_annotations_by_cui function."""

    def setUp(self):
        """Set up in-memory database for each test."""
        self.temp_dir = tempfile.mkdtemp()
        self.db_path = os.path.join(self.temp_dir, "test_annotations.sqlite")
        self.db_connection_string = f"sqlite:///{self.db_path}"

    def tearDown(self):
        """Clean up temp directory."""
        shutil.rmtree(self.temp_dir)

    def test_get_annotations_by_cui_returns_filtered_results(self):
        """Test that get_annotations_by_cui filters annotations by CUI codes."""
        config = config_class(
            storage_backend="database",
            db_connection_string=self.db_connection_string,
            testing=True,
            verbosity=0,
            root_path=self.temp_dir,
            main_options={
                "annotations": True,
            },
        )

        patient_id = "TEST_CUI_FILTER_001"

        # Create annotation data with multiple CUIs
        annotations_df = pd.DataFrame(
            {
                "client_idcode": [patient_id, patient_id, patient_id],
                "pretty_name": ["Condition 1", "Condition 2", "Condition 3"],
                "cui": ["C001", "C002", "C003"],  # Different CUIs
                "detected_name": ["Detected 1", "Detected 2", "Detected 3"],
            },
        )

        save_annotations_to_db(
            annotations_df,
            patient_id,
            "ann_epr_docs",
            config,
        )

        all_patient_list = [patient_id]
        cui_list = ["C001", "C003"]  # Filter for only CUIs 1 and 3

        result_path = get_annotations_by_cui(
            all_pat_list=all_patient_list,
            config_obj=config,
            cui_list=cui_list,
            overwrite=True,
        )

        assert result_path is not None, "Should return a path"
        assert os.path.exists(result_path), "Output file should exist"

        result_df = pd.read_csv(result_path)

        # Should only have 2 rows (C001 and C003)
        assert len(result_df) == 2, f"Expected 2 rows, got {len(result_df)}"

        # Check that only the filtered CUIs are present
        result_cuis = set(result_df["cui"].tolist())
        expected_cuis = {"C001", "C003"}
        assert (
            result_cuis == expected_cuis
        ), f"Expected CUIs {expected_cuis}, got {result_cuis}"

    def test_get_annotations_by_cui_no_matching_cuis(self):
        """Test that get_annotations_by_cui returns empty when no CUI matches."""
        config = config_class(
            storage_backend="database",
            db_connection_string=self.db_connection_string,
            testing=True,
            verbosity=0,
            root_path=self.temp_dir,
            main_options={
                "annotations": True,
            },
        )

        patient_id = "TEST_NO_MATCH_001"

        annotations_df = pd.DataFrame(
            {
                "client_idcode": [patient_id],
                "pretty_name": ["Condition 1"],
                "cui": ["C001"],
                "detected_name": ["Detected 1"],
            },
        )

        save_annotations_to_db(
            annotations_df,
            patient_id,
            "ann_epr_docs",
            config,
        )

        all_patient_list = [patient_id]
        cui_list = ["C999", "C888"]  # Non-existent CUIs

        result_path = get_annotations_by_cui(
            all_pat_list=all_patient_list,
            config_obj=config,
            cui_list=cui_list,
            overwrite=True,
        )

        assert result_path is not None, "Should return a path"

        result_df = pd.read_csv(result_path)

        # Should have 0 rows
        assert (
            len(result_df) == 0
        ), f"Expected 0 rows for no matches, got {len(result_df)}"

    def test_get_annotations_by_cui_multiple_patients(self):
        """Test that get_annotations_by_cui works with multiple patients."""
        config = config_class(
            storage_backend="database",
            db_connection_string=self.db_connection_string,
            testing=True,
            verbosity=0,
            root_path=self.temp_dir,
            main_options={
                "annotations": True,
            },
        )

        # Save data for multiple patients
        for i in range(3):
            patient_id = f"TEST_MULTI_PAT_{i:03d}"

            annotations_df = pd.DataFrame(
                {
                    "client_idcode": [patient_id, patient_id],
                    "pretty_name": [f"Condition A_{i}", f"Condition B_{i}"],
                    "cui": ["C001", "C002"],
                    "detected_name": [f"Detected A_{i}", f"Detected B_{i}"],
                },
            )

            save_annotations_to_db(
                annotations_df,
                patient_id,
                "ann_epr_docs",
                config,
            )

        all_patient_list = [
            "TEST_MULTI_PAT_000",
            "TEST_MULTI_PAT_001",
            "TEST_MULTI_PAT_002",
        ]
        cui_list = ["C001"]  # Filter for CUI 001

        result_path = get_annotations_by_cui(
            all_pat_list=all_patient_list,
            config_obj=config,
            cui_list=cui_list,
            overwrite=True,
        )

        assert result_path is not None, "Should return a path"

        result_df = pd.read_csv(result_path)

        # Should have 3 rows (one per patient with C001)
        assert len(result_df) == 3, f"Expected 3 rows, got {len(result_df)}"

    def test_get_annotations_by_cui_cui_type_conversion(self):
        """Test that get_annotations_by_cui handles integer CUI codes."""
        config = config_class(
            storage_backend="database",
            db_connection_string=self.db_connection_string,
            testing=True,
            verbosity=0,
            root_path=self.temp_dir,
            main_options={
                "annotations": True,
            },
        )

        patient_id = "TEST_CUI_TYPES_001"

        # Save with integer CUI (as string in DataFrame)
        annotations_df = pd.DataFrame(
            {
                "client_idcode": [patient_id],
                "pretty_name": ["Condition"],
                "cui": [19453003],  # Integer-like value
                "detected_name": ["Detected"],
            },
        )

        save_annotations_to_db(
            annotations_df,
            patient_id,
            "ann_epr_docs",
            config,
        )

        all_patient_list = [patient_id]

        # Query with string CUI (common usage)
        cui_list_str = ["19453003"]

        result_path = get_annotations_by_cui(
            all_pat_list=all_patient_list,
            config_obj=config,
            cui_list=cui_list_str,
            overwrite=True,
        )

        assert result_path is not None, "Should return a path"

        result_df = pd.read_csv(result_path)

        # Should have 1 row
        assert (
            len(result_df) == 1
        ), f"Expected 1 row for string CUI match, got {len(result_df)}"

        # Query with int CUI (also common usage)
        cui_list_int = [19453003]

        result_path2 = get_annotations_by_cui(
            all_pat_list=all_patient_list,
            config_obj=config,
            cui_list=cui_list_int,
            overwrite=True,
        )

        assert result_path2 is not None, "Should return a path"

        result_df2 = pd.read_csv(result_path2)

        # Should also have 1 row
        assert (
            len(result_df2) == 1
        ), f"Expected 1 row for int CUI match, got {len(result_df2)}"

    def test_get_annotations_by_cui_debug_mode(self):
        """Test that debug mode produces verbose logging."""
        config = config_class(
            storage_backend="database",
            db_connection_string=self.db_connection_string,
            testing=True,
            verbosity=0,
            root_path=self.temp_dir,
            main_options={
                "annotations": True,
            },
        )

        patient_id = "TEST_DEBUG_001"

        annotations_df = pd.DataFrame(
            {
                "client_idcode": [patient_id],
                "pretty_name": ["Condition"],
                "cui": ["C001"],
                "detected_name": ["Detected"],
            },
        )

        save_annotations_to_db(
            annotations_df,
            patient_id,
            "ann_epr_docs",
            config,
        )

        all_patient_list = [patient_id]
        cui_list = ["C001"]

        import logging

        logger = logging.getLogger("pat2vec.util.post_processing_annotations")

        with self.assertLogs(logger, level="INFO") as log_context:
            result_path = get_annotations_by_cui(
                all_pat_list=all_patient_list,
                config_obj=config,
                cui_list=cui_list,
                debug=True,
                overwrite=True,
            )

            assert result_path is not None
            assert len(log_context.output) > 0, "Should have logged debug info"

        result_df = pd.read_csv(result_path)
        assert len(result_df) == 1


if __name__ == "__main__":
    unittest.main(verbosity=2)
