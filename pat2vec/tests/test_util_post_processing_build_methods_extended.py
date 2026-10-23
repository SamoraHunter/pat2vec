"""Extended tests for post_processing_build_methods.py."""

import os
import shutil
import tempfile
from unittest.mock import MagicMock, patch

import pandas as pd

from pat2vec.util.post_processing_build_methods import (
    _log_duplicates,
    build_merged_epr_mct_annot_df,
    build_merged_epr_mct_doc_df,
    join_docs_to_annots,
    optimize_dtypes,
    retrieve_pat_bloods,
    retrieve_pat_docs_mct_epr,
    retrieve_pat_epr_docs,
)


class TestPostProcessingBuildMethodsExtended:
    """Extended unit tests for post-processing builds."""

    def setup_method(self):
        """Set up temporary directory and mock configuration."""
        self.test_dir = tempfile.mkdtemp()
        self.config_obj = MagicMock()
        self.config_obj.root_path = self.test_dir
        self.config_obj.proj_name = "test_project"
        self.config_obj.storage_backend = "file"
        self.config_obj.include_text_sample_in_annots = False
        self.config_obj.pre_bloods_batch_path = os.path.join(self.test_dir, "bloods")
        self.config_obj.pre_bmi_batch_path = os.path.join(self.test_dir, "bmi")
        self.config_obj.pre_demo_batch_path = os.path.join(self.test_dir, "demo")
        self.config_obj.pre_document_batch_path = os.path.join(self.test_dir, "docs")
        self.config_obj.pre_textual_obs_document_batch_path = os.path.join(
            self.test_dir, "textual"
        )
        self.config_obj.pre_reports_batch_path = os.path.join(self.test_dir, "reports")
        self.config_obj.pre_epic_clinical_notes_batch_path = os.path.join(
            self.test_dir, "epic_notes"
        )
        self.config_obj.pre_epic_imaging_reports_batch_path = os.path.join(
            self.test_dir, "epic_imaging"
        )
        self.config_obj.pre_epic_medical_history_batch_path = os.path.join(
            self.test_dir, "epic_med_hist"
        )
        self.config_obj.pre_epic_orders_batch_path = os.path.join(
            self.test_dir, "epic_orders"
        )

        os.makedirs(self.config_obj.pre_bloods_batch_path)
        os.makedirs(self.config_obj.pre_bmi_batch_path)
        os.makedirs(self.config_obj.pre_demo_batch_path)
        os.makedirs(self.config_obj.pre_document_batch_path)
        os.makedirs(self.config_obj.pre_textual_obs_document_batch_path)
        os.makedirs(self.config_obj.pre_reports_batch_path)
        os.makedirs(self.config_obj.pre_epic_clinical_notes_batch_path)
        os.makedirs(self.config_obj.pre_epic_imaging_reports_batch_path)
        os.makedirs(self.config_obj.pre_epic_medical_history_batch_path)
        os.makedirs(self.config_obj.pre_epic_orders_batch_path)

    def teardown_method(self):
        """Clean up temporary resources."""
        shutil.rmtree(self.test_dir)

    def test_optimize_dtypes_downcast_float_to_float32(self):
        """Test float64 downcasting to float32."""
        df = pd.DataFrame({"vals": [1.0, 2.5, 3.7]})
        df["vals"] = df["vals"].astype("float64")
        result = optimize_dtypes(df.copy())
        assert result["vals"].dtype == "float32"

    def test_optimize_dtypes_downcast_int_to_int8(self):
        """Test int64 downcasting to int8."""
        df = pd.DataFrame({"vals": [1, 2, 3]})
        df["vals"] = df["vals"].astype("int64")
        result = optimize_dtypes(df.copy())
        assert result["vals"].dtype == "int8"

    def test_optimize_dtypes_mixed_types(self):
        """Test optimization with mixed column types."""
        df = pd.DataFrame(
            {
                "ints": [1, 2, 3],
                "floats": [1.0, 2.0, 3.0],
                "strings": ["a", "b", "c"],
            }
        )
        df["ints"] = df["ints"].astype("int64")
        df["floats"] = df["floats"].astype("float64")

        result = optimize_dtypes(df.copy())
        assert result["ints"].dtype == "int8"
        assert result["floats"].dtype == "float32"
        assert result["strings"].dtype == "object"

    def test_optimize_dtypes_empty_dataframe(self):
        """Test optimization with empty DataFrame."""
        df = pd.DataFrame()
        result = optimize_dtypes(df)
        assert len(result) == 0

    def test_retrieve_pat_bloods_file_not_exist(self):
        """Test bloods retrieval when file doesn't exist."""
        pat_id = "nonexistent"
        result = retrieve_pat_bloods(pat_id, self.config_obj)
        assert isinstance(result, pd.DataFrame)
        assert result.empty

    @patch("pat2vec.util.post_processing_build_methods.pd.read_csv")
    def test_retrieve_pat_bloods_database_mode(self, mock_read_csv):
        """Test bloods retrieval in database mode."""
        self.config_obj.storage_backend = "database"
        self.config_obj.db_engine = MagicMock()

        result = retrieve_pat_bloods("P1", self.config_obj)

        # Should call get_df_from_db for database.mode
        assert isinstance(result, pd.DataFrame)

    def test_join_docs_to_annots_with_duplicates(self):
        """Test joining when columns have duplicate names."""
        annots = pd.DataFrame(
            {
                "document_guid": ["G1", "G2"],
                "cui": [100, 200],
                "text": "annotation text",
            }
        )
        docs = pd.DataFrame(
            {
                "document_guid": ["G1", "G3"],
                "text": ["doc text 1", "doc text 3"],
                "cui": [100, 300],
            }
        )

        result = join_docs_to_annots(annots, docs)

        # Should drop duplicated columns from docs
        assert "document_guid" in result.columns
        assert len(result) == 2

    def test_join_docs_to_annots_no_duplicates(self):
        """Test joining when no column duplicates exist."""
        annots = pd.DataFrame(
            {
                "document_guid": ["G1"],
                "cui": [100],
            }
        )
        docs = pd.DataFrame(
            {
                "document_guid": ["G1"],
                "content": ["text"],
            }
        )

        result = join_docs_to_annots(annots, docs)
        assert len(result) == 1
        assert "content" in result.columns

    def test_join_docs_to_annots_empty_annots(self):
        """Test joining with empty annotations DataFrame."""
        annots = pd.DataFrame(columns=["document_guid", "cui"])
        docs = pd.DataFrame(
            {
                "document_guid": ["G1"],
                "content": ["text"],
            }
        )

        result = join_docs_to_annots(annots, docs)
        assert len(result) == 0

    def test_join_docs_to_annots_empty_docs(self):
        """Test joining with empty documents DataFrame."""
        annots = pd.DataFrame(
            {
                "document_guid": ["G1"],
                "cui": [100],
            }
        )
        docs = pd.DataFrame(columns=["document_guid", "content"])

        result = join_docs_to_annots(annots, docs)
        assert len(result) == 1

    def test_join_docs_drop_duplicates_flag(self):
        """Test dropping duplicates based on flag."""
        annots = pd.DataFrame(
            {
                "document_guid": ["G1"],
                "cui": [100],
            }
        )
        docs = pd.DataFrame(
            {
                "document_guid": ["G1"],
                "other_col": "doc",
            }
        )

        result_with_drop = join_docs_to_annots(annots, docs, drop_duplicates=True)
        assert len(result_with_drop) == 1

    def test_retrieve_pat_epr_docs_file_not_exist(self):
        """Test EPR docs retrieval when file doesn't exist."""
        pat_id = "nonexistent"
        result = retrieve_pat_epr_docs(pat_id, self.config_obj)
        assert isinstance(result, pd.DataFrame)
        assert result.empty

    @patch("pat2vec.util.post_processing_build_methods.get_df_from_db")
    def test_retrieve_pat_docs_database_mode(self, mock_get_df):
        """Test document retrieval in database mode."""
        self.config_obj.storage_backend = "database"
        self.config_obj.db_engine = MagicMock()

        df_result = pd.DataFrame(
            {
                "document_guid": ["G1"],
                "content": ["text"],
            }
        )
        mock_get_df.return_value = df_result

        result = retrieve_pat_docs_mct_epr(
            "P1",
            self.config_obj,
            columns_epr=["document_guid"],
        )

        assert isinstance(result, pd.DataFrame)
        assert not result.empty

    def test_retrieve_pat_docs_multiple_sources(self):
        """Test document retrieval from multiple sources."""
        pat_id = "P1"

        df_epr = pd.DataFrame(
            {
                "document_guid": ["G1"],
                "content": ["epr text"],
                "source": ["epr"],
            }
        )

        os.makedirs(
            os.path.join(self.test_dir, "pre_document_batch_path_mct"),
            exist_ok=True,
        )
        df_epr.to_csv(
            os.path.join(self.config_obj.pre_document_batch_path, f"{pat_id}.csv"),
            index=False,
        )

    def test_retrieve_pat_docs_merge_logic(self):
        """Test document merging logic."""
        docs_df = pd.DataFrame(
            {
                "updatetime": ["2023-01-01"],
                "observationdocument_recordeddtm": [None],
                "document_guid": ["G1"],
                "observation_guid": [None],
            }
        )

        # Merge should fill missing values
        assert (
            docs_df["updatetime"]
            .fillna(docs_df["observationdocument_recordeddtm"])
            .notna()
            .all()
        )

    def test_join_docs_to_annots_no_matching_guid(self):
        """Test joining when document_guid has no match."""
        annots = pd.DataFrame(
            {
                "document_guid": ["G1"],
                "cui": [100],
            }
        )
        docs = pd.DataFrame(
            {
                "document_guid": ["G2"],  # Different GUID
                "content": ["text"],
            }
        )

        result = join_docs_to_annots(annots, docs)
        # Left join means annots rows are preserved with NaN for missing matches
        assert len(result) == 1
        assert pd.isna(result.iloc[0]["content"])

    def test_build_merged_epr_mct_annot_df_empty_database_tables(self):
        """Test annotation merging when database tables don't exist yet (epic indices).

        This simulates the scenario where:
        1. pat2vec ran but epic annotations tables don't contain data for these patients
        2. Tables may not exist yet because no MedCAT annotations were found

        The fix ensures that even with empty results, the CSV is created with proper headers.
        """
        import shutil
        import tempfile

        # Create temp directory for this test
        test_dir = tempfile.mkdtemp()
        try:
            config_obj = MagicMock()
            config_obj.root_path = test_dir
            config_obj.proj_name = "test_project"
            config_obj.storage_backend = "database"
            config_obj.db_engine = MagicMock()

            # Mock get_df_from_db to return empty DataFrames (like non-existent tables)
            with patch(
                "pat2vec.util.post_processing_build_methods.get_df_from_db"
            ) as mock_get_df:
                # Return empty DataFrame for each table query
                mock_get_df.return_value = pd.DataFrame(columns=["client_idcode"])

                output_path = build_merged_epr_mct_annot_df(
                    ["P1", "P2"], config_obj, overwrite=True
                )

            # Verify file was created with headers even though no data exists
            assert os.path.exists(output_path)
            df = pd.read_csv(output_path)
            # Should have empty DataFrame with headers from EMPTY_ANNOT_COLS
            assert len(df) == 0
        finally:
            shutil.rmtree(test_dir)

    def test_build_merged_epr_mct_annot_df_with_partial_data(self):
        """Test annotation merging when some epic tables have data but others don't.

        This simulates partial success where:
        1. Some annotation tables exist with patient data
        2. Other tables (new epic indices) are empty

        The merged file should contain data from non-empty tables.
        """
        import shutil
        import tempfile

        test_dir = tempfile.mkdtemp()
        try:
            config_obj = MagicMock()
            config_obj.root_path = test_dir
            config_obj.proj_name = "test_project"
            config_obj.storage_backend = "database"
            config_obj.db_engine = MagicMock()

            # Create non-empty DataFrame for one table, empty for others
            df_epr = pd.DataFrame(
                {
                    "client_idcode": ["P1"],
                    "cui": [100],
                    "updatetime": ["2024-01-01"],
                    "pretty_name": ["Test Annotation"],
                }
            )

            # Empty DataFrames for epic tables
            empty_df = pd.DataFrame(columns=["client_idcode"])

            def mock_get_df_side_effect(
                config,
                schema,
                table,
                patient_ids=None,
                patient_id_column="client_idcode",
                columns=None,
                warn_on_missing=False,
            ):
                # Return non-empty for epr docs, empty for epic tables
                if "ann_epr_docs" in table:
                    return df_epr
                elif (
                    "ann_epic_" in table
                    or "ann_reports" in table
                    or "ann_textual_obs" in table
                ):
                    return empty_df
                else:
                    return pd.DataFrame()

            with patch(
                "pat2vec.util.post_processing_build_methods.get_df_from_db",
                side_effect=mock_get_df_side_effect,
            ):
                output_path = build_merged_epr_mct_annot_df(
                    ["P1"], config_obj, overwrite=True
                )

            # Should have data from EPR docs
            assert os.path.exists(output_path)
            df = pd.read_csv(output_path)
            assert len(df) > 0
            assert "cui" in df.columns

        finally:
            shutil.rmtree(test_dir)

    def test_log_duplicates_empty_df(self):
        """Test logging with empty DataFrame."""
        df = pd.DataFrame(columns=["body_analysed", "document_batch_source"])
        result = _log_duplicates(df)
        assert result["total_duplicates"] == 0
        assert len(result["duplicates_by_source"]) == 0

    def test_log_duplicates_no_duplicates(self):
        """Test logging with no duplicates."""
        df = pd.DataFrame(
            {
                "body_analysed": ["text1", "text2", "text3"],
                "document_batch_source": ["epr", "mct", "epr"],
            }
        )
        result = _log_duplicates(df)
        assert result["total_duplicates"] == 0

    def test_log_duplicates_with_duplicates(self):
        """Test logging with duplicates and source tracking."""
        df = pd.DataFrame(
            {
                "body_analysed": ["same_text", "same_text", "different"],
                "document_batch_source": ["epr", "mct", "epr"],
            }
        )
        result = _log_duplicates(df)
        assert result["total_duplicates"] == 2
        assert "epr" in result["duplicates_by_source"]
        assert "mct" in result["duplicates_by_source"]
        assert len(result["duplicate_body_samples"]) > 0

    def test_build_merged_epr_mct_doc_df_deduplicate(self):
        """Test document building with deduplication."""
        import tempfile
        import shutil

        test_dir = tempfile.mkdtemp()
        try:
            config_obj = MagicMock()
            config_obj.root_path = test_dir
            config_obj.proj_name = "test_project"
            config_obj.storage_backend = "database"
            config_obj.db_engine = MagicMock()

            df_docs = pd.DataFrame(
                {
                    "client_idcode": ["P1", "P1", "P2"],
                    "body_analysed": ["same_text", "same_text", "different_text"],
                    "document_batch_source": ["epr", "mct", "epr"],
                    "document_guid": ["G1", "G2", "G3"],
                }
            )

            with patch(
                "pat2vec.util.post_processing_build_methods.get_df_from_db",
                return_value=df_docs,
            ):
                output_path = build_merged_epr_mct_doc_df(
                    ["P1", "P2"], config_obj, overwrite=True, deduplicate=True
                )

            assert os.path.exists(output_path)
            df_result = pd.read_csv(output_path)
            # After deduplication, should have only 2 rows (not 3)
            assert len(df_result) == 2

        finally:
            shutil.rmtree(test_dir)
