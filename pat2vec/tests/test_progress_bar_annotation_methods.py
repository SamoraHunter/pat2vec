"""Tests for progress bar functionality in annotation get methods."""

import unittest
from datetime import datetime
from unittest.mock import MagicMock

from pat2vec.util.methods_get import ProgressBarPhase, update_pbar


class TestProgressBarPhase(unittest.TestCase):
    """Test ProgressBarPhase enum values."""

    def test_barphase_has_correct_values(self):
        assert ProgressBarPhase.INITIAL.value[0] == "initial"
        assert ProgressBarPhase.BATCH_FETCH.value[0] == "batch_fetch"
        assert ProgressBarPhase.ANNOTATING_DOCS.value[0] == "annotating_docs"
        assert ProgressBarPhase.PROCESSING_PATIENT.value[0] == "processing_patient"

    def test_barphase_colors(self):
        assert ProgressBarPhase.BATCH_FETCH.value[2] == "blue"
        assert ProgressBarPhase.ANNOTATING_DOCS.value[2] == "magenta"


class TestUpdatePbarKeywordArgs(unittest.TestCase):
    """Test that annotation get methods use keyword arguments for update_pbar."""

    def test_mrc_cs_uses_keyword_args(self):
        import inspect

        from pat2vec.pat2vec_get_methods.get_method_current_pat_annotations_mrc_cs import (
            get_current_pat_annotations_mrc_cs,
        )

        source = inspect.getsource(get_current_pat_annotations_mrc_cs)
        assert "phase=ProgressBarPhase.ANNOTATING_DOCS" in source

    def test_epic_clinical_notes_annotations_uses_keyword_args(self):
        import inspect

        from pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes_annotations import (
            get_current_pat_epic_clinical_notes_annotations,
        )

        source = inspect.getsource(get_current_pat_epic_clinical_notes_annotations)
        assert "phase=ProgressBarPhase.ANNOTATING_DOCS" in source
        assert 'skip_if_disabled=["epic_clinical_notes_annotations"]' in source


class TestSkipIfDisabled(unittest.TestCase):
    """Test skip_if_disabled functionality."""

    def test_skip_if_disabled_returns_early_when_feature_disabled(self):
        mock_config = MagicMock()
        mock_config.main_options = {"epic_clinical_notes_annotations": False}

        result = update_pbar(
            current_pat_client_id_code="TEST",
            start_time=datetime.now(),
            phase=ProgressBarPhase.ANNOTATING_DOCS,
            description="test",
            t=None,
            config_obj=mock_config,
            skip_if_disabled=["epic_clinical_notes_annotations"],
        )
        assert result is None


if __name__ == "__main__":
    unittest.main()
