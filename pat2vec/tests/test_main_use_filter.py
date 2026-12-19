"""Regression tests for the CUI filter (use_filter) path in pat2vec.main_pat2vec.main.

Covers two regression cases in the filter path:
- The CUI filter must be applied to ``self.cat`` only after the MedCAT
  model is loaded, otherwise ``use_filter=True`` raises
  ``AttributeError: 'main' object has no attribute 'cat'``.
- A malformed JSON filter file must raise ``JSONDecodeError`` instead of
  falling through into an unbound ``json_data`` (``UnboundLocalError``).
"""

import json
from datetime import datetime
from unittest.mock import patch

import pytest
from dateutil.relativedelta import relativedelta

from pat2vec.main_pat2vec import main
from pat2vec.util.config_pat2vec import config_class


def _make_config():
    return config_class(
        proj_name="use_filter_regression_test",
        current_path_dir="",
        main_options={"demo": True},
        start_date=datetime(2020, 1, 5),
        years=0,
        months=0,
        days=5,
        batch_mode=True,
        store_annot=False,
        multi_process=False,
        strip_list=True,
        verbosity=0,
        random_seed_val=42,
        testing=True,
        dummy_medcat_model=True,
        use_controls=False,
        medcat=False,
        start_time=datetime.now(),
        patient_id_column_name="auto",
        global_start_year=2020,
        global_start_month=1,
        global_end_year=2020,
        global_end_month=1,
        global_end_day=5,
        time_window_interval_delta=relativedelta(years=1),
        split_clinical_notes=False,
        lookback=True,
        add_icd10=False,
        add_opc4s=False,
        storage_backend="database",
        db_connection_string="sqlite:///:memory:",
    )


def _construct_main(filter_path):
    with patch("pat2vec.main_pat2vec.initialize_cogstack_client"):
        return main(
            cogstack=True,
            use_filter=True,
            json_filter_path=str(filter_path),
            random_seed_val=42,
            hostname=None,
            config_obj=_make_config(),
        )


@pytest.mark.fast
def test_use_filter_valid_json_applies_filter_to_loaded_model(tmp_path):
    """A valid filter file must be applied to the MedCAT model after loading."""
    filter_path = tmp_path / "cui_filter.json"
    filter_path.write_text(json.dumps({"projects": [{"cuis": "C0001234,C0005678"}]}))

    obj = _construct_main(filter_path)

    assert obj.cat is not None
    assert obj.cat.cdb.cuis_to_keep == {"C0001234", "C0005678"}


@pytest.mark.fast
def test_use_filter_accepts_list_cuis(tmp_path):
    """The 'cuis' field may be a JSON list instead of a comma-separated string."""
    filter_path = tmp_path / "cui_filter_list.json"
    filter_path.write_text(
        json.dumps({"projects": [{"cuis": ["C0001234", "C0005678"]}]}),
    )

    obj = _construct_main(filter_path)

    assert obj.cat.cdb.cuis_to_keep == {"C0001234", "C0005678"}


@pytest.mark.fast
def test_use_filter_missing_file_raises(tmp_path):
    """A missing filter file must fail fast, not leave a half-built object."""
    with pytest.raises(FileNotFoundError):
        _construct_main(tmp_path / "does_not_exist.json")


@pytest.mark.fast
def test_use_filter_invalid_json_raises(tmp_path):
    """Malformed JSON must raise, not an UnboundLocalError on json_data."""
    filter_path = tmp_path / "broken.json"
    filter_path.write_text("{not valid json")

    with pytest.raises(json.JSONDecodeError):
        _construct_main(filter_path)


@pytest.mark.fast
def test_use_filter_empty_projects_skips_filtering(tmp_path):
    """A filter file with no projects initializes without applying a filter."""
    filter_path = tmp_path / "empty_filter.json"
    filter_path.write_text(json.dumps({"projects": []}))

    obj = _construct_main(filter_path)

    assert obj._pending_cui_filter is None
    assert obj.cat.cdb.cuis_to_keep is None
