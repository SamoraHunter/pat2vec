"""Fast end-to-end integration test for pat2vec pipeline.

This test verifies the critical pat2vec pipeline works correctly without Docker/Elasticsearch.
It uses in-memory SQLite and minimal dummy data to provide fast regression detection.

Run with: pytest pat2vec/tests/test_fast_integration_single_source.py -v
"""

from datetime import datetime
from unittest.mock import patch

import pandas as pd
import pytest
from dateutil.relativedelta import relativedelta

from pat2vec.main_pat2vec import main
from pat2vec.util.config_pat2vec import config_class


@pytest.mark.fast
def test_pat2vec_pipeline_end_to_end():
    """Test the complete pat2vec pipeline: config -> main_pat2vec -> pat_maker -> get_all_features.

    This is a fast (<5 second) end-to-end verification that:
    1. config_class creates valid configuration with database backend
    2. main_pat2vec initializes without requiring Elasticsearch (via mock)
    3. pat_maker processes patients and saves to database
    4. get_all_features retrieves processed feature vectors

    Uses in-memory SQLite for speed (no Docker/Elasticsearch dependencies).
    """
    db_connection_string = "sqlite:///:memory:"

    config_obj = config_class(
        proj_name="fast_integration_test",
        current_path_dir="",
        main_options={
            "demo": True,
            "bloods": True,
            "drugs": True,
        },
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
        db_connection_string=db_connection_string,
    )

    with patch("pat2vec.main_pat2vec.initialize_cogstack_client"):
        pat2vec_obj = main(
            cogstack=True,
            use_filter=False,
            json_filter_path=None,
            random_seed_val=42,
            hostname=None,
            config_obj=config_obj,
        )

    assert (
        len(pat2vec_obj.all_patient_list) > 0
    ), "Should have at least one patient in cohort"
    assert hasattr(pat2vec_obj, "pat_maker"), "Should have pat_maker method"
    assert hasattr(
        pat2vec_obj,
        "get_all_features",
    ), "Should have get_all_features method"

    for i in range(len(pat2vec_obj.all_patient_list)):
        try:
            pat2vec_obj.pat_maker(i)
        except Exception as e:
            pytest.fail(f"pat_maker failed for patient {i}: {e}")

    all_features = pat2vec_obj.get_all_features()

    assert isinstance(
        all_features,
        pd.DataFrame,
    ), "get_all_features should return DataFrame"
    assert len(all_features) > 0, "Should have at least one patient's features"


@pytest.mark.fast
def test_signature_check_get_methods():
    """Quick signature check for all expected get methods on pat2vec object."""
    db_connection_string = "sqlite:///:memory:"

    config_obj = config_class(
        proj_name="signature_test",
        current_path_dir="",
        main_options={
            "demo": True,
            "bloods": True,
            "drugs": True,
        },
        start_date=datetime(2020, 1, 1),
        years=0,
        months=6,
        days=0,
        batch_mode=True,
        storage_backend="database",
        db_connection_string=db_connection_string,
        testing=True,
        verbosity=0,
    )

    with patch("pat2vec.main_pat2vec.initialize_cogstack_client"):
        pat2vec_obj = main(cogstack=True, config_obj=config_obj)

    expected_methods = [
        "get_all_features",
        "get_features",
        "get_raw_drugs",
        "get_raw_bloods",
        "get_raw_epr_docs",
        "get_raw_demographics",
        "get_raw_mct_docs",
        "get_raw_reports",
        "get_raw_diagnostics",
        "get_raw_news",
        "get_raw_bmi",
        "get_raw_appointments",
        "get_raw_covid",
        "get_raw_smoking",
        "get_raw_core_02",
        "get_raw_bed",
        "get_raw_vte",
        "get_raw_hospsite",
        "get_raw_resus",
        "get_raw_obs",
        "get_raw_epic_encounters",
        "get_raw_epic_clinical_notes",
        "get_raw_epic_medical_history",
        "get_raw_epic_orders",
        "get_raw_epic_lab_results",
        "get_raw_epic_patients",
    ]

    for method_name in expected_methods:
        assert hasattr(
            pat2vec_obj,
            method_name,
        ), f"Missing expected method: {method_name}"
        assert callable(
            getattr(pat2vec_obj, method_name),
        ), f"{method_name} should be callable"
