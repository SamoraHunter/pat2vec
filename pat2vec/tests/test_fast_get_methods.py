"""Fast tests for get methods functionality.

These tests verify that get methods work correctly without requiring Docker/Elasticsearch.
Tests use dummy data generators and in-memory SQLite database where needed.

Run with: pytest pat2vec/tests/test_fast_get_methods.py -v
"""

from datetime import timedelta

import pandas as pd
import pytest

from pat2vec.pat2vec_get_methods.get_method_epic_patients import get_epic_patients
from pat2vec.util.get_dummy_data_cohort_searcher import (
    cohort_searcher_with_terms_and_search_dummy,
    generate_epic_patients_data,
)


class MockConfig:
    """Mock configuration for testing get methods without actual Elasticsearch."""

    def __init__(self):
        self.batch_mode = False
        self.verbosity = 0
        self.start_time = None
        self.global_start_year = 1995
        self.global_start_month = 1
        self.global_start_day = 1
        self.global_end_year = 2025
        self.global_end_month = 12
        self.global_end_day = 31
        self.time_window_interval_delta = timedelta(days=1)
        self.start_time = None


@pytest.mark.fast
def test_get_epic_patients_with_dummy_data():
    """Test get_epic_patients function with dummy data (fast, no Docker)."""
    config = MockConfig()
    patient_id = "P123456"

    start_date = pd.to_datetime("2020-01-01")
    end_date = pd.to_datetime("2020-12-31")
    target_date_range = (start_date, end_date)

    pat_batch = pd.DataFrame()

    df = get_epic_patients(
        current_pat_client_id_code=patient_id,
        target_date_range=target_date_range,
        pat_batch=pat_batch,
        config_obj=config,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search_dummy,
    )

    assert isinstance(df, pd.DataFrame)
    assert "client_idcode" in df.columns
    assert df["client_idcode"].iloc[0] == patient_id


@pytest.mark.fast
def test_generate_epic_patients_data():
    """Test epic patients data generator works (fast, no Docker)."""
    patient_ids = ["P1", "P2", "P3"]

    df = generate_epic_patients_data(
        num_rows=5,
        entered_list=patient_ids,
        global_start_year=2020,
        global_start_month=6,
        global_end_year=2020,
        global_end_month=12,
    )

    assert isinstance(df, pd.DataFrame)
    assert len(df) == 15  # 3 patients * 5 rows each
    # Note: epic_patients uses 'patient_DurableKey' not 'client_idcode'
    assert "patient_DurableKey" in df.columns


@pytest.mark.fast
def test_cohort_searcher_with_terms_and_search_dummy():
    """Test the dummy cohort searcher returns expected data structure."""
    result = cohort_searcher_with_terms_and_search_dummy(
        index_name="epr_documents",
        fields_list=["client_idcode"],
        term_name="client_idcode.keyword",
        entered_list=["P123"],
        search_string="*",
    )

    assert isinstance(result, pd.DataFrame)
    # Dummy should return empty or minimal DataFrame
    assert "client_idcode" in result.columns
