from datetime import timedelta

import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_imaging_reports import (
    get_epic_imaging_reports,
)
from pat2vec.util.get_dummy_data_cohort_searcher import (
    cohort_searcher_with_terms_and_search_dummy,
)


class MockConfig:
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


def test_get_epic_imaging_reports():
    """Test the get_epic_imaging_reports function with dummy data."""
    config = MockConfig()
    patient_id = "P123456"
    start_date = pd.to_datetime("2020-01-01")
    end_date = pd.to_datetime("2020-12-31")
    target_date_range = (start_date, end_date)
    pat_batch = pd.DataFrame()

    df = get_epic_imaging_reports(
        current_pat_client_id_code=patient_id,
        target_date_range=target_date_range,
        pat_batch=pat_batch,
        config_obj=config,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search_dummy,
    )

    assert isinstance(df, pd.DataFrame)
    assert not df.empty
    assert "client_idcode" in df.columns
    assert df["client_idcode"].iloc[0] == patient_id
    assert any(col.startswith("epic_imaging_") for col in df.columns) or df.empty
