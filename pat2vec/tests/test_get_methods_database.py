from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from pat2vec.main_pat2vec import main


class MockConnection:
    """Mock database connection for testing."""

    def __init__(self):
        self.dialect = MagicMock()
        self.dialect.name = "sqlite"

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, *args, **kwargs):
        pass

    def begin(self):
        return self


class MockInspector:
    """Mock inspector for testing."""

    def has_table(self, table, schema=None):
        return True

    def get_columns(self, table, schema=None):
        return [{"name": "client_idcode"}]


class MockDatabaseEngine:
    """Mock database engine for testing."""

    def __init__(self):
        self.name = "sqlite"

    def connect(self):
        conn = MockConnection()
        conn.dialect.name = "sqlite"
        return conn

    def begin(self):
        return MockConnection()


class MockConfig:
    """Mock configuration for testing."""

    def __init__(self):
        self.storage_backend = "database"
        self.batch_mode = False
        self.verbosity = 0
        self.db_engine = MockDatabaseEngine()
        self.patient_id_column_name = "client_idcode"


def _create_pat2vec_obj():
    """Bypasses main.__init__ to avoid live DB connections while retaining all inherited mixin methods."""
    obj = main.__new__(main)
    config = MagicMock()
    config.storage_backend = "database"
    config.db_engine = MagicMock()
    obj.config_obj = config
    return obj


test_parameters = [
    (
        "get_raw_drugs",
        ["client_idcode", "drug_name"],
        {"client_idcode": ["P1"], "drug_name": ["Aspirin"]},
        "pat2vec.util.retrieve_data.get_df_from_db",
    ),
    (
        "get_raw_bloods",
        ["client_idcode", "lab_name"],
        {"client_idcode": ["P1"], "lab_name": ["WBC"]},
        "pat2vec.util.retrieve_data.get_df_from_db",
    ),
]

method_test_names = [
    "get_raw_epr_docs",
    "get_raw_demographics",
    "get_raw_mct_docs",
    "get_raw_textual_obs",
    "get_raw_reports",
    "get_raw_diagnostics",
    "get_raw_news",
    "get_raw_bmi",
    "get_raw_height",
    "get_raw_weight",
    "get_raw_appointments",
    "get_raw_covid",
    "get_raw_smoking",
    "get_raw_core_02",
    "get_raw_bed",
    "get_raw_vte",
    "get_raw_hospsite",
    "get_raw_resus",
    "get_raw_obs",
]

for method_name in method_test_names:
    column_mappings = {
        "get_raw_epr_docs": {"client_idcode": ["P1"], "body_analysed": ["Note"]},
        "get_raw_demographics": {"client_idcode": ["P1"], "updatetime": ["2020-01-01"]},
        "get_raw_mct_docs": {"client_idcode": ["P1"], "text": ["MCT note"]},
        "get_raw_textual_obs": {"client_idcode": ["P1"], "textualObs": ["Obs text"]},
        "get_raw_reports": {"client_idcode": ["P1"], "report": ["Report content"]},
        "get_raw_diagnostics": {"client_idcode": ["P1"], "diagnosis": ["Dx"]},
        "get_raw_news": {"client_idcode": ["P1"], "news_score": [5]},
        "get_raw_bmi": {"client_idcode": ["P1"], "bmi_value": [25.5]},
        "get_raw_height": {"client_idcode": ["P1"], "height_value": [175.0]},
        "get_raw_weight": {"client_idcode": ["P1"], "weight_value": [70.0]},
        "get_raw_appointments": {
            "client_idcode": ["P1"],
            "appointment_date": ["2020-01-01"],
        },
        "get_raw_covid": {"client_idcode": ["P1"], "covid_result": ["Positive"]},
        "get_raw_smoking": {"client_idcode": ["P1"], "smoking_status": ["Non-smoker"]},
        "get_raw_core_02": {"client_idcode": ["P1"], "spo2": [98]},
        "get_raw_bed": {"client_idcode": ["P1"], "bed_number": ["ICU-1"]},
        "get_raw_vte": {"client_idcode": ["P1"], "vte_status": ["High"]},
        "get_raw_hospsite": {"client_idcode": ["P1"], "hospital_site": ["Site A"]},
        "get_raw_resus": {"client_idcode": ["P1"], "resus_status": ["Full code"]},
        "get_raw_obs": {"client_idcode": ["P1"], "observation": ["Value"]},
    }
    response_data = column_mappings[method_name]
    expected_cols = list(response_data.keys())
    test_parameters.append(
        (
            method_name,
            expected_cols,
            response_data,
            "pat2vec.util.retrieve_data.get_df_from_db",
        )
    )

test_parameters.append(
    (
        "get_all_features",
        ["client_idcode", "feature1"],
        {"client_idcode": ["P1"], "feature1": [1]},
        None,
    )
)


@pytest.mark.parametrize(
    ("method_name", "expected_cols", "response_data", "patch_location"),
    test_parameters,
)
def test_get_methods_database(
    method_name, expected_cols, response_data, patch_location
):
    if patch_location:
        patch_target = f"{patch_location}"
    else:
        patch_target = "pat2vec.util.helper_functions.get_all_features"

    with patch(patch_target) as mock_get_df:
        mock_df = pd.DataFrame(response_data)
        mock_get_df.return_value = mock_df

        pat2vec_obj = _create_pat2vec_obj()
        method = getattr(pat2vec_obj, method_name)
        result = method() if method_name == "get_all_features" else method("P1")

        assert not result.empty
        assert isinstance(result, pd.DataFrame)
        assert set(result.columns) == set(expected_cols)
