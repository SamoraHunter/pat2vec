"""Fast tests for database backend functionality.

These tests verify the core database operations without external dependencies like Docker.
Tests run in <1 second each using in-memory SQLite.

Run with: pytest pat2vec/tests/test_fast_database_backend.py -v
"""

import unittest

import pandas as pd
import pytest

from pat2vec.util.config_pat2vec import config_class
from pat2vec.util.helper_functions import (
    get_all_features,
    get_df_from_db,
    save_patient_features,
)


@pytest.mark.fast
class TestFastDatabaseBackend(unittest.TestCase):
    """Fast unit tests for database backend - no Docker required."""

    @pytest.mark.fast
    def test_save_and_retrieve_features(self):
        """Test saving and retrieving patient features using the database backend."""
        db_connection_string = "sqlite:///:memory:"
        config = config_class(
            storage_backend="database",
            db_connection_string=db_connection_string,
            testing=True,
            verbosity=0,
        )

        patient_id = "P001"
        features_data = {
            "client_idcode": [patient_id],
            "feature_1": [1.5],
            "feature_2": [0.8],
        }
        df = pd.DataFrame(features_data)

        save_patient_features(df, patient_id, config)
        retrieved_df = get_all_features(config)

        assert len(retrieved_df) == 1
        assert retrieved_df.iloc[0]["client_idcode"] == patient_id
        assert abs(retrieved_df.iloc[0]["feature_1"] - 1.5) < 0.0001

    @pytest.mark.fast
    def test_get_df_from_db_raw_data(self):
        """Test retrieving raw data from database with mocked tables."""
        db_connection_string = "sqlite:///:memory:"
        config = config_class(
            storage_backend="database",
            db_connection_string=db_connection_string,
            testing=True,
            verbosity=0,
        )

        table_name = "raw_data_raw_bloods"
        df = pd.DataFrame(
            {"client_idcode": ["P001", "P002"], "basicobs_value_numeric": [10.5, 20.0]},
        )
        engine = config.db_engine
        df.to_sql(table_name, engine, index=False)

        result = get_df_from_db(
            config,
            schema="raw_data",
            table="raw_bloods",
            patient_ids=["P001"],
        )

        assert len(result) == 1
        assert result.iloc[0]["client_idcode"] == "P001"
        assert result.iloc[0]["basicobs_value_numeric"] == 10.5

    @pytest.mark.fast
    def test_overwrite_features(self):
        """Test that saving features for an existing patient overwrites previous data."""
        db_connection_string = "sqlite:///:memory:"
        config = config_class(
            storage_backend="database",
            db_connection_string=db_connection_string,
            testing=True,
            verbosity=0,
        )

        patient_id = "P001"
        df1 = pd.DataFrame({"client_idcode": [patient_id], "f1": [1]})
        save_patient_features(df1, patient_id, config)

        df2 = pd.DataFrame({"client_idcode": [patient_id], "f1": [2]})
        save_patient_features(df2, patient_id, config)

        retrieved = get_all_features(config)
        assert len(retrieved) == 1
        assert retrieved.iloc[0]["f1"] == 2
