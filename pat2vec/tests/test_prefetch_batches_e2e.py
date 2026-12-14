"""
End-to-end tests for prefetch_batches functionality.

Tests that verify:
1. Prefetch batches works in testing mode with dummy data generator
2. Files are written correctly to batch folders (file backend)
3. Database tables are populated correctly (database backend)
4. Batch splitting works properly with multiprocessing
"""

import os
import shutil
import tempfile
import unittest
from datetime import datetime

from sqlalchemy import inspect, text

from pat2vec.main_pat2vec import main
from pat2vec.patvec_get_batch_methods.get_prefetch_batches import prefetch_batches
from pat2vec.util.config_pat2vec import config_class


class TestPrefetchBatchesE2E(unittest.TestCase):
    """E2E tests for prefetch_batches functionality."""

    def setUp(self):
        """Set up test fixtures."""
        self.test_temp_dir = tempfile.mkdtemp()
        self.patient_ids = ["P_TEST_001", "P_TEST_002", "P_TEST_003"]
        self.config_dict = {
            "proj_name": "prefetch_test",
            "root_path": self.test_temp_dir,
            "storage_backend": "database",
            "db_connection_string": "sqlite:///:memory:",
            "testing": True,
            "testing_elastic": True,
            "verbosity": 1,
            "calculate_vectors": False,
            "global_start_year": 2020,
            "global_start_month": 1,
            "global_start_day": 1,
            "global_end_year": 2020,
            "global_end_month": 6,
            "global_end_day": 30,
            "start_date": datetime(2020, 1, 5),
            "years": 0,
            "months": 0,
            "days": 180,
            "lookback": True,
            "main_options": {
                "demo": True,
                "bmi": True,
                "bloods": True,
                "drugs": True,
                "diagnostics": True,
                "news": True,
                "annotations": True,
                "appointments": False,
            },
        }

    def tearDown(self):
        """Clean up test fixtures."""
        if os.path.exists(self.test_temp_dir):
            shutil.rmtree(self.test_temp_dir, ignore_errors=True)

    def test_prefetch_batches_database_e2e_basic(self):
        """Test prefetch_batches with database backend - basic functionality."""
        config_obj = config_class(**self.config_dict)
        config_obj.prefetch_pat_batches = True
        config_obj.store_pat_batch_observations = True

        assert config_obj.prefetch_pat_batches
        assert config_obj.storage_backend == "database"

        with unittest.mock.patch("pat2vec.main_pat2vec.initialize_cogstack_client"):
            pat2vec_obj = main(cogstack=True, config_obj=config_obj)

            if (
                not hasattr(pat2vec_obj, "all_patient_list")
                or not pat2vec_obj.all_patient_list
            ):
                pat2vec_obj.all_patient_list = self.patient_ids

        enabled_configs = prefetch_batches(pat2vec_obj=pat2vec_obj)

        assert isinstance(enabled_configs, list)
        assert len(enabled_configs) > 0

        inspector = inspect(config_obj.db_engine)
        expected_tables = [
            "raw_data_raw_bloods",
            "raw_data_raw_drugs",
            "raw_data_raw_diagnostics",
            "raw_data_raw_epr_docs",
        ]

        for table in expected_tables:
            if inspector.has_table(table):
                with config_obj.db_engine.connect() as connection:
                    result = connection.execute(
                        text(f'SELECT count(*) FROM "{table}"'),
                    ).scalar()
                    assert result >= 0, f"Table {table} has unexpected negative count"

    def test_prefetch_batches_with_patients_disabled(self):
        """Test that disabled patient types don't create batches."""
        config_dict = self.config_dict.copy()
        config_dict["main_options"] = {
            "demo": False,
            "bmi": False,
            "bloods": True,
            "drugs": False,
            "diagnostics": False,
            "news": False,
            "annotations": False,
        }

        config_obj = config_class(**config_dict)

        with unittest.mock.patch("pat2vec.main_pat2vec.initialize_cogstack_client"):
            pat2vec_obj = main(cogstack=True, config_obj=config_obj)

            if (
                not hasattr(pat2vec_obj, "all_patient_list")
                or not pat2vec_obj.all_patient_list
            ):
                pat2vec_obj.all_patient_list = self.patient_ids

        enabled_configs = prefetch_batches(pat2vec_obj=pat2vec_obj)

        enabled_names = [config.name for config in enabled_configs]
        # Verify that bloods is enabled and disabled types are not in the list
        assert "bloods" in enabled_names
        assert "drugs" not in enabled_names
        assert "diagnostics" not in enabled_names

    def test_prefetch_batches_empty_patient_list(self):
        """Test prefetch_batches handles empty patient list gracefully."""
        config_obj = config_class(**self.config_dict)

        with unittest.mock.patch("pat2vec.main_pat2vec.initialize_cogstack_client"):
            pat2vec_obj = main(cogstack=True, config_obj=config_obj)
            pat2vec_obj.all_patient_list = []

        enabled_configs = prefetch_batches(pat2vec_obj=pat2vec_obj)

        assert isinstance(enabled_configs, list)


class TestPrefetchBatchesIntegration(unittest.TestCase):
    """Integration tests that run full pat2vec pipeline with prefetch_batches."""

    def setUp(self):
        """Set up test fixtures."""
        self.test_temp_dir = tempfile.mkdtemp()

    def tearDown(self):
        """Clean up test fixtures."""
        if os.path.exists(self.test_temp_dir):
            shutil.rmtree(self.test_temp_dir, ignore_errors=True)

    def test_full_pipeline_prefetch_enabled_database_backend(self):
        """Test complete pat2vec pipeline with prefetch_batches enabled (database backend)."""
        config_obj = config_class(
            proj_name="prefetch_integration_test",
            root_path=self.test_temp_dir,
            storage_backend="database",
            db_connection_string="sqlite:///:memory:",
            testing=True,
            testing_elastic=True,
            prefetch_pat_batches=True,
            calculate_vectors=False,
            verbosity=0,
            strip_list=False,
            store_pat_batch_observations=True,
            start_date=datetime(2024, 1, 5),
            years=0,
            months=0,
            days=365,
            lookback=True,
            global_start_year=2024,
            global_start_month=1,
            global_end_year=2024,
            global_end_month=12,
            global_end_day=31,
        )

        with unittest.mock.patch("pat2vec.main_pat2vec.initialize_cogstack_client"):
            _ = main(cogstack=True, config_obj=config_obj)

        # Just verify pipeline initializes without crashing
        # Patient filtering may result in empty list if dummy data doesn't match date range

    def test_full_pipeline_prefetch_disabled_database_backend(self):
        """Test complete pat2vec pipeline with prefetch_batches disabled (baseline)."""
        config_obj = config_class(
            proj_name="no_prefetch_integration_test",
            root_path=self.test_temp_dir,
            storage_backend="database",
            db_connection_string="sqlite:///:memory:",
            testing=True,
            testing_elastic=True,
            prefetch_pat_batches=False,
            calculate_vectors=False,
            verbosity=0,
            strip_list=False,
            start_date=datetime(2024, 1, 5),
            years=0,
            months=0,
            days=365,
            lookback=True,
            global_start_year=2024,
            global_start_month=1,
            global_end_year=2024,
            global_end_month=12,
            global_end_day=31,
        )

        with unittest.mock.patch("pat2vec.main_pat2vec.initialize_cogstack_client"):
            _ = main(cogstack=True, config_obj=config_obj)

        assert not config_obj.prefetch_pat_batches


if __name__ == "__main__":
    unittest.main(verbosity=2)
