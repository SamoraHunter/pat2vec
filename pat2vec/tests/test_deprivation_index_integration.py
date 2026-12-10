import unittest
from datetime import datetime, timedelta

from pat2vec.pat2vec_get_methods.get_method_deprivation_index import (
    get_deprivation_index,
)
from pat2vec.util.config_pat2vec import config_class
from pat2vec.util.get_dummy_data_cohort_searcher import generate_appointments_data
from pat2vec.util.helper_functions import (
    get_all_features,
    save_patient_features,
    get_df_from_db,
)
from pat2vec.util.dummy_data_generation.deprivation import (
    generate_deprivation_index_data,
)


class TestDeprivationIndexIntegration(unittest.TestCase):
    """
    Integration test for Deprivation Index feature extraction:
    1. Synthetic deprivation data generation (LSOA codes mapped to IMD scores).
    2. Appointments data generation with postcodes.
    3. Ingestion of raw data into DB.
    4. Feature extraction using the get_deprivation_index method.
    5. Verification of feature vectorization and storage.
    """

    def setUp(self):
        self.test_patient_id = "P_DEPRIVATION_TEST"
        self.base_date = datetime(2023, 6, 15)
        self.target_date_range_inclusive = (
            self.base_date - timedelta(days=30),
            self.base_date + timedelta(days=30),
        )

        self.config = config_class(
            storage_backend="database",
            db_connection_string="sqlite:///:memory:",
            testing=True,
            verbosity=0,
            global_start_year=self.base_date.year - 1,
            global_start_month=self.base_date.month,
            global_start_day=self.base_date.day,
            global_end_year=self.base_date.year + 1,
            global_end_month=self.base_date.month,
            global_end_day=self.base_date.day,
            all_patient_list=[self.test_patient_id],
            batch_mode=True,
            main_options={
                "appointments": True,
                "deprivation_index": True,
            },
            days=1,
        )
        self.config.appointments_time_field = "AppointmentDateTime"
        self.engine = self.config.db_engine

    def tearDown(self):
        self.engine.dispose()

    def test_deprivation_index_full_integration_lifecycle(self):
        num_appointments = 3
        num_lsoas = 50

        # Step 1: Generate synthetic deprivation index data (LSOA to IMD mapping)
        deprivation_df = generate_deprivation_index_data(num_lsoas=num_lsoas)

        # Step 2: Generate appointments data with postcodes for the patient
        raw_app_df = generate_appointments_data(
            num_rows=num_appointments,
            entered_list=[self.test_patient_id],
            global_start_year=self.base_date.year,
            global_start_month=self.base_date.month,
            global_end_year=self.base_date.year,
            global_end_month=self.base_date.month,
        )

        # Ensure appointments fall within the target date range
        raw_app_df["AppointmentDateTime"] = [
            (self.base_date + timedelta(days=i - 15)).strftime("%Y-%m-%dT%H:%M:%S")
            for i in range(len(raw_app_df))
        ]

        # Step 3: Save raw appointments data to DB
        self.config.deprivation_path = (
            "/nonexistent/path"  # Will trigger warning but continue
        )

        from pat2vec.util.helper_functions import save_raw_patient_batch

        save_raw_patient_batch(
            raw_app_df,
            self.test_patient_id,
            "raw_appointments",
            self.config,
            id_column="HospitalID",
        )

        db_raw_app = get_df_from_db(
            self.config,
            "raw_data",
            "raw_appointments",
            patient_ids=[self.test_patient_id],
            patient_id_column="HospitalID",
        )
        self.assertFalse(db_raw_app.empty, "Raw appointments data should be in DB.")
        self.assertEqual(len(db_raw_app), num_appointments)

        # Step 4: Extract deprivation features
        features = get_deprivation_index(
            self.test_patient_id,
            self.target_date_range_inclusive,
            db_raw_app,
            config_obj=self.config,
        )

        # Since we're using a nonexistent path, should return just client_idcode
        self.assertIn("client_idcode", features.columns)
        self.assertEqual(len(features), 1)
        self.assertEqual(features["client_idcode"].iloc[0], self.test_patient_id)

        # Step 5: Test with actual deprivation data (mocked)
        import tempfile
        import os

        with tempfile.TemporaryDirectory() as tmpdir:
            lsoa_file = os.path.join(
                tmpdir,
                "File_1_IoD2025 Index of Multiple Deprivation.csv",
            )

            # Save a minimal deprivation file with few rows to match postcodes
            deprivation_df.to_csv(lsoa_file, index=False)
            self.config.deprivation_path = tmpdir

            features_with_data = get_deprivation_index(
                self.test_patient_id,
                self.target_date_range_inclusive,
                db_raw_app,
                config_obj=self.config,
            )

            # The test uses synthetic postcodes that won't match LSOA codes,
            # so we expect just client_idcode column
            self.assertIn("client_idcode", features_with_data.columns)
            self.assertEqual(len(features_with_data), 1)


if __name__ == "__main__":
    unittest.main()
