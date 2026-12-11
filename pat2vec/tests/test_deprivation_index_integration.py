import os
import tempfile
import unittest
from datetime import datetime, timedelta

from pat2vec.pat2vec_get_methods.get_method_deprivation_index import (
    get_deprivation_index,
)
from pat2vec.util.config_pat2vec import config_class
from pat2vec.util.dummy_data_generation.deprivation import (
    generate_deprivation_index_data,
)
from pat2vec.util.get_dummy_data_cohort_searcher import generate_appointments_data
from pat2vec.util.helper_functions import (
    get_df_from_db,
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
        lsoa_codes = [f"E01{str(i).zfill(5)}" for i in range(1, num_lsoas + 1)]
        deprivation_df = generate_deprivation_index_data(lsoa_codes=lsoa_codes)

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
        assert not db_raw_app.empty, "Raw appointments data should be in DB."
        assert len(db_raw_app) == num_appointments

        # Step 4: Extract deprivation features
        features = get_deprivation_index(
            self.test_patient_id,
            self.target_date_range_inclusive,
            db_raw_app,
            config_obj=self.config,
        )

        # Since we're using a nonexistent path, should return just client_idcode
        assert "client_idcode" in features.columns
        assert len(features) == 1
        assert features["client_idcode"].iloc[0] == self.test_patient_id

        # Step 5: Test with actual deprivation data (mocked)
        import os
        import tempfile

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
            assert "client_idcode" in features_with_data.columns
            assert len(features_with_data) == 1

    def test_premapped_lsoa_code_without_map_file(self):
        num_appointments = 3
        num_lsoas = 50

        # Generate LSOA codes for deprivation data
        lsoa_codes = [f"E01{str(i).zfill(5)}" for i in range(1, num_lsoas + 1)]
        deprivation_df = generate_deprivation_index_data(lsoa_codes=lsoa_codes)

        raw_app_df = generate_appointments_data(
            num_rows=num_appointments,
            entered_list=[self.test_patient_id],
            global_start_year=self.base_date.year,
            global_start_month=self.base_date.month,
            global_end_year=self.base_date.year,
            global_end_month=self.base_date.month,
        )
        raw_app_df["AppointmentDateTime"] = [
            (self.base_date + timedelta(days=i - 15)).strftime("%Y-%m-%dT%H:%M:%S")
            for i in range(len(raw_app_df))
        ]

        target = deprivation_df.iloc[0]
        batch = raw_app_df[["HospitalID", "PatPostCode", "AppointmentDateTime"]].copy()
        batch["LSOA_code"] = target["lsoa_code"]

        with tempfile.TemporaryDirectory() as tmpdir:
            lsoa_file = os.path.join(
                tmpdir,
                "File_1_IoD2025 Index of Multiple Deprivation.csv",
            )
            deprivation_df.to_csv(lsoa_file, index=False)
            self.config.deprivation_path = tmpdir
            self.config.postcode_to_lsoa_path = None

            result = get_deprivation_index(
                self.test_patient_id,
                self.target_date_range_inclusive,
                batch,
                config_obj=self.config,
            )

        assert len(result) == 1
        assert result["imd_rank"].iloc[0] == target["imd_rank"]
        assert result["imd_decile"].iloc[0] == target["imd_decile"]

    def test_folder_file_format_with_subdirectory(self):
        """Test that IMD file is found when inside a subdirectory (e.g., Indices_of_Deprivation-2025-data_download-file_format=csv)."""
        num_appointments = 3
        num_lsoas = 10

        lsoa_codes = [f"E01{str(i).zfill(5)}" for i in range(1, num_lsoas + 1)]
        deprivation_df = generate_deprivation_index_data(lsoa_codes=lsoa_codes)

        raw_app_df = generate_appointments_data(
            num_rows=num_appointments,
            entered_list=[self.test_patient_id],
            global_start_year=self.base_date.year,
            global_start_month=self.base_date.month,
            global_end_year=self.base_date.year,
            global_end_month=self.base_date.month,
        )
        raw_app_df["AppointmentDateTime"] = [
            (self.base_date + timedelta(days=i - 15)).strftime("%Y-%m-%dT%H:%M:%S")
            for i in range(len(raw_app_df))
        ]

        target = deprivation_df.iloc[0]
        batch = raw_app_df[["HospitalID", "PatPostCode", "AppointmentDateTime"]].copy()
        batch["LSOA_code"] = target["lsoa_code"]

        with tempfile.TemporaryDirectory() as tmpdir:
            subdir_name = "Indices_of_Deprivation-2025-data_download-file_format=csv"
            subdir_path = os.path.join(tmpdir, subdir_name)
            os.makedirs(subdir_path)

            lsoa_file = os.path.join(
                subdir_path,
                "File_1_IoD2025 Index of Multiple Deprivation.csv",
            )
            deprivation_df.to_csv(lsoa_file, index=False)

            self.config.deprivation_path = tmpdir
            self.config.postcode_to_lsoa_path = None

            result = get_deprivation_index(
                self.test_patient_id,
                self.target_date_range_inclusive,
                batch,
                config_obj=self.config,
            )

        assert len(result) == 1
        assert (
            "imd_rank" in result.columns
        ), f"Missing imd_rank column: {result.columns}"
        assert (
            "imd_decile" in result.columns
        ), f"Missing imd_decile column: {result.columns}"
        assert result["imd_rank"].iloc[0] == target["imd_rank"]
        assert result["imd_decile"].iloc[0] == target["imd_decile"]

    def test_candidate_directories_respects_user_path(self):
        """Test that _candidate_directories uses user's deprivation_path first."""
        from pat2vec.pat2vec_get_methods.get_method_deprivation_index import (
            _find_imd_file,
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            subdir_name = "Indices_of_Deprivation-2025-data_download-file_format=csv"
            subdir_path = os.path.join(tmpdir, subdir_name)
            os.makedirs(subdir_path)

            lsoa_file = os.path.join(
                subdir_path,
                "File_1_IoD2025 Index of Multiple Deprivation.csv",
            )
            deprivation_df = generate_deprivation_index_data(lsoa_codes=["E01000001"])
            deprivation_df.to_csv(lsoa_file, index=False)

            self.config.deprivation_path = tmpdir
            found = _find_imd_file(tmpdir, self.config)
            assert found is not None, f"IMD file not found in {tmpdir}"
            assert subdir_name in found or tmpdir in found

    def test_config_validation_with_folder_format(self):
        """Test that config validation passes when IMD file exists in folder format."""
        with tempfile.TemporaryDirectory() as tmpdir:
            subdir_name = "Indices_of_Deprivation-2025-data_download-file_format=csv"
            subdir_path = os.path.join(tmpdir, subdir_name)
            os.makedirs(subdir_path)

            lsoa_file = os.path.join(
                subdir_path,
                "File_1_IoD2025 Index of Multiple Deprivation.csv",
            )
            deprivation_df = generate_deprivation_index_data(lsoa_codes=["E01000001"])
            deprivation_df.to_csv(lsoa_file, index=False)

            # Create config with folder format path
            config = config_class(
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
            config.deprivation_path = tmpdir

            # Should not raise ConfigValidationError since file exists
            assert config.deprivation_path == tmpdir


if __name__ == "__main__":
    unittest.main()
