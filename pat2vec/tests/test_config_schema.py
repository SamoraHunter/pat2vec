from datetime import datetime

import pandas as pd
import pytest

from pat2vec.util.config_schema import (
    ConfigSchema,
    LogRotationConfig,
    PatientConfig,
    TimeWindowConfig,
    validate_config,
)
from pat2vec.util.error_handling import ConfigValidationError


class TestTimeWindowConfig:
    def test_default_values(self):
        config = TimeWindowConfig()
        assert config.start_date == datetime(1995, 1, 1)
        assert config.years == 0
        assert config.months == 0
        assert config.days == 1
        assert config.lookback is True

    def test_custom_values(self):
        config = TimeWindowConfig(
            start_date=datetime(2020, 5, 15),
            years=2,
            months=3,
            days=5,
            lookback=False,
        )
        assert config.start_date == datetime(2020, 5, 15)
        assert config.years == 2
        assert config.months == 3
        assert config.days == 5
        assert config.lookback is False

    def test_time_window_interval_delta_property(self):
        config = TimeWindowConfig(years=1, months=2, days=3)
        delta = config.time_window_interval_delta
        assert delta.years == 1
        assert delta.months == 2
        assert delta.days == 3


class TestPatientConfig:
    def test_default_values(self):
        config = PatientConfig()
        assert config.use_controls is False
        assert config.treatment_control_ratio_n == 1
        assert config.sample_treatment_docs == 0
        assert config.patient_id_column_name == "client_idcode"
        assert config.individual_patient_window is False

    def test_ipw_requires_dataframe_at_config_schema_level(self):
        """When IPW is enabled in ConfigSchema, dataframe must be provided."""
        with pytest.raises(ConfigValidationError) as exc_info:
            ConfigSchema(patient_config={"individual_patient_window": True})
        assert "individual_patient_window_df must be provided" in str(exc_info.value)

    def test_custom_values_with_dataframe(self):
        df = pd.DataFrame(
            {
                "patient_id": ["A", "B"],
                "start_date": [datetime(2020, 1, 1), datetime(2021, 1, 1)],
            },
        )
        config = PatientConfig(
            individual_patient_window=True,
            individual_patient_window_df=df,
            patient_id_column_name="patient_id",
        )
        assert config.individual_patient_window is True
        assert config.patient_id_column_name == "patient_id"


class TestConfigSchema:
    def test_default_values(self):
        config = ConfigSchema()
        assert config.proj_name == "new_project"
        assert config.testing is False
        assert config.remote_dump is False

    def test_testing_and_remote_dump_incompatible(self):
        with pytest.raises(ValueError) as exc_info:
            ConfigSchema(operational={"testing": True}, remote_dump=True)
        assert "Cannot enable both `testing` and `remote_dump`" in str(exc_info.value)

    def test_prefetch_batches_with_ipw_incompatible(self):
        df = pd.DataFrame({"patient_id": ["A"], "start_date": [datetime(2020, 1, 1)]})
        with pytest.raises(ConfigValidationError) as exc_info:
            ConfigSchema(
                processing={"prefetch_pat_batches": True},
                patient_config={
                    "individual_patient_window": True,
                    "individual_patient_window_df": df,
                },
            )
        assert (
            "prefetch_pat_batches is not compatible with individual_patient_window"
            in str(exc_info.value)
        )

    def test_ipw_requires_dataframe(self):
        with pytest.raises(ConfigValidationError) as exc_info:
            ConfigSchema(patient_config={"individual_patient_window": True})
        assert "individual_patient_window_df must be provided" in str(exc_info.value)

    def test_ipw_auto_sets_id_column(self):
        df = pd.DataFrame({"patient_id": ["A"], "start_date": [datetime(2020, 1, 1)]})
        config = ConfigSchema(
            patient_config={
                "individual_patient_window": True,
                "individual_patient_window_df": df,
                "patient_id_column_name": "custom_id",
            },
        )
        assert config.patient_config.individual_patient_id_column_name == "custom_id"

    def test_sample_treatment_docs_with_ipw_incompatible(self):
        df = pd.DataFrame({"patient_id": ["A"], "start_date": [datetime(2020, 1, 1)]})
        with pytest.raises(ConfigValidationError) as exc_info:
            ConfigSchema(
                patient_config={
                    "individual_patient_window": True,
                    "individual_patient_window_df": df,
                    "sample_treatment_docs": 5,
                },
            )
        assert (
            "sample_treatment_docs cannot be used with individual_patient_window"
            in str(exc_info.value)
        )

    def test_computed_path_properties(self):
        config = ConfigSchema(suffix="_test")
        assert config.current_pat_annots_parts == "current_pat_annots_parts_test/"
        assert config.pre_document_batch_path == "current_pat_document_batches_test/"
        assert config.pre_bloods_batch_path == "current_pat_bloods_batches_test/"

    def test_feature_options_defaults(self):
        config = ConfigSchema()
        assert config.main_options.demo is True
        assert config.main_options.bloods is False
        assert config.main_options.annotations is False

    def test_feature_options_custom(self):
        options = {"bloods": True, "drugs": True, "annotations": True}
        config = ConfigSchema(main_options=options)
        assert config.main_options.bloods is True
        assert config.main_options.drugs is True
        assert config.main_options.annotations is True

    def test_access_nested_config_via_properties(self):
        """Verify that nested config can be accessed through properties."""
        config = ConfigSchema()
        # Properties should return values from sub-configs
        assert config.prefetch_pat_batches == False  # From processing
        assert config.testing == False  # From operational


class TestValidateConfig:
    def test_valid_config_dict(self):
        config_dict = {
            "proj_name": "test_project",
        }
        result = validate_config(config_dict)
        assert isinstance(result, ConfigSchema)
        assert result.proj_name == "test_project"

    def test_invalid_config_raises_error_due_to_ipw_validation(self):
        """Invalid configs are caught by pydantic during validation."""
        with pytest.raises(Exception) as exc_info:
            # This should raise because we don't provide a dataframe for IPW
            validate_config({"patient_config": {"individual_patient_window": True}})
        assert (
            "validation" in str(exc_info.value).lower()
            or "error" in str(exc_info.value).lower()
        )


class TestMigrateConfigToSchema:
    def test_migrate_from_dict(self):
        config_dict = {
            "proj_name": "migrated_project",
            "operational": {"testing": True},
        }
        result = validate_config(config_dict)
        assert isinstance(result, ConfigSchema)
        assert result.proj_name == "migrated_project"
        assert result.testing is True


class TestLogRotationConfig:
    def test_default_values(self):
        config = LogRotationConfig()
        assert config.max_bytes == 10_485_760
        assert config.backup_count == 5

    def test_custom_values(self):
        config = LogRotationConfig(max_bytes=5_242_880, backup_count=10)
        assert config.max_bytes == 5_242_880
        assert config.backup_count == 10

    def test_min_max_bytes_validation(self):
        with pytest.raises(Exception) as exc_info:
            LogRotationConfig(max_bytes=1_000_000)
        assert " greater than or equal to 1048576" in str(exc_info.value).lower()

    def test_max_max_bytes_validation(self):
        with pytest.raises(Exception) as exc_info:
            LogRotationConfig(max_bytes=2_000_000_000)
        assert " less than or equal to 1073741824" in str(exc_info.value).lower()

    def test_min_backup_count_validation(self):
        with pytest.raises(Exception) as exc_info:
            LogRotationConfig(backup_count=0)
        assert " greater than or equal to 1" in str(exc_info.value).lower()

    def test_max_backup_count_validation(self):
        with pytest.raises(Exception) as exc_info:
            LogRotationConfig(backup_count=101)
        assert " less than or equal to 100" in str(exc_info.value).lower()


class TestConfigSchemaLogRotationIntegration:
    def test_log_rotation_defaults_in_config_schema(self):
        config = ConfigSchema()
        log_config = config.log_rotation
        assert log_config.max_bytes == 10_485_760
        assert log_config.backup_count == 5

    def test_log_rotation_custom_values_in_config_schema(self):
        config = ConfigSchema(log_rotation={"max_bytes": 5_242_880, "backup_count": 10})
        log_config = config.log_rotation
        assert log_config.max_bytes == 5_242_880
        assert log_config.backup_count == 10

    def test_log_rotation_path_properties_integration(self):
        """Verify that ConfigSchema exposes log rotation settings via path properties."""
        config = ConfigSchema(
            paths={"current_path_dir": "/tmp/test_logs"},
            log_rotation={"max_bytes": 5_242_880, "backup_count": 10},
        )
        assert config.current_pat_annots_parts == "current_pat_annots_parts/"
        log_config = config.log_rotation
        assert log_config.max_bytes == 5_242_880
        assert log_config.backup_count == 10
