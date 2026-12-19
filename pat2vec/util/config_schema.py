from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
from dateutil.relativedelta import relativedelta
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

try:
    from dateutil.relativedelta import relativedelta
except ImportError:
    relativedelta = None  # type: ignore


class FeatureOptions(BaseModel):
    """Feature extraction options."""

    demo: bool = True
    bmi: bool = False
    height: bool = False
    weight: bool = False
    bloods: bool = False
    drugs: bool = False
    diagnostics: bool = False
    core_02: bool = False
    bed: bool = False
    vte_status: bool = False
    hosp_site: bool = False
    core_resus: bool = False
    obs: bool = False
    news: bool = False
    smoking: bool = False
    annotations: bool = False
    annotations_mrc: bool = False
    negated_presence_annotations: bool = False
    appointments: bool = False
    deprivation_index: bool = False
    annotations_reports: bool = False
    covid: bool = False
    textual_obs: bool = False
    ascribe_translog: bool = False

    epic_encounters: bool = False
    epic_clinical_notes: bool = False
    epic_medical_history: bool = False
    epic_orders: bool = False
    epic_orders_annotations: bool = False
    epic_lab_results: bool = False
    epic_patients: bool = False
    epic_imaging_reports: bool = False
    epic_clinical_notes_appointments: bool = False
    epic_clinical_notes_appointments_annotations: bool = False

    epic_clinical_notes_annotations: bool = False
    epic_medical_history_annotations: bool = False
    epic_imaging_reports_annotations: bool = False


class PathConfig(BaseModel):
    """Path-related configuration."""

    current_path_dir: str = "."
    proj_name: str = "new_project"
    root_path: str | None = None
    treatment_doc_filename: str = "treatment_docs.csv"
    credentials_path: str = "../../../credentials.py"
    test_data_path: str | None = None
    test_schema_path: str | None = None
    all_epr_patient_list_path: str = "../../all_client_idcodes_epr_unique.csv"

    @field_validator("root_path", mode="before")
    @classmethod
    def set_root_path_default(cls, v) -> str:
        if v is None:
            return "."
        return v


class TimeWindowConfig(BaseModel):
    """Time window configuration."""

    start_date: datetime = datetime(1995, 1, 1)
    years: int = 0
    months: int = 0
    days: int = 1
    lookback: bool = True

    @property
    def time_window_interval_delta(self) -> relativedelta:
        """Computed relativedelta from time window parameters."""
        return relativedelta(years=self.years, months=self.months, days=self.days)


class BackendConfig(BaseModel):
    """Storage backend configuration."""

    storage_backend: str = "database"
    db_connection_string: str | None = None
    remote_dump: bool = False
    hostname: str | None = None
    username: str | None = None
    password: str | None = None


class PatientConfig(BaseModel):
    """Patient cohort configuration."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    use_controls: bool = False
    treatment_control_ratio_n: int = 1
    sample_treatment_docs: int = 0
    patient_id_column_name: str = "client_idcode"
    all_patient_list: list[str] | None = None

    individual_patient_window: bool = False
    individual_patient_window_df: pd.DataFrame | None = None
    individual_patient_window_start_column_name: str | None = None
    individual_patient_id_column_name: str | None = None
    individual_patient_window_controls_method: str = "full"


class MedCATConfig(BaseModel):
    """MedCAT NLP configuration."""

    medcat: bool = False
    dummy_medcat_model: bool = False
    override_medcat_model_path: str | None = None
    gpu_mem_threshold: int = 4000
    annot_filter_options: dict[str, Any] | None = None


class OperationalConfig(BaseModel):
    """Operational flags and settings."""

    batch_mode: bool = True
    testing: bool = False
    verbosity: int = 3
    random_seed_val: int = 42
    multi_process: bool = False
    strip_list: bool = True

    store_annot: bool = False
    share_sftp: bool = True
    overwrite_stored_pat_docs: bool = False
    overwrite_stored_pat_observations: bool = False
    store_pat_batch_docs: bool = True
    store_pat_batch_observations: bool = True


class ProcessingConfig(BaseModel):
    """Processing control configuration."""

    calculate_vectors: bool = True
    prefetch_pat_batches: bool = False
    shuffle_pat_list: bool = False
    sanitize_pat_list: bool = False

    dropna_doc_timestamps: bool = True
    feature_engineering_arg_dict: dict[str, Any] | None = None
    split_clinical_notes: bool = True
    lookback: bool = True
    add_icd10: bool = False
    add_opc4s: bool = False
    data_type_filter_dict: dict[str, Any] | None = None
    filter_split_notes: bool = True

    anonymize_documents: bool = False
    anonymization_model_path: str | Path | None = None
    anonymize_before_save: bool = True

    client_idcode_term_name: str | None = None


class TimeFieldConfig(BaseModel):
    """Time field configuration for various data sources."""

    drug_time_field: str = "order_createdwhen"
    diagnostic_time_field: str = "order_createdwhen"
    appointments_time_field: str = "AppointmentDateTime"
    bloods_time_field: str = "basicobs_entered"
    epic_clinical_notes_time_field: str = "updatetime"
    epic_clinical_notes_appointments_time_field: str = "AppointmentDateTime"
    epic_orders_time_field: str = "document_UpdatedWhen"


class RetryConfig(BaseModel):
    """Retry configuration for external services.

    Controls retry behavior for transient failures with exponential backoff
    and optional jitter to prevent thundering herd problems.
    """

    max_retries: int = Field(default=3, ge=0, le=10)
    """Maximum number of retry attempts after initial failure.

    Minimum: 0 (no retries)
    Maximum: 10
    Default: 3

    Total attempts = 1 (initial) + max_retries
    """

    base_delay: float = Field(default=1.0, ge=0.1, le=60.0)
    """Initial delay between retries in seconds.

    Minimum: 0.1s
    Maximum: 60s
    Default: 1.0s

    Delay grows exponentially with each retry attempt.
    """

    max_delay: float = Field(default=60.0, ge=1.0, le=300.0)
    """Maximum delay between retries in seconds.

    Minimum: 1.0s
    Maximum: 300s (5 minutes)
    Default: 60.0s

    Delay will not exceed this value regardless of exponential backoff calculation.
    """

    jitter_enabled: bool = Field(default=True)
    """Add randomness to delay to prevent thundering herd.

    When True, adds +/- 50% randomness to calculated delays.
   recommended for distributed systems with many concurrent clients."""

    retryable_error_codes: list[str] = Field(
        default_factory=lambda: [
            "PAT2VEC_EXTERNAL_SERVICE_ERROR",
            "PAT2VEC_TIMEOUT_ERROR",
            "PAT2VEC_ELASTICSEARCH_ERROR",
        ],
    )
    """List of error codes that should trigger automatic retries."""

    @property
    def retryable_exceptions(self) -> tuple[str, ...]:
        """Return tuple of exception type names for use with error handling."""
        return tuple(self.retryable_error_codes)


class TimeoutConfig(BaseModel):
    """Timeout configuration per operation type.

    Allows fine-grained control over timeout behavior for different
    Elasticsearch operations based on their expected duration.
    """

    connect_timeout: float = Field(default=10.0, ge=1.0, le=60.0)
    """Connection establishment timeout in seconds."""

    read_timeout: float = Field(default=30.0, ge=5.0, le=300.0)
    """Read/response timeout for queries in seconds."""

    bulk_index_timeout: float = Field(default=120.0, ge=30.0, le=600.0)
    """Timeout for bulk indexing operations in seconds."""

    search_timeout: float = Field(default=60.0, ge=10.0, le=300.0)
    """Timeout for search/aggregation queries in seconds."""

    health_check_timeout: float = Field(default=5.0, ge=1.0, le=30.0)
    """Timeout for health check operations in seconds."""


class ElasticsearchConfig(BaseModel):
    """Elasticsearch-specific configuration.

    Provides comprehensive control over Elasticsearch connection behavior,
    retry policies, and timeout settings for production resilience.
    """

    client_idcode_term_name: str | None = None
    testing_elastic: bool = False
    check_patient_existence: bool = True

    retry: RetryConfig = Field(default_factory=RetryConfig)
    """Configuration for automatic retry with exponential backoff."""

    timeout: TimeoutConfig = Field(default_factory=TimeoutConfig)
    """Timeout settings per operation type."""


class ClinicalNotesConfig(BaseModel):
    """Clinical notes processing configuration."""

    split_clinical_notes: bool = True
    filter_split_notes: bool = True


class LogRotationConfig(BaseModel):
    """Log rotation configuration for production-grade log management.

    Controls file size limits and retention policy for structured logging.
    Ensures bounded disk usage and manageable log files in production environments.

    Examples:
        >>> from pat2vec.util.config_schema import LogRotationConfig
        >>> config = LogRotationConfig(max_bytes=5242880, backup_count=10)
        >>> f"Max size: {config.max_bytes} bytes, Retention: {config.backup_count} files"
        'Max size: 5242880 bytes, Retention: 10 files'

    """

    max_bytes: int = Field(default=10_485_760, ge=1_048_576, le=1_073_741_824)
    """Maximum log file size in bytes before rotation.

    Minimum: 1MB (1,048,576 bytes)
    Maximum: 1GB (1,073,741,824 bytes)
    Default: 10MB (10,485,760 bytes)

    Log files will rotate when they reach this size limit.
    """

    backup_count: int = Field(default=5, ge=1, le=100)
    """Number of rotated log files to keep.

    Minimum: 1 file
    Maximum: 100 files
    Default: 5 files

    Older rotated logs beyond this count will be deleted automatically.
    """


class NegationConfig(BaseModel):
    """Negation configuration."""

    negate_biochem: bool = False


class ConfigSchema(BaseModel):
    """Main pat2vec configuration schema.

    This is the validated configuration used for pat2vec feature extraction.
    All fields are validated at construction time to ensure valid configuration
    before job execution.

    Examples:
        >>> config = ConfigSchema(
        ...     proj_name="my_project",
        ...     start_date=datetime(2020, 1, 1),
        ...     main_options={"bloods": True, "drugs": True}
        ... )

    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    # Core configuration
    remote_dump: bool = False
    suffix: str = ""
    treatment_doc_filename: str = "treatment_docs.csv"
    treatment_control_ratio_n: int = 1
    proj_name: str = "new_project"

    # Sub-configurations
    paths: PathConfig = Field(default_factory=PathConfig)
    time_windows: TimeWindowConfig = Field(default_factory=TimeWindowConfig)
    backend: BackendConfig = Field(default_factory=BackendConfig)
    patient_config: PatientConfig = Field(default_factory=PatientConfig)
    medcat: MedCATConfig = Field(default_factory=MedCATConfig)
    operational: OperationalConfig = Field(default_factory=OperationalConfig)
    processing: ProcessingConfig = Field(default_factory=ProcessingConfig)
    time_fields: TimeFieldConfig = Field(default_factory=TimeFieldConfig)
    elasticsearch: ElasticsearchConfig = Field(default_factory=ElasticsearchConfig)
    log_rotation: LogRotationConfig = Field(default_factory=LogRotationConfig)

    # Individual feature options
    main_options: FeatureOptions = Field(default_factory=FeatureOptions)

    # Derived flags (computed from main_options)
    @property
    def add_icd10(self) -> bool:
        return self.processing.add_icd10

    @property
    def add_opc4s(self) -> bool:
        return self.processing.add_opc4s

    @property
    def calculate_vectors(self) -> bool:
        return self.processing.calculate_vectors

    @property
    def prefetch_pat_batches(self) -> bool:
        return self.processing.prefetch_pat_batches

    def __getattr__(self, name):
        """Allow accessing nested attributes as if they were top-level for backwards compatibility."""
        if name == "testing":
            return self.operational.testing
        msg = f"'{type(self).__name__}' object has no attribute '{name}'"
        raise AttributeError(
            msg,
        )

    # Validation rules
    @model_validator(mode="after")
    def validate_consistency(self):
        """Validate configuration consistency."""
        testing_value = self.operational.testing
        if testing_value and self.remote_dump:
            msg = (
                "Cannot enable both `testing` and `remote_dump`. "
                "Testing mode uses dummy data generators and does not support remote dumping."
            )
            raise ValueError(
                msg,
            )

        if self.prefetch_pat_batches and self.patient_config.individual_patient_window:
            from pat2vec.util.error_handling import ConfigValidationError

            msg = (
                "prefetch_pat_batches is not compatible with individual_patient_window"
            )
            raise ConfigValidationError(
                msg,
                config_field="processing.prefetch_pat_batches",
                url="https://samorahunter.github.io/pat2vec/errors/IPWConfigurationError.html#prefetch-and-ipw-incompatibility",
            )

        if self.patient_config.individual_patient_window:
            from pat2vec.util.error_handling import ConfigValidationError

            if self.patient_config.individual_patient_window_df is None:
                msg = (
                    "individual_patient_window_df must be provided when individual_patient_window is True. "
                    "Create a DataFrame with patient IDs and event dates (e.g., diagnosis dates)."
                )
                raise ConfigValidationError(
                    msg,
                    config_field="patient_config.individual_patient_window_df",
                    url="https://samorahunter.github.io/pat2vec/errors/IPWConfigurationError.html#missing-dataframe",
                )
            from pat2vec.util.error_handling import ConfigValidationError

            if self.patient_config.sample_treatment_docs > 0:
                msg = (
                    "sample_treatment_docs cannot be used with individual_patient_window. "
                    "IPW mode requires specific patient event dates, so random sampling is not supported."
                )
                raise ConfigValidationError(
                    msg,
                    config_field="patient_config.sample_treatment_docs",
                    url="https://samorahunter.github.io/pat2vec/errors/IPWConfigurationError.html#sample-sampling-and-ipw-incompatibility",
                )

        return self

    @model_validator(mode="after")
    def validate_ipw_id_column(self):
        """Ensure patient ID column is set for IPW mode."""
        if self.patient_config.individual_patient_window:
            if (
                self.patient_config.individual_patient_id_column_name is None
                and self.patient_config.patient_id_column_name is not None
            ):
                self.patient_config.individual_patient_id_column_name = (
                    self.patient_config.patient_id_column_name
                )
        return self

    # Computed path properties (matching config_class behavior)
    @property
    def current_pat_annots_parts(self) -> str:
        return f"current_pat_annots_parts{self.suffix}/"

    @property
    def pre_document_batch_path(self) -> str:
        return f"current_pat_document_batches{self.suffix}/"

    @property
    def pre_bloods_batch_path(self) -> str:
        return f"current_pat_bloods_batches{self.suffix}/"

    @property
    def outputs_folder(self) -> str:
        return "outputs"


def validate_config(config_dict: dict[str, Any]) -> ConfigSchema:
    """Validate and create a ConfigSchema from a dictionary.

    Args:
        config_dict: Dictionary containing configuration parameters.

    Returns:
        ConfigSchema: Validated configuration object.

    Raises:
        ConfigValidationError: If validation fails with actionable error messages.

    Examples:
        >>> config = validate_config({
        ...     'proj_name': 'test_project',
        ...     'start_date': datetime(2020, 1, 1),
        ...     'main_options': FeatureOptions(bloods=True)
        ... })
        ConfigSchema(
            proj_name='test_project',
            start_date=datetime.datetime(2020, 1, 1, 0, 0),
            main_options=FeatureOptions(...),
            ...
        )

    """
    try:
        return ConfigSchema(**config_dict)
    except Exception as e:
        from pat2vec.util.error_handling import ConfigValidationError

        msg = f"Configuration validation failed: {e!s}"
        raise ConfigValidationError(
            msg,
            config_field="top_level",
            url="https://samorahunter.github.io/pat2vec/errors/ConfigurationError.html#validation-error",
        ) from e


def migrate_config_to_schema(config_instance) -> ConfigSchema:
    """Migrate an existing config_class instance to the new schema.

    Args:
        config_instance: Instance of config_class to migrate.

    Returns:
        ConfigSchema: Validated configuration object with values from config_instance.

    Examples:
        >>> old_config = config_class()
        >>> new_schema = migrate_config_to_schema(old_config)

    """
    from pat2vec.util.error_handling import ConfigValidationError

    # Extract attributes from config_instance
    config_dict = {}

    for attr in dir(config_instance):
        if attr.startswith("_"):
            continue
        try:
            value = getattr(config_instance, attr)
            if not callable(value):
                config_dict[attr] = value
        except AttributeError:
            pass

    # Convert to schema
    try:
        return ConfigSchema(**config_dict)
    except Exception as e:
        msg = f"Failed to migrate config: {e!s}"
        raise ConfigValidationError(
            msg,
            context={"original_config_type": type(config_instance).__name__},
            url="https://samorahunter.github.io/pat2vec/errors/ConfigurationError.html#migration-error",
        ) from e
