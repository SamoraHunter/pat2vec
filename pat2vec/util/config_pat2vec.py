"""Main configuration class for pat2vec pipeline.

This module defines the core config_class that holds all pipeline parameters,
feature extraction options, time window settings, and storage backend
configuration. It serves as the central configuration hub for the entire
pat2vec system.

Usage:
    from datetime import datetime
    from pat2vec.util.config_pat2vec import config_class

    config = config_class(
        proj_name="my_project",
        start_date=datetime(2020, 1, 1),
        years=2,
        months=6,
        main_options={"demo": True, "bloods": False},
        storage_backend="database"
    )

Main Classes:
    config_class: Configuration class holding all pat2vec pipeline parameters

Module Functions:
    update_global_start_date: Update global start date
    validate_and_fix_global_dates: Validate and normalize date ranges

External Dependencies:
    - pat2vec.util.calculate_interval: Time interval calculations
    - pat2vec.util.config_enums: Enumerations for deployment modes and storage backends
    - pat2vec.util.error_handling: Configuration validation error handling
"""

import logging
import os
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

import pandas as pd
import paramiko
from dateutil.relativedelta import relativedelta
from IPython.display import display
from sqlalchemy import create_engine, event

if TYPE_CHECKING:
    from sqlalchemy import Engine

from pat2vec.util.calculate_interval import calculate_interval
from pat2vec.util.config_enums import (
    DeploymentMode,
    StorageBackend,
)
from pat2vec.util.current_pat_batch_path_methods import PathsClass
from pat2vec.util.error_handling import ConfigValidationError
from pat2vec.util.generate_date_list import generate_date_list
from pat2vec.util.methods_get import (
    add_offset_column,
    build_patient_dict,
)

logger = logging.getLogger(__name__)

T_config = TypeVar("T_config", bound="config_class")


# NOTE: This class is very large. Consider refactoring into smaller, more focused
# configuration objects (e.g., `PathConfig`, `TimeWindowConfig`, `FeatureConfig`).
class config_class:
    """Configuration object for the pat2vec feature extraction pipeline.

    This class holds all configuration parameters for a pat2vec run, including
    file paths, time window settings, feature selection, and operational flags.
    It serves as the central configuration hub that controls how patient data
    is processed through the entire pipeline.

    Key functionality:
        - Defines data extraction time windows (start/end dates, lookback/lookforward)
        - Selects which features to extract (demographics, bloods, etc.)
        - Configures storage backend (database or file system)
        - Sets up patient cohort filtering and sampling options
        - Manages MedCAT configuration for NLP annotation

    Attributes:
    ----------
        remote_dump: Flag for remote SFTP data dumping.
        suffix: Output folder name suffix.
        treatment_doc_filename: Input document containing the cohort list.
        treatment_control_ratio_n: Treatment vs control patient ratio.
        proj_name: Current project name (affects output paths).
        main_options: Dictionary of boolean flags for feature extraction options.

    Example:
    -------
        >>> config = config_class(proj_name="my_project", start_date=(2020, 1, 1))
        >>> # Use config with FeatureExtractionPipeline

    """

    def __init__(
        self,
        remote_dump: bool = False,
        suffix: str = "",
        treatment_doc_filename: str = "treatment_docs.csv",
        treatment_control_ratio_n: int = 1,
        proj_name: str = "new_project",
        current_path_dir: str = ".",
        main_options: dict[str, bool] | None = None,
        start_date: datetime = datetime(1995, 1, 1),
        years: int = 0,
        months: int = 0,
        days: int = 1,
        batch_mode: bool = True,
        store_annot: bool = False,
        share_sftp: bool = True,
        multi_process: bool = False,
        strip_list: bool = True,
        verbosity: int = 3,
        random_seed_val: int = 42,
        hostname: str | None = None,
        username: str | None = None,
        password: str | None = None,
        gpu_mem_threshold: int = 4000,
        testing: bool = False,
        dummy_medcat_model: bool = False,
        mode: str | None = None,
        use_controls: bool = False,
        medcat: bool = False,
        global_start_year: int | str | None = None,
        global_start_month: int | str | None = None,
        global_end_year: int | str | None = None,
        global_end_month: int | str | None = None,
        global_start_day: int | str | None = None,
        global_end_day: int | str | None = None,
        skip_additional_listdir: bool = False,
        start_time: datetime | None = None,
        root_path: str | None = None,
        negate_biochem: bool = False,
        patient_id_column_name: str = "client_idcode",
        overwrite_stored_pat_docs: bool = False,
        overwrite_stored_pat_observations: bool = False,
        store_pat_batch_docs: bool = True,
        store_pat_batch_observations: bool = True,
        annot_filter_options: dict[str, Any] | None = None,
        shuffle_pat_list: bool = False,
        individual_patient_window: bool = False,
        individual_patient_window_df: pd.DataFrame | None = None,
        individual_patient_window_start_column_name: str | None = None,
        individual_patient_id_column_name: str | None = None,
        individual_patient_window_controls_method: str = "full",  # full, random
        dropna_doc_timestamps: bool = True,
        time_window_interval_delta: relativedelta | None = None,
        feature_engineering_arg_dict: dict[str, Any] | None = None,
        split_clinical_notes: bool = True,
        lookback: bool = True,
        add_icd10: bool = False,
        add_opc4s: bool = False,
        override_medcat_model_path: str | None = None,
        data_type_filter_dict: dict[str, Any] | None = None,
        filter_split_notes: bool = True,
        client_idcode_term_name: str | None = None,
        sanitize_pat_list: bool = False,
        calculate_vectors: bool = True,
        prefetch_pat_batches: bool = False,
        sample_treatment_docs: int = 0,
        test_data_path: str | None = None,
        test_schema_path: str | None = None,
        credentials_path: str | None = None,
        storage_backend: str = "database",
        db_connection_string: str | None = None,
        check_patient_existence: bool = True,
        testing_elastic: bool = False,
        include_text_sample_in_annots: bool = False,
        include_full_doc_in_annots: bool = False,
        all_patient_list: list[str] | None = None,
        _skip_empty_ipw_validation: bool = False,
        _skip_ipw_date_validation: bool = False,
        all_epr_patient_list_path: str | None = None,
        anonymize_documents: bool = False,
        anonymization_model_path: str | None = None,
        anonymize_before_save: bool = True,
        deprivation_path: str | None = None,
        postcode_to_lsoa_path: str | None = None,
    ) -> None:
        """Initializes the configuration object for the pat2vec pipeline.
        This class holds all configuration parameters for a pat2vec run, including
        file paths, time window settings, feature selection, and operational flags.

        Args:
        ----
            remote_dump: If `True`, data will be dumped to a remote server via SFTP.
            suffix: A suffix to append to output folder names.
            treatment_doc_filename: The filename for the input document containing the
                primary cohort list.
            treatment_control_ratio_n: The ratio of treatment to control patients.
            proj_name: The name of the current project, used for creating
                project-specific folders where patient data batches and vectors are stored.
            current_path_dir: The current working directory.
            main_options: A dictionary of boolean flags to enable or disable specific
                feature extractions (e.g., 'demo', 'bloods', 'annotations').
                If `None`, a default dictionary is used.
            start_date: The anchor date for generating time windows. For global windows,
                this is the start. For individual windows, this is overridden per patient.
            years: The number of years in the time window duration.
            months: Number of months to add to the `start_date`.
            days: The number of days in the time window duration.
            batch_mode: Flag for batch processing mode.
            store_annot: Flag to store annotations.
            share_sftp: Flag for sharing SFTP connection.
            multi_process: Flag for multi-process execution. Deprecated.
            strip_list: If `True`, this will check for completed patients before
                starting to avoid redundancy.
            verbosity: Verbosity level for logging (0-9).
            random_seed_val: Random seed for reproducibility.
            hostname: Hostname for SFTP connection.
            username: Username for SFTP connection.
            password: Password for SFTP connection.
            gpu_mem_threshold: GPU memory threshold in MB for MedCAT.
            testing: If `True`, enables testing mode, which may use dummy data generators.
            dummy_medcat_model: If `True` and in testing mode, simulates a MedCAT model.
            use_controls: If `True`, this will add the desired ratio of controls at
                random from the global pool, requiring configuration with a master list
                of patients.
            medcat: Flag for MedCAT processing. If `True`, MedCAT will load into memory
                and be used for annotating.
            global_start_year: Global start year for the overall data extraction window.
            global_start_month: Global start month.
            global_start_day: Global start day.
            global_end_year: Global end year.
            global_end_month: Global end month.
            global_end_day: Global end day.
            skip_additional_listdir: If `True`, skips some `listdir` calls for performance.
            start_time: Start time for logging. Defaults to `datetime.now()`.
            root_path: The root directory for the project. If `None`, defaults to the
                current working directory.
            negate_biochem: Flag for negating biochemistry features.
            patient_id_column_name: Column name for patient IDs in input files.
            overwrite_stored_pat_docs: If `True`, overwrites existing stored patient documents.
            overwrite_stored_pat_observations: If `True`, overwrites existing stored
                patient observations.
            store_pat_batch_docs: If `True`, stores patient document batches.
            store_pat_batch_observations: If `True`, stores patient observation batches.
            annot_filter_options: Dictionary for filtering MedCAT annotations.
            shuffle_pat_list: Flag for shuffling the patient list.
            individual_patient_window: If `True`, uses patient-specific time windows
                defined in `individual_patient_window_df`.
            individual_patient_window_df: DataFrame with patient IDs and their individual
                start dates. Required if `individual_patient_window` is `True`.
            individual_patient_window_start_column_name: The column name for start dates
                in `individual_patient_window_df`.
            individual_patient_id_column_name: The column name for patient IDs in
                `individual_patient_window_df`.
            individual_patient_window_controls_method: Method for handling control
                patients in IPW mode ('full' or 'random').
            dropna_doc_timestamps: If `True`, drops documents with missing timestamps.
            time_window_interval_delta: The step/interval for each time slice vector.
            feature_engineering_arg_dict: Dictionary of arguments for feature engineering.
            split_clinical_notes: If `True`, clinical notes will be split by date and
                treated as individual documents with extracted dates. Requires a note
                splitter module.
            lookback: If `True`, the time window is calculated backward from the start
                date. If `False`, it's calculated forward.
            add_icd10: If `True`, appends ICD-10 codes to annotation batches.
            add_opc4s: Requires `add_icd10` to be `True`. If `True`, appends OPC4S codes
                to annotation batches.
            all_epr_patient_list_path: Path to a file containing all patient IDs, used
                for sampling controls.
            anonymize_documents: If `True`, anonymizes extracted clinical documents
                using the DeID model specified in `anonymization_model_path`.
                Defaults to `False`.
            anonymization_model_path: Path to the MedCAT DeIdModel pack used for
                anonymizing clinical documents. Required if `anonymize_documents=True`.
                Will raise FileNotFoundError if path doesn't exist (unless `testing=True`).
            anonymize_before_save: If `True`, anonymizes documents before saving to DB.
                If `False`, anonymizes after save. Defaults to `True`.
            deprivation_path: Path to the directory containing the UK Indices of Deprivation 2025
                files (File_1_IoD2025 Index of Multiple Deprecation.csv or .xlsx). If not set,
                defaults will be searched in candidate directories.
            postcode_to_lsoa_path: Path to a file or directory containing postcode-to-LSOA mapping
                data. If not set, defaults will be searched in candidate directories with
                patterns like ONSPD_*.csv or NSPL*.csv.
            override_medcat_model_path: Path to a MedCAT model pack to override the default.
            data_type_filter_dict: Dictionary for data type filtering.
            filter_split_notes: If enabled (`True`), the global time window filter will be
                reapplied after clinical note splitting.
            client_idcode_term_name: The Elasticsearch field name for patient ID searches.
            sanitize_pat_list: If `True`, sanitizes the patient list (e.g., to uppercase).
            calculate_vectors: If `True`, calculates feature vectors. If `False`, only
                extracts batches.
            prefetch_pat_batches: If `True`, fetches all raw data for all patients before
                processing. May use significant memory.
            storage_backend: The backend for storing intermediate data. Can be
                'database' (default) or 'file' (legacy).
            db_connection_string: The connection string for the database, required
                if `storage_backend` is 'database'.
            sample_treatment_docs: Number of patients to sample from the initial cohort
                list. `0` means no sampling.
            test_data_path: The path to the test data file, used when `testing` is `True`.
            test_schema_path: The path to the Elasticsearch schema JSON file, used when `testing_elastic` is `True`.
            credentials_path: Path to the credentials file.
            check_patient_existence: If `True`, verifies that patients exist in
                the enabled data sources (Elasticsearch) before processing.
                Defaults to `True`.
            testing_elastic: If `True`, testing mode will interact with a real (mocked/test)
                Elasticsearch instance instead of using dummy data generators.
            mode: Deployment mode. Can be 'development', 'staging', or 'production'.
                When provided, this overrides the testing/testing_elastic/dummy_medcat_model
                flags. Development uses dummy data (testing=True, testing_elastic=False),
                staging uses test DB (testing=True, testing_elastic=True), production uses
                real clinical data (testing=False, testing_elastic=False).
            all_patient_list: An optional list of patient IDs to process.

        """
        #: Unique identifier for this config instance (for tracking across log entries).
        self.config_id = str(uuid.uuid4())[:8]

        if mode is not None:
            try:
                deployment_mode = DeploymentMode(mode)
            except ValueError:
                msg = f"Invalid mode value '{mode}'. Must be one of: development, staging, production"
                raise ConfigValidationError(
                    msg,
                    config_field="mode",
                    context={
                        "provided_value": mode,
                        "valid_values": ["development", "staging", "production"],
                    },
                    url="https://samorahunter.github.io/pat2vec/errors/DeploymentModeError.html",
                )
            if deployment_mode == DeploymentMode.DEVELOPMENT:
                testing = True
                testing_elastic = False
                dummy_medcat_model = True
            elif deployment_mode == DeploymentMode.STAGING:
                testing = True
                testing_elastic = True
                dummy_medcat_model = True
            else:
                testing = False
                testing_elastic = False
                dummy_medcat_model = False

        if testing and remote_dump:
            msg = (
                "Testing mode and remote_dump cannot be enabled simultaneously. "
                "When using test mode (dummy data generators), SFTP remote dumping is not supported. "
                "Set `remote_dump=False` or use production mode for SFTP functionality."
            )
            raise ConfigValidationError(
                msg,
                config_field="testing and remote_dump",
                context={
                    "testing": testing,
                    "remote_dump": remote_dump,
                    "reason": "Testing uses dummy data generators which don't support SFTP",
                },
                url="https://samorahunter.github.io/pat2vec/errors/TestModeError.html#testing-and-remote-dump-incompatibility",
            )

        if prefetch_pat_batches and individual_patient_window:
            logger.warning(
                "Warning: 'prefetch_pat_batches' is not compatible with 'individual_patient_window'.",
            )
            logger.warning(
                "The prefetch mechanism uses a global time window, while IPW requires patient-specific windows.",
            )
            logger.warning(
                "Disabling 'prefetch_pat_batches' to ensure correct time windows are used for each patient.",
            )
            prefetch_pat_batches = False

        #: If `True`, fetches all raw data for all patients before processing. May use significant memory.
        self.prefetch_pat_batches = prefetch_pat_batches

        #: An optional list of patient IDs to process.
        self.all_patient_list = all_patient_list

        #: Skip empty DataFrame validation for IPW (used in tests).
        self._skip_empty_ipw_validation = _skip_empty_ipw_validation

        #: Skip IPW date validation for IPW (e.g., example/notebook data with future dates).
        self._skip_ipw_date_validation = _skip_ipw_date_validation

        #: If `True`, calculates feature vectors. If `False`, only extracts batches.
        self.calculate_vectors = calculate_vectors  # Calculate vectors for each patient else just extract batches

        #: Validate IPW configuration early to prevent TypeErrors
        if individual_patient_window:
            if individual_patient_window_df is None:
                msg = (
                    "Individual Patient Window (IPW) mode requires a valid DataFrame with patient windows. "
                    "Provide `individual_patient_window_df` with columns for patient IDs and event dates."
                )
                raise ConfigValidationError(
                    msg,
                    config_field="individual_patient_window_df",
                    context={
                        "individual_patient_window": True,
                        "issue": "DataFrame is missing when IPW mode is enabled",
                    },
                    url="https://samorahunter.github.io/pat2vec/errors/IPWConfigurationError.html#missing-dataframe",
                )
            # Resolve and set the ID column name early to satisfy downstream checks
            if individual_patient_id_column_name is None:
                individual_patient_id_column_name = patient_id_column_name
            self.individual_patient_id_column_name = individual_patient_id_column_name

        #: The name of the current project, used for creating project-specific folders.
        self.proj_name = proj_name

        #: Verbosity level for logging (0-9).
        self.verbosity = verbosity

        #: Validate storage backend parameter against StorageBackend enum
        if not StorageBackend.has_value(storage_backend):
            msg = (
                f"Invalid storage_backend value '{storage_backend}'. "
                "Must be one of: database, file (or filesystem). "
                "(database) - Uses SQLite or PostgreSQL. "
                "(file) - Uses local directory structure."
            )
            raise ConfigValidationError(
                msg,
                config_field="storage_backend",
                context={
                    "provided_value": storage_backend,
                    "valid_values": ["database", "filesystem"],
                },
                url="https://samorahunter.github.io/pat2vec/errors/StorageBackendError.html#invalid-storage-backend-value",
            )

        #: The backend for storing intermediate data ('database' or 'file').
        if storage_backend == StorageBackend.FILESYSTEM.value:
            storage_backend = StorageBackend.FILE.value
        self.storage_backend = storage_backend
        #: The connection string for the database.
        self.db_connection_string = db_connection_string
        #: If `True`, verifies that patients exist in the enabled data sources (Elasticsearch) before processing.
        self.check_patient_existence = check_patient_existence
        #: If `True`, tests run against a configured Elasticsearch instance.
        self.testing_elastic = testing_elastic

        #: Processing configuration object (for backward compatibility with newer Pydantic-based configs).
        from types import SimpleNamespace

        self.processing = SimpleNamespace(
            anonymize_documents=anonymize_documents,
            anonymize_before_save=anonymize_before_save,
            anonymization_model_path=anonymization_model_path,
            add_icd10=add_icd10,
            calculate_vectors=calculate_vectors,
            prefetch_pat_batches=prefetch_pat_batches,
        )

        #: Validate anonymization configuration
        if testing:
            # Skip model path validation in testing mode to allow tests to run without real models
            pass
        elif anonymize_documents and anonymization_model_path is not None:
            model_path = Path(anonymization_model_path)
            if not model_path.exists():
                msg = (
                    f"Anonymization model path does not exist: {model_path}. "
                    f"Please ensure the file exists at this location or update `anonymization_model_path`. "
                    "For testing, set `anonymize_documents=False` or provide a valid real model path for production."
                )
                raise ConfigValidationError(
                    msg,
                    config_field="anonymization_model_path",
                    context={
                        "provided_path": str(model_path),
                        "working_directory": os.getcwd(),
                    },
                    url="https://samorahunter.github.io/pat2vec/errors/FileNotFoundError.html#anonymization-model-path",
                )

        #: If `True`, includes the 'text_sample' column in annotation outputs.
        self.include_text_sample_in_annots = include_text_sample_in_annots

        #: If `True`, includes the full document text in the first annotation row.
        self.include_full_doc_in_annots = include_full_doc_in_annots

        #: The root directory for the project.
        self.root_path = root_path
        if self.root_path is None:
            if testing:
                # In testing mode, use /tmp for writable output files regardless of cwd()
                temp_proj_dir = os.path.join(
                    "/tmp",
                    f"pat2vec_test_{self.proj_name}_{uuid.uuid4().hex[:8]}",
                )
                self.root_path = f"{temp_proj_dir}/"
            else:
                self.root_path = f"{os.getcwd()}/{self.proj_name}/"

        # Ensure root_path exists early
        os.makedirs(self.root_path, exist_ok=True)

        self.db_engine: Engine | None = None
        if self.storage_backend == "database":
            if not self.db_connection_string:
                if testing:
                    logger.warning(
                        "`storage_backend` is 'database' but no `db_connection_string` provided during testing. Using in-memory SQLite.",
                    )
                    self.db_connection_string = "sqlite:///:memory:"
                else:
                    # Default to SQLite in project folder if no connection string provided
                    db_path = os.path.join(self.root_path, f"{self.proj_name}.db")
                    self.db_connection_string = f"sqlite:///{db_path}"
                    logger.info(
                        f"No `db_connection_string` provided. Using default SQLite database at: {self.db_connection_string}",
                    )

            # Ensure SQLite connection strings for absolute paths are correctly formatted.
            # SQLAlchemy requires 4 slashes for absolute Unix paths (sqlite:////path/to/db).
            if self.db_connection_string and self.db_connection_string.startswith(
                "sqlite:///",
            ):
                path_part = self.db_connection_string[10:]
                if path_part.startswith(
                    "/",
                ) and not self.db_connection_string.startswith("sqlite:////"):
                    self.db_connection_string = "sqlite:////" + path_part.lstrip("/")

            if self.db_connection_string == "sqlite:///:memory:":
                from sqlalchemy.pool import StaticPool

                self.db_engine = create_engine(
                    self.db_connection_string,
                    connect_args={"check_same_thread": False},
                    poolclass=StaticPool,
                )
            else:
                # For file-based SQLite, check same_thread and add timeout for proper concurrent access
                db_path = None
                if self.db_connection_string.startswith("sqlite:///"):
                    db_path = self.db_connection_string[len("sqlite:///") :]
                    # Add cleanup logic for existing database files with wrong permissions
                    if os.path.exists(db_path):
                        try:
                            if not os.access(db_path, os.W_OK):
                                file_stat = Path(db_path).stat()
                                if file_stat.st_uid == os.getuid():
                                    logger.warning(
                                        f"Database file {db_path} exists but isn't writable. "
                                        "Attempting cleanup before proceeding.",
                                    )
                                    os.remove(db_path)
                                    logger.info(
                                        f"Removed existing database file: {db_path}",
                                    )
                                else:
                                    logger.warning(
                                        f"Database file {db_path} is owned by another user "
                                        f"(uid {file_stat.st_uid}) and isn't writable. "
                                        "Falling back to file storage backend instead of "
                                        "removing it.",
                                    )
                                    self.storage_backend = "file"
                                    self.db_engine = None
                        except (PermissionError, OSError) as e:
                            logger.warning(
                                f"Could not remove existing database file {db_path}: {e}. "
                                "Database operations may fail if permissions are still denied.",
                            )

                    db_dir = os.path.dirname(db_path)
                    if db_dir:
                        os.makedirs(db_dir, exist_ok=True)

                    # Check if we can actually write to the directory
                    try:
                        test_file = os.path.join(db_dir, ".test_write_access")
                        open(test_file, "w").close()
                        os.remove(test_file)
                    except (PermissionError, OSError) as perm_err:
                        logger.warning(
                            f"Cannot write to database directory {db_dir}: {perm_err}. "
                            "Switching from database to file storage backend.",
                        )
                        self.storage_backend = "file"
                        self.db_engine = None
                else:
                    # If db_path is not defined (e.g., memory DB or not sqlite), skip permission check
                    pass

                # Only create engine if still using database backend after checks
                if (
                    self.storage_backend == "database"
                    and self.db_connection_string != "sqlite:///:memory:"
                ):
                    is_sqlite = self.db_connection_string.startswith("sqlite:")
                    connect_args = (
                        {"check_same_thread": False, "timeout": 30.0}
                        if is_sqlite
                        else {}
                    )
                    self.db_engine = create_engine(
                        self.db_connection_string,
                        connect_args=connect_args,
                    )

                    if is_sqlite:

                        @event.listens_for(self.db_engine, "connect")
                        def set_sqlite_wal_mode(conn, record):
                            # SQLite connection object is passed in the connect event
                            # Use execute() directly with string SQL for PRAGMA statements
                            conn.execute("PRAGMA journal_mode = WAL")

        self.sanitize_pat_list = sanitize_pat_list
        #: If `True`, skips some `listdir` calls for performance.
        self.skip_additional_listdir = skip_additional_listdir

        #: If enabled (`True`), the global time window filter will be reapplied after clinical note splitting.
        self.filter_split_notes = filter_split_notes

        #: The path to the test data file, used when `testing` is `True`.
        self.test_data_path = test_data_path

        #: The path to the test schema file, used when `testing_elastic` is `True`.
        self.test_schema_path = test_schema_path

        #: Path to the credentials file.
        if credentials_path is None:
            credentials_path = os.environ.get(
                "PAT2VECCREDENTIALS_PATH",
                "pat2vec/util/credentials.py",
            )
        self.credentials_path = credentials_path
        logger.info(f"credentials_path: {credentials_path}")

        #: A suffix to append to output folder names.
        self.suffix = suffix
        #: Validate treatment_doc_filename exists (unless testing mode or empty/default)
        if (
            not testing
            and treatment_doc_filename
            and treatment_doc_filename != "treatment_docs.csv"
        ):
            _treatment_path = Path(treatment_doc_filename)
            if not _treatment_path.exists():
                msg = (
                    f"treatment_doc_filename '{_treatment_path}' does not exist. "
                    "Ensure the file is in the correct location and the path is accurate. "
                    "You can also use `sample_treatment_docs` for quick testing with synthetic data."
                )
                raise ConfigValidationError(
                    msg,
                    config_field="treatment_doc_filename",
                    context={
                        "provided_path": str(_treatment_path),
                        "working_directory": os.getcwd(),
                        "file_exists": False,
                    },
                    url="https://samorahunter.github.io/pat2vec/errors/FileNotFoundError.html#patient-cohort-file",
                )

        #: The filename for the input document containing the primary cohort list.
        self.treatment_doc_filename = treatment_doc_filename
        #: The ratio of treatment to control patients.
        self.treatment_control_ratio_n = treatment_control_ratio_n

        #: Path to the pre-annotation parts directory.
        self.pre_annotation_path = f"current_pat_annots_parts{self.suffix}/"
        #: Path to the MRC pre-annotation parts directory.
        self.pre_annotation_path_mrc = f"current_pat_annots_mrc_parts{self.suffix}/"

        #: Path to the document annotation batches directory.
        self.pre_document_annotation_batch_path = (
            f"current_pat_documents_annotations_batches{self.suffix}/"
        )
        #: Path to the MCT document annotation batches directory.
        self.pre_document_annotation_batch_path_mct = (
            f"current_pat_documents_annotations_batches_mct{self.suffix}/"
        )
        self.pre_epic_clinical_notes_annotation_batch_path = (
            f"current_pat_epic_clinical_notes_annotations_batches{self.suffix}/"
        )
        self.pre_epic_clinical_notes_appointments_annotation_batch_path = f"current_pat_epic_clinical_notes_appointments_annotations_batches{self.suffix}/"
        self.pre_epic_imaging_reports_annotation_batch_path = (
            f"current_pat_epic_imaging_reports_annotations_batches{self.suffix}/"
        )
        #: Path to the report annotation batches directory.
        self.pre_report_annotation_batch_path_report = (
            f"current_pat_documents_annotations_batches_reports{self.suffix}/"
        )
        self.pre_epic_orders_annotation_batch_path = (
            f"current_pat_epic_orders_annotations_batches{self.suffix}/"
        )
        self.pre_epic_lab_results_annotation_batch_path = (
            f"current_pat_epic_lab_results_annotations_batches{self.suffix}/"
        )

        #: Path to the document batches directory.
        self.pre_document_batch_path = f"current_pat_document_batches{self.suffix}/"
        #: Path to the MCT document batches directory.
        self.pre_document_batch_path_mct = (
            f"current_pat_document_batches_mct{self.suffix}/"
        )

        #: Path to the textual observation document batches directory.
        self.pre_textual_obs_document_batch_path = (
            f"current_pat_textual_obs_document_batches{self.suffix}/"
        )

        #: Path to the textual observation annotation batches directory.
        self.pre_textual_obs_annotation_batch_path = (
            f"current_pat_textual_obs_annotations_batches{self.suffix}/"
        )

        #: Path to the report batches directory.
        self.pre_report_batch_path = (
            f"current_pat_document_batches_reports{self.suffix}/"
        )

        #: Path to the bloods batches directory.
        self.pre_bloods_batch_path = f"current_pat_bloods_batches{self.suffix}/"

        #: Path to the drugs batches directory.
        self.pre_drugs_batch_path = f"current_pat_drugs_batches{self.suffix}/"

        #: Path to the diagnostics batches directory.
        self.pre_diagnostics_batch_path = (
            f"current_pat_diagnostics_batches{self.suffix}/"
        )

        #: Path to the NEWS batches directory.
        self.pre_news_batch_path = f"current_pat_news_batches{self.suffix}/"

        #: Path to the observations batches directory.
        self.pre_obs_batch_path = f"current_pat_obs_batches{self.suffix}/"

        #: Path to the BMI batches directory.
        self.pre_bmi_batch_path = f"current_pat_bmi_batches{self.suffix}/"

        #: Path to the weight batches directory.
        self.pre_weight_batch_path = f"current_pat_weight_batches{self.suffix}/"

        #: Path to the height batches directory.
        self.pre_height_batch_path = f"current_pat_height_batches{self.suffix}/"

        #: Path to the demographics batches directory.
        self.pre_demo_batch_path = f"current_pat_demo_batches{self.suffix}/"

        #: Path to the miscellaneous batches directory.
        self.pre_misc_batch_path = f"current_pat_misc_batches{self.suffix}/"

        #: Path to the appointments batches directory.
        self.pre_appointments_batch_path = (
            f"current_pat_appointments_batches{self.suffix}/"
        )
        self.pre_ascribe_translog_batch_path = (
            f"current_pat_ascribe_translog_batches{self.suffix}/"
        )

        #: If `True`, stores patient document batches.
        self.store_pat_batch_docs = store_pat_batch_docs

        #: If `True`, stores patient observation batches.
        self.store_pat_batch_observations = store_pat_batch_observations

        #: A dictionary of boolean flags to enable or disable specific feature extractions.
        self.main_options = main_options

        #: Flag for negating biochemistry features.
        self.negate_biochem = negate_biochem
        #: Column name for patient IDs in input files.
        self.patient_id_column_name = patient_id_column_name

        #: If `True`, appends ICD-10 codes to annotation batches.
        self.add_icd10 = add_icd10
        #: If `True`, appends OPC4S codes to annotation batches. Requires `add_icd10` to be `True`.
        self.add_opc4s = add_opc4s

        #: Dictionary for data type filtering.
        self.data_type_filter_dict = data_type_filter_dict

        #: Flag for batch processing mode.
        self.batch_mode = batch_mode
        #: If `True`, data will be dumped to a remote server via SFTP.
        self.remote_dump = remote_dump

        #: Flag to store annotations.
        self.store_annot = store_annot
        #: Flag for sharing SFTP connection.
        self.share_sftp = share_sftp
        #: Flag for multi-process execution.
        self.multi_process = multi_process
        #: If `True`, checks for completed patients before starting to avoid redundancy.
        self.strip_list = strip_list
        #: Random seed for reproducibility.
        self.random_seed_val = random_seed_val

        #: Hostname for SFTP connection.
        self.hostname = hostname
        #: Username for SFTP connection.
        self.username = username
        #: Password for SFTP connection.
        self.password = password

        #: GPU memory threshold in MB for MedCAT.
        self.gpu_mem_threshold = gpu_mem_threshold

        #: If `True`, enables testing mode, which may use dummy data generators.
        self.testing = testing
        #: If `True`, adds the desired ratio of controls at random from the global pool.
        self.use_controls = use_controls

        #: Counter for skipped items.
        self.skipped_counter = 0  # init start

        #: Flag for MedCAT processing. If `True`, MedCAT will be used for annotating.
        self.medcat = medcat

        #: If `True`, overwrites existing stored patient documents.
        self.overwrite_stored_pat_docs = overwrite_stored_pat_docs

        #: If `True`, overwrites existing stored patient observations.
        self.overwrite_stored_pat_observations = overwrite_stored_pat_observations

        #: Dictionary for filtering MedCAT annotations.
        self.annot_filter_options = annot_filter_options

        #: Start time for logging.
        self.start_time = start_time

        #: Flag for shuffling the patient list.
        self.shuffle_pat_list = shuffle_pat_list

        #: If `True`, uses patient-specific time windows.
        self.individual_patient_window = individual_patient_window

        #: DataFrame with patient IDs and their individual start dates.
        self.individual_patient_window_df = individual_patient_window_df

        #: The column name for start dates in `individual_patient_window_df`.
        if individual_patient_window_start_column_name is None:
            individual_patient_window_start_column_name = (
                "anchor_date" if lookback else "start_date"
            )
        self.individual_patient_window_start_column_name = (
            individual_patient_window_start_column_name
        )

        #: The column name for patient IDs in `individual_patient_window_df`.
        self.individual_patient_id_column_name = individual_patient_id_column_name

        #: Method for handling control patients in IPW mode ('full' or 'random').
        self.individual_patient_window_controls_method = (
            individual_patient_window_controls_method
        )

        #: Path to the control list pickle file.
        self.control_list_path = "control_path.pkl"

        #: If `True`, drops documents with missing timestamps.
        self.dropna_doc_timestamps = dropna_doc_timestamps

        #: The step/interval for each time slice vector.
        if time_window_interval_delta is None:
            time_window_interval_delta = relativedelta(years=31)
        self.time_window_interval_delta = time_window_interval_delta

        #: If `True`, clinical notes will be split by date.
        self.split_clinical_notes = split_clinical_notes

        #: Path to a file containing all patient IDs, used for sampling controls.
        self.all_epr_patient_list_path = all_epr_patient_list_path

        #: If `True`, the time window is calculated backward from the start date.
        self.lookback = lookback

        #: Path to a MedCAT model pack to override the default.
        self.override_medcat_model_path = override_medcat_model_path

        if dummy_medcat_model is None:
            self.dummy_medcat_model = True
        else:
            self.dummy_medcat_model = dummy_medcat_model

        if start_time is None:
            self.start_time = datetime.now()

        #: The time field to use for drug orders.
        self.drug_time_field = "order_createdwhen"

        #: The time field to use for diagnostic orders.
        self.diagnostic_time_field = "order_createdwhen"

        #: The time field to use for appointments.
        self.appointments_time_field = "AppointmentDateTime"

        #: Path to the UK Index of Multiple Deprivation (IMD) 2025 CSV/XLSX files directory.
        self.deprivation_path = deprivation_path
        #: Path to postcode-to-LSOA mapping file(s).
        self.postcode_to_lsoa_path = postcode_to_lsoa_path

        #: The time field to use for bloods.
        self.bloods_time_field = "basicobs_entered"

        #: The time field to use for epic clinical notes.
        self.epic_clinical_notes_time_field = "updatetime"

        #: The time field to use for epic clinical notes appointments.
        self.epic_clinical_notes_appointments_time_field = "AppointmentDateTime"

        #: The time field to use for epic orders.
        self.epic_orders_time_field = "document_UpdatedWhen"

        if client_idcode_term_name is None:
            if testing_elastic:
                self.client_idcode_term_name = "client_idcode"
            else:
                self.client_idcode_term_name = "client_idcode.keyword"  # alt client_idcode.keyword #warn excludes on case basis.
        else:
            #: The Elasticsearch field name for patient ID searches.
            self.client_idcode_term_name = client_idcode_term_name

        if self.client_idcode_term_name == "client_idcode.keyword":
            logger.warning(
                "Warning: client_idcode_term_name 'client_idcode.keyword' is not case inclusive.",
            )

        if self.verbosity >= 1:
            logger.info(f"self.drug_time_field: {self.drug_time_field}")

            logger.info(f"self.diagnostic_time_field: {self.diagnostic_time_field}")

            logger.info(f"self.appointments_time_field: {self.appointments_time_field}")

            logger.info(f"self.bloods_time_field: {self.bloods_time_field}")

        default_main_options = {
            "demo": True,
            "bmi": False,
            "height": False,
            "weight": False,
            "bloods": False,
            "drugs": False,
            "diagnostics": False,
            "core_02": False,
            "bed": False,
            "vte_status": False,
            "hosp_site": False,
            "core_resus": False,
            "obs": False,
            "news": False,
            "smoking": False,
            "annotations": False,
            "annotations_mrc": False,
            "negated_presence_annotations": False,
            "appointments": False,
            "deprivation_index": False,
            "annotations_reports": False,
            "covid": False,
            "textual_obs": False,
            "ascribe_translog": False,
            # Epic Options
            "epic_encounters": False,
            "epic_clinical_notes": False,
            "epic_medical_history": False,
            "epic_orders": False,
            "epic_orders_annotations": False,
            "epic_lab_results": False,
            "epic_patients": False,
            "epic_imaging_reports": False,
            "epic_clinical_notes_appointments": False,
            "epic_clinical_notes_appointments_annotations": False,
            # Epic Annotation Options (required when using epic raw data with database backend)
            "epic_clinical_notes_annotations": False,
            "epic_medical_history_annotations": False,
            "epic_imaging_reports_annotations": False,
        }

        if main_options is not None:
            self._validate_main_options(main_options, default_main_options)
            self.main_options = {**default_main_options, **main_options}
        else:
            self.main_options = default_main_options

        # Validate required paths for enabled features
        from pat2vec.util.config_validator import validate_deprivation_index_paths

        errors = validate_deprivation_index_paths(self)
        if errors:
            raise ConfigValidationError("\n".join(errors))

        if self.verbosity > 1:
            logger.info("main_options set!")
            logger.info(self.main_options)

            logger.info("=== main_options enabled/disabled ===")
            for option, enabled in self.main_options.items():
                status = "ENABLED" if enabled else "DISABLED"
                logger.info(f"  {option}: {status}")

        if self.annot_filter_options is None:
            self.filter_arguments = {
                "Confidence": 0.8,
                "Accuracy": 0.8,
                "types": [
                    "qualifier value",
                    "procedure",
                    "substance",
                    "finding",
                    "environment",
                    "disorder",
                    "observable entity",
                ],
                # Specify the values you want to include in a list
                "Time_Value": ["Recent", "Past"],
                "Time_Confidence": 0.8,  # Specify the confidence threshold as a float
                # Specify the values you want to include in a list
                "Presence_Value": ["True"],
                "Presence_Confidence": 0.8,  # Specify the confidence threshold as a float
                # Specify the values you want to include in a list
                "Subject_Value": ["Patient"],
                "Subject_Confidence": 0.8,  # Specify the confidence threshold as a float
            }

        if feature_engineering_arg_dict is None:
            #: Dictionary of arguments for feature engineering.
            self.feature_engineering_arg_dict = {
                "drugs": {
                    "_num-drug-order": True,
                    "_days-since-last-drug-order": True,
                    "_days-between-first-last-drug": True,
                },
            }
        else:
            self.feature_engineering_arg_dict = feature_engineering_arg_dict

        #: Flag for handling negated presence annotations.
        self.negated_presence_annotations = self.main_options.get(
            "negated_presence_annotations",
        )

        if not remote_dump:
            #: Path to the patient lines parts directory for final outputs.
            self.current_pat_lines_path = os.path.join(
                self.root_path,
                f"current_pat_lines_parts{self.suffix}/",
            )
            if self.storage_backend == "file":
                os.makedirs(self.current_pat_lines_path, exist_ok=True)

        if not remote_dump:
            #: Path to the pre-annotation parts directory.
            self.pre_annotation_path = os.path.join(
                self.root_path,
                f"current_pat_annots_parts{self.suffix}/",
            )
            self.pre_annotation_path_mrc = os.path.join(
                self.root_path,
                f"current_pat_annots_mrc_parts{self.suffix}/",
            )

            #: Path to the document annotation batches directory.
            self.pre_document_annotation_batch_path = os.path.join(
                self.root_path,
                f"current_pat_documents_annotations_batches{self.suffix}/",
            )

            self.pre_document_annotation_batch_path_mct = os.path.join(
                self.root_path,
                f"current_pat_documents_annotations_batches_mct{self.suffix}/",
            )

            self.pre_epic_clinical_notes_annotation_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_clinical_notes_annotations_batches{self.suffix}/",
            )
            self.pre_epic_clinical_notes_appointments_annotation_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_clinical_notes_appointments_annotations_batches{self.suffix}/",
            )

            self.pre_epic_imaging_reports_annotation_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_imaging_reports_annotations_batches{self.suffix}/",
            )
            self.pre_epic_orders_annotation_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_orders_annotations_batches{self.suffix}/",
            )
            self.pre_epic_lab_results_annotation_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_lab_results_annotations_batches{self.suffix}/",
            )
            self.pre_epic_medical_history_annotation_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_medical_history_annotations_batches{self.suffix}/",
            )

            #: Path to the textual observation annotation batches directory.
            self.pre_textual_obs_annotation_batch_path = os.path.join(
                self.root_path,
                f"current_pat_textual_obs_annotations_batches{self.suffix}/",
            )

            self.pre_textual_obs_document_batch_path = os.path.join(
                self.root_path,
                f"current_pat_textual_obs_document_batches{self.suffix}/",
            )

            #: Path to the document batches directory.
            self.pre_document_batch_path = os.path.join(
                self.root_path,
                f"current_pat_document_batches{self.suffix}/",
            )
            self.pre_document_batch_path_mct = os.path.join(
                self.root_path,
                f"current_pat_document_batches_mct{self.suffix}/",
            )

            #: Path to the report document batches directory.
            self.pre_document_batch_path_reports = os.path.join(
                self.root_path,
                f"current_pat_document_batches_reports{self.suffix}/",
            )

            self.pre_document_annotation_batch_path_reports = os.path.join(
                self.root_path,
                f"current_pat_documents_annotations_batches_reports{self.suffix}/",
            )

            #: Path to the bloods batches directory.
            self.pre_bloods_batch_path = os.path.join(
                self.root_path,
                f"current_pat_bloods_batches{self.suffix}/",
            )

            self.pre_drugs_batch_path = os.path.join(
                self.root_path,
                f"current_pat_drugs_batches{self.suffix}/",
            )

            #: Path to the diagnostics batches directory.
            self.pre_diagnostics_batch_path = os.path.join(
                self.root_path,
                f"current_pat_diagnostics_batches{self.suffix}/",
            )

            self.pre_news_batch_path = os.path.join(
                self.root_path,
                f"current_pat_news_batches{self.suffix}/",
            )

            #: Path to the observations batches directory.
            self.pre_obs_batch_path = os.path.join(
                self.root_path,
                f"current_pat_obs_batches{self.suffix}/",
            )

            self.pre_bmi_batch_path = os.path.join(
                self.root_path,
                f"current_pat_bmi_batches{self.suffix}/",
            )

            #: Path to the weight batches directory.
            self.pre_weight_batch_path = os.path.join(
                self.root_path,
                f"current_pat_weight_batches{self.suffix}/",
            )

            #: Path to the height batches directory.
            self.pre_height_batch_path = os.path.join(
                self.root_path,
                f"current_pat_height_batches{self.suffix}/",
            )

            #: Path to the demographics batches directory.
            self.pre_report_batch_path = os.path.join(
                self.root_path,
                f"current_pat_document_batches_reports{self.suffix}/",
            )

            self.pre_misc_batch_path = os.path.join(
                self.root_path,
                f"current_pat_misc_batches{self.suffix}/",
            )

            self.pre_appointments_batch_path = os.path.join(
                self.root_path,
                f"current_pat_appointments_batches{self.suffix}/",
            )
            self.pre_ascribe_translog_batch_path = os.path.join(
                self.root_path,
                f"current_pat_ascribe_translog_batches{self.suffix}/",
            )

            # Epic Batch Paths
            self.pre_epic_encounters_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_encounters_batches{self.suffix}/",
            )
            self.pre_epic_clinical_notes_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_clinical_notes_batches{self.suffix}/",
            )
            self.pre_epic_medical_history_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_medical_history_batches{self.suffix}/",
            )
            self.pre_epic_orders_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_orders_batches{self.suffix}/",
            )
            self.pre_epic_lab_results_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_lab_results_batches{self.suffix}/",
            )
            self.pre_epic_patients_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_patients_batches{self.suffix}/",
            )
            self.pre_epic_imaging_reports_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_imaging_reports_batches{self.suffix}/",
            )
            self.pre_epic_clinical_notes_appointments_batch_path = os.path.join(
                self.root_path,
                f"current_pat_epic_clinical_notes_appointments_batches{self.suffix}/",
            )

            #: Path to the merged input batches directory.
            self.pre_merged_input_batches_path = os.path.join(
                self.root_path,
                f"merged_input_pat_batches{self.suffix}/",
            )

            #: The name of the output folder.
            self.output_folder = "outputs"

            if self.storage_backend == "file":
                #: An instance of the PathsClass for managing directory paths.
                self.PathsClass_instance = PathsClass(
                    self.root_path,
                    self.suffix,
                    self.output_folder,
                    create_dirs=True,
                )
            else:
                # For database backend, create PathsClass but without creating directories
                # since data is stored in SQLite instead of file batches
                self.PathsClass_instance = PathsClass(
                    self.root_path,
                    self.suffix,
                    self.output_folder,
                    create_dirs=False,
                )

        logger.info(f"Setting start_date to: {start_date}")
        #: The anchor date for generating time windows.
        self.start_date = start_date

        logger.info(f"Setting years to: {years}")
        #: The number of years in the time window duration.
        self.years = years

        logger.info(f"Setting months to: {months}")
        #: The number of months in the time window duration.
        self.months = months

        logger.info(f"Setting days to: {days}")
        #: The number of days in the time window duration.
        self.days = days

        #: The total time delta for the window.
        self.time_delta = relativedelta(days=days, weeks=0, months=months, years=years)

        num = calculate_interval(
            start_date=start_date,
            total_delta=self.time_delta,
            interval_delta=time_window_interval_delta,
        )

        logger.info(
            f"Number of {time_window_interval_delta} intervals in {self.time_delta}: {num}",
        )
        logger.info(f"Expected time interval vectors per patient: {num}")

        logger.info(
            f"Time interval vectors will span the following dates: {start_date} to {start_date + self.time_delta}",
        )

        #: Threshold for low slow execution warning.
        self.slow_execution_threshold_low = timedelta(seconds=10)
        #: Threshold for high slow execution warning.
        self.slow_execution_threshold_high = timedelta(seconds=30)
        #: Threshold for extreme slow execution warning.
        self.slow_execution_threshold_extreme = timedelta(seconds=60)

        #: Number of patients to sample from the initial cohort list. `0` means no sampling.
        self.sample_treatment_docs = sample_treatment_docs

        if self.testing:
            # This warning is now removed in helper_functions.py
            # but keeping it here for context.

            logger.info("Setting test options")

            # If in testing mode and no specific test data path is provided,
            # set it to the default path. This allows overriding it if needed.
            if self.test_data_path is None:
                if not self.testing_elastic:
                    # Resolve path relative to the package installation to support installed environments
                    # Current file is in pat2vec/util/, moving up to pat2vec/
                    _pkg_dir = os.path.dirname(
                        os.path.dirname(os.path.abspath(__file__)),
                    )
                    _internal_test_path = os.path.join(
                        _pkg_dir,
                        "tests",
                        "test_files",
                        "treatment_docs.csv",
                    )

                    if os.path.exists(_internal_test_path):
                        self.test_data_path = _internal_test_path
                    else:
                        # Fallback for source checkouts where test_files might be at repository root
                        # Use absolute path to ensure it works when CWD changes
                        self.test_data_path = os.path.abspath(
                            "test_files/treatment_docs.csv",
                        )

                    logger.info(f"Defaulting test_data_path to: {self.test_data_path}")
                else:
                    self.test_data_path = os.path.join(
                        self.root_path,
                        self.treatment_doc_filename,
                    )
                    logger.info(
                        f"Defaulting test_data_path to treatment_doc_filename: {self.test_data_path}",
                    )

            if not self.testing_elastic:
                logger.info("Updating main options with implemented test options")
                # Enforce implemented testing options
                self._update_main_options()

        # Ensure annotation modes auto-enable their raw data sources
        # This must run even in testing_elastic mode for features like epic_orders_annotations to work correctly
        if not self.testing_elastic or self.storage_backend == "database":
            self._ensure_annotation_raw_data_sync()

        if self.remote_dump:
            #: SFTP client object.

            logger.info(f"sftp root_path: {self.root_path}")
            hostname = self.hostname

            username = self.username
            password = self.password

            #: SSH client for remote connections.
            # Create an SSH client and connect to the remote machine
            self.ssh_client = paramiko.SSHClient()
            self.ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

            if not all([self.hostname, self.username, self.password]):
                msg = (
                    "Hostname, username, and password must be provided for remote dump."
                )
                raise ValueError(
                    msg,
                )

            self.ssh_client.connect(
                hostname=self.hostname,
                username=self.username,
                password=self.password,
            )

            #: SFTP client for remote file operations.
            self.sftp_client = self.ssh_client.open_sftp()

            if self.remote_dump:
                try:
                    # Test if remote_path exists
                    self.sftp_client.chdir(self.root_path)
                except OSError:
                    # Create remote_path
                    self.sftp_client.mkdir(self.root_path)

            #: Path to the pre-annotation parts directory on the remote server.
            self.pre_annotation_path = f"{self.root_path}{self.pre_annotation_path}"
            #: Path to the MRC pre-annotation parts directory on the remote server.
            self.pre_annotation_path_mrc = (
                f"{self.root_path}{self.pre_annotation_path_mrc}"
            )
            #: Path to the patient line directory on the remote server.
            self.current_pat_lines_path = (
                f"{self.root_path}current_pat_lines_parts{self.suffix}/"
            )

            if root_path == f"../{self.proj_name}/":
                try:
                    # Test if remote_path exists
                    self.sftp_client.chdir(self.pre_annotation_path)
                except OSError:
                    # Create remote_path
                    self.sftp_client.mkdir(self.pre_annotation_path)

                try:
                    # Test if remote_path exists
                    self.sftp_client.chdir(self.pre_annotation_path_mrc)
                except OSError:
                    # Create remote_path
                    self.sftp_client.mkdir(self.pre_annotation_path_mrc)

                try:
                    # Test if remote_path exists
                    self.sftp_client.chdir(self.current_pat_lines_path)
                except OSError:
                    # Create remote_path
                    self.sftp_client.mkdir(self.current_pat_lines_path)

            self.sftp_obj = self.sftp_client
            #: SFTP object for file operations.

        else:
            self.sftp_client = None
            self.sftp_obj = None

        if global_start_year is None:
            # For testing_elastic mode, use more recent dates that align with dummy data generators
            # Dummy data generators typically use 2020-2023 or similar ranges for realistic test scenarios
            if self.testing_elastic:
                (
                    self.global_start_year,
                    self.global_start_month,
                    self.global_start_day,
                    self.global_end_year,
                    self.global_end_month,
                    self.global_end_day,
                ) = ("2020", "01", "01", "2023", "12", "31")
            else:
                (
                    self.global_start_year,
                    self.global_start_month,
                    self.global_end_year,
                    self.global_end_month,
                    self.global_start_day,
                    self.global_end_day,
                ) = ("1995", "01", "2023", "11", "01", "01")
        else:
            self.global_start_year = str(
                global_start_year if global_start_year is not None else "1995",
            ).zfill(4)
            self.global_start_month = str(
                global_start_month if global_start_month is not None else "01",
            ).zfill(2)
            self.global_end_year = str(
                global_end_year if global_end_year is not None else "2023",
            ).zfill(4)
            self.global_end_month = str(
                global_end_month if global_end_month is not None else "12",
            ).zfill(2)
            self.global_start_day = str(
                global_start_day if global_start_day is not None else "01",
            ).zfill(2)
            self.global_end_day = str(
                global_end_day if global_end_day is not None else "01",
            ).zfill(2)

        self.initial_global_start_year = self.global_start_year
        self.initial_global_start_month = self.global_start_month
        self.initial_global_end_year = self.global_end_year
        self.initial_global_end_month = self.global_end_month
        self.initial_global_start_day = self.global_start_day
        self.initial_global_end_day = self.global_end_day

        # CRITICAL: Ensure global dates are in correct order for Elasticsearch
        try:
            self.global_start_date = datetime(
                int(self.global_start_year),
                int(self.global_start_month),
                int(self.global_start_day),
            )
            # Ensure the end date covers the full day to avoid losing boundary data points.
            self.global_end_date = datetime(
                int(self.global_end_year),
                int(self.global_end_month),
                int(self.global_end_day),
                0,
                0,
                0,
            )
        except (ValueError, TypeError):
            self.global_start_date = None
            self.global_end_date = None
        self._validate_and_fix_global_dates()

        # When testing_elastic=True, ensure global dates align with the date range used
        # for dummy data generation. If start_date is before global_start and in testing mode,
        # adjust it to avoid empty date lists.
        if (
            self.testing_elastic
            and hasattr(self, "start_date")
            and self.global_start_date is not None
            and self.start_date < self.global_start_date
        ):
            logger.info(
                f"Testing with elastic: adjusting start_date from {self.start_date} to align with global period",
            )

            # For lookback mode (default), start_date is treated as the END of the time window.
            # To cover global period (e.g., 2020-01-01 to 2023-12-31), we need:
            # - If using a small interval: set start_date after global_end so the full range is included
            # - For lookback: chronological_start = start_date - time_delta, chronological_end = start_date
            #   We want this to cover [global_start_date, global_end_date]

            if self.lookback:
                # With lookback=True, start_date represents the END of the time window.
                # For testing_elastic with sparse dummy data, we need to ensure date_list
                # covers all of global_start_date to global_end_date.

                if self.global_start_date and self.global_end_date:
                    duration_days = (
                        self.global_end_date.date() - self.global_start_date.date()
                    ).days

                    logger.info(
                        f"Period duration from {self.global_start_date.date()} to {self.global_end_date.date()}: {duration_days} days",
                    )

                    # For lookback mode, start_date is the end of the window.
                    # To cover [global_start, global_end], we need:
                    # - Window end (start_date) >= global_end
                    # - Window start (start_date - time_delta) <= global_start

                    # Set start_date to be 1 day after global_end so window covers it exactly
                    self.start_date = self.global_end_date + relativedelta(days=1)

                    # Set years/months/days to span the full period plus one extra day
                    self.years = 0
                    self.months = 0
                    self.days = duration_days + 1

                    logger.info(
                        f"Adjusted time window: start_date={self.start_date}, days={self.days}",
                    )
            else:
                # For non-lookback mode, start_date is BEFORE the window
                # Just set it to global_start_date as before
                self.start_date = self.global_start_date

            logger.info(
                f"Adjusted start_date to {self.start_date} for testing_elastic",
            )

            self.time_delta = relativedelta(
                days=self.days,
                weeks=0,
                months=self.months,
                years=self.years,
            )

            # Recalculate date_list since start_date changed
            if not self.individual_patient_window:
                self.date_list = generate_date_list(
                    self.start_date,
                    self.years,
                    self.months,
                    self.days,
                    time_window_interval_delta=self.time_window_interval_delta,
                    config_obj=self,
                )

        # Update global start date based on the provided start_date (only for forward looking)
        _updated_config = update_global_start_date(self, self.start_date)

        if not self.individual_patient_window:
            #: List of datetime objects for time window generation.
            self.date_list: list[datetime] = generate_date_list(
                self.start_date,
                self.years,
                self.months,
                self.days,
                time_window_interval_delta=self.time_window_interval_delta,
                config_obj=self,
            )

            if self.verbosity > 0:
                for date in self.date_list[0:5]:
                    logger.info(date)

            #: Number of patient lines (time slices) to generate.
            self.n_pat_lines = len(self.date_list)

        if self.individual_patient_window:
            logger.info("individual_patient_window set!")

            # check if user uploaded ipw dataframe already contains offset, if so do not compute and print warning.

            start_column_name = self.individual_patient_window_start_column_name
            id_column_name = self.individual_patient_id_column_name
            offset_column_name = start_column_name + "_offset"
            end_date_column_name = start_column_name + "_end_date"

            # Print a warning if the start column name is not in the dataframe
            if start_column_name not in self.individual_patient_window_df.columns:
                msg = (
                    f"Column '{start_column_name}' does not exist. "
                    f"Available columns: {list(self.individual_patient_window_df.columns)}. "
                    "Check your individual_patient_window_df has the correct column name set via individual_patient_window_start_column_name."
                )
                raise ValueError(msg)
            if id_column_name not in self.individual_patient_window_df.columns:
                msg = (
                    f"Column '{id_column_name}' does not exist. "
                    f"Available columns: {list(self.individual_patient_window_df.columns)}. "
                    "Check your individual_patient_window_df has the correct patient ID column name."
                )
                raise ValueError(msg)
            # print debug message about start column name, offset column name, end date column name, median time between start and end date
            if self.verbosity >= 1:
                logger.info(f"Start column name: {start_column_name}")
                logger.info(f"Offset column name: {offset_column_name}")
                logger.info(f"End date column name: {end_date_column_name}")
                if end_date_column_name in self.individual_patient_window_df.columns:
                    median_days = (
                        (
                            pd.to_datetime(
                                self.individual_patient_window_df[end_date_column_name],
                                errors="coerce",
                                utc=True,
                            )
                            - pd.to_datetime(
                                self.individual_patient_window_df[start_column_name],
                                errors="coerce",
                                utc=True,
                            )
                        )
                        .median()
                        .days
                    )
                    logger.info(
                        f"Median time between {start_column_name} and {end_date_column_name}: {median_days} days",
                    )

            # For IPW+lookback mode, exclude days from the offset calculation
            # because IPW uses the patient's actual window boundaries from anchor_date - duration
            if self.individual_patient_window and self.lookback:
                time_offset = -relativedelta(months=months, years=years)
            elif self.lookback:
                time_offset = -relativedelta(days=days, months=months, years=years)
            else:
                # Forward look or non-IPW mode
                time_offset = relativedelta(days=days, months=months, years=years)

            if offset_column_name in self.individual_patient_window_df.columns:
                logger.info("individual_patient_window already contains offset column")
                logger.info("skipping offset computation, using existing offset column")
                logger.info(
                    "if you want to recompute offset, delete offset column from dataframe",
                )
                logger.info(f'using existing offset column: "{offset_column_name}"')
                self.individual_patient_window_df[
                    self.individual_patient_window_start_column_name
                ] = pd.to_datetime(
                    self.individual_patient_window_df[
                        self.individual_patient_window_start_column_name
                    ],
                    errors="coerce",
                    utc=True,
                )
                self.individual_patient_window_df[offset_column_name] = pd.to_datetime(
                    self.individual_patient_window_df[offset_column_name],
                    errors="coerce",
                    utc=True,
                )
                self.individual_patient_window_df[end_date_column_name] = (
                    pd.to_datetime(
                        self.individual_patient_window_df[end_date_column_name],
                        errors="coerce",
                        utc=True,
                    )
                )

                self.patient_dict = build_patient_dict(
                    dataframe=self.individual_patient_window_df,
                    patient_id_column=id_column_name,
                    start_column=offset_column_name,
                    end_column=end_date_column_name,
                )

            else:
                logger.info("computing offset column")

                self.individual_patient_window_df = add_offset_column(
                    self.individual_patient_window_df,
                    start_column_name,
                    offset_column_name,
                    time_offset,
                    verbose=self.verbosity,
                )

                # Ensure the start_column_name is converted to datetime before building the patient_dict
                # The add_offset_column function internally converts it for offset calculation,
                # but the original column in the DataFrame might still be of a different type.
                self.individual_patient_window_df[
                    self.individual_patient_window_start_column_name
                ] = pd.to_datetime(
                    self.individual_patient_window_df[
                        self.individual_patient_window_start_column_name
                    ],
                    errors="coerce",
                    utc=True,
                )
                # Also convert the newly created offset column to ensure it's a timezone-aware datetime
                self.individual_patient_window_df[offset_column_name] = pd.to_datetime(
                    self.individual_patient_window_df[offset_column_name],
                    errors="coerce",
                    utc=True,
                )

                self.patient_dict = build_patient_dict(
                    dataframe=self.individual_patient_window_df,
                    patient_id_column=id_column_name,
                    start_column=(
                        offset_column_name
                        if self.lookback
                        else self.individual_patient_window_start_column_name
                    ),
                    end_column=(
                        self.individual_patient_window_start_column_name
                        if self.lookback
                        else offset_column_name
                    ),
                )

            logger.info(
                f"Built patient_dict with {len(self.patient_dict)} patients from {len(self.individual_patient_window_df)} rows.",
            )

            self.n_pat_lines = None
            self.date_list = None  # We will generate this in main_pat2vec under individiual patient window

        if self.verbosity > 3:
            logger.info(f"global_start_year = {self.global_start_year}")
            logger.info(f"global_start_month = {self.global_start_month}")
            logger.info(f"global_end_year = {self.global_end_year}")
            logger.info(f"global_end_month = {self.global_end_month}")
            logger.info(f"global_start_day = {self.global_start_day}")
            logger.info(f"global_end_day = {self.global_end_day}")

            if self.individual_patient_window:
                if self.patient_dict:
                    first_key = next(iter(self.patient_dict))
                    display(self.patient_dict[first_key])
            if self.data_type_filter_dict is not None:
                logger.info("data_type_filter_dict")
                logger.info(self.data_type_filter_dict)
                logger.info(self.data_type_filter_dict.keys())

        # Comprehensive validation after basic parameter assignments
        self._validate_time_window_config()
        self._validate_future_dates()
        self._validate_credentials_file()
        self._validate_required_fields()
        self._validate_mutually_exclusive_options()

        self._validate_config()

    def _validate_config(self) -> None:
        """Validates configuration parameters for consistency and correctness.

        Performs validation checks including:
            - Date range validation (start date must be before end date)
            - Future date validation (no dates in the future allowed)
            - Required field validation
            - Mutually exclusive option validation

        Raises:
            ValueError: If any validation check fails with a descriptive error message.

        """
        errors = []
        warnings = []

        current_datetime = datetime.now()

        # Validate future dates for global configuration
        if self.global_start_year and self.global_start_month and self.global_start_day:
            try:
                start_year = int(self.global_start_year)
                start_month = int(self.global_start_month)
                start_day = int(self.global_start_day)

                if (
                    start_year > current_datetime.year
                    or (
                        start_year == current_datetime.year
                        and start_month > current_datetime.month
                    )
                    or (
                        start_year == current_datetime.year
                        and start_month == current_datetime.month
                        and start_day > current_datetime.day
                    )
                ):
                    errors.append(
                        f"Global start date ({start_year}-{start_month:02d}-{start_day:02d}) is in the future. "
                        f"Current date is {current_datetime.strftime('%Y-%m-%d')}.",
                    )

            except (ValueError, TypeError):
                pass

        if self.global_end_year and self.global_end_month and self.global_end_day:
            try:
                end_year = int(self.global_end_year)
                end_month = int(self.global_end_month)
                end_day = int(self.global_end_day)

                if (
                    end_year > current_datetime.year
                    or (
                        end_year == current_datetime.year
                        and end_month > current_datetime.month
                    )
                    or (
                        end_year == current_datetime.year
                        and end_month == current_datetime.month
                        and end_day > current_datetime.day
                    )
                ):
                    errors.append(
                        f"Global end date ({end_year}-{end_month:02d}-{end_day:02d}) is in the future. "
                        f"Current date is {current_datetime.strftime('%Y-%m-%d')}.",
                    )

            except (ValueError, TypeError):
                pass

        # Validate individual patient window dates if using IPW
        if self.individual_patient_window and hasattr(
            self,
            "individual_patient_window_df",
        ):
            start_col = self.individual_patient_window_start_column_name
            end_col = f"{start_col}_end_date" if start_col else None

            if (
                start_col
                and start_col in self.individual_patient_window_df.columns
                and end_col
                and end_col in self.individual_patient_window_df.columns
            ):
                try:
                    df_start_dates = pd.to_datetime(
                        self.individual_patient_window_df[start_col],
                        errors="coerce",
                        utc=True,
                    )
                    df_end_dates = pd.to_datetime(
                        self.individual_patient_window_df[end_col],
                        errors="coerce",
                        utc=True,
                    )

                    invalid_date_pairs = df_start_dates.notna() & df_end_dates.notna()

                    if invalid_date_pairs.any():
                        start_as_dt = pd.to_datetime(df_start_dates[invalid_date_pairs])
                        end_as_dt = pd.to_datetime(df_end_dates[invalid_date_pairs])

                        future_mask = (
                            (start_as_dt.dt.year > current_datetime.year)
                            | (
                                (start_as_dt.dt.year == current_datetime.year)
                                & (start_as_dt.dt.month > current_datetime.month)
                            )
                            | (
                                (start_as_dt.dt.year == current_datetime.year)
                                & (start_as_dt.dt.month == current_datetime.month)
                                & (start_as_dt.dt.day > current_datetime.day)
                            )
                        ) | (
                            (end_as_dt.dt.year > current_datetime.year)
                            | (
                                (end_as_dt.dt.year == current_datetime.year)
                                & (end_as_dt.dt.month > current_datetime.month)
                            )
                            | (
                                (end_as_dt.dt.year == current_datetime.year)
                                & (end_as_dt.dt.month == current_datetime.month)
                                & (end_as_dt.dt.day > current_datetime.day)
                            )
                        )

                        start_after_end = start_as_dt > end_as_dt

                        # Skip IPW future date validation when testing or when explicitly skipped
                        if (
                            future_mask.any()
                            and not self._skip_ipw_date_validation
                            and not getattr(self, "testing", False)
                        ):
                            errors.append(
                                f"Found {future_mask.sum()} patient(s) with future dates in IPW configuration.",
                            )

                        if (
                            start_after_end.any()
                            and not self._skip_ipw_date_validation
                            and not getattr(self, "testing", False)
                        ):
                            errors.append(
                                f"Found {start_after_end.sum()} patient(s) where start date is after end date in IPW configuration.",
                            )

                except Exception as e:
                    logger.warning(
                        f"Could not validate IPW patient dates: {e}. "
                        "Continuing without this check.",
                    )

        # Validate mutually exclusive options
        if self.prefetch_pat_batches and self.individual_patient_window:
            warnings.append(
                "'prefetch_pat_batches' is not compatible with 'individual_patient_window'. "
                "Disabling prefetch as individual patient windows require patient-specific time windows.",
            )

        # Check required fields for database backend
        if self.storage_backend == "database":
            if not self.db_connection_string:
                errors.append(
                    "`storage_backend` is 'database' but no `db_connection_string` provided. "
                    "Either provide a connection string or set storage_backend='file'.",
                )

        # Check required fields for IPW
        if self.individual_patient_window:
            if not hasattr(self, "individual_patient_window_df") or (
                self.individual_patient_window_df is None
            ):
                errors.append(
                    "`individual_patient_window` is True but `individual_patient_window_df` is not provided. "
                    "A DataFrame with patient IDs and start dates is required for individual patient window mode.",
                )
            elif self.individual_patient_window_df.empty and not getattr(
                self,
                "_skip_empty_ipw_validation",
                False,
            ):
                errors.append(
                    "`individual_patient_window_df` is empty. Please provide a DataFrame with patient data.",
                )

            if not self.individual_patient_id_column_name:
                errors.append(
                    "`individual_patient_id_column_name` must be specified when using `individual_patient_window`. "
                    "This should match the column name containing patient identifiers in your DataFrame.",
                )

        # Check that add_opc4s requires add_icd10
        if self.add_opc4s and not self.add_icd10:
            errors.append(
                "`add_opc4s` requires `add_icd10` to be True. "
                "OPC4S codes can only be appended when ICD-10 codes are included.",
            )

        # Raise errors and warnings
        if errors:
            error_msg = "\n".join(f"- {err}" for err in errors)
            error_summary = f"Configuration validation failed:\n{error_msg}"
            raise ValueError(error_summary)

        for warning in warnings:
            logger.warning(warning)

    def _get_test_options_dict(self) -> dict[str, bool]:
        """Returns a dictionary of implemented testing functions.

        The dictionary contains boolean flags for various features that have a
        dummy data generator implemented for testing purposes.

        Returns
        -------
            A dictionary with feature names as keys and a boolean indicating
            if a test implementation exists.

        """
        return {
            "demo": True,
            "bmi": True,
            "bloods": True,
            "drugs": True,
            "diagnostics": True,
            "core_02": True,
            "bed": True,
            "vte_status": True,
            "hosp_site": True,
            "core_resus": True,
            "obs": True,
            "news": True,
            "smoking": True,
            "annotations": True,
            "annotations_mrc": True,
            "negated_presence_annotations": False,
            "appointments": True,
            "deprivation_index": True,
            "annotations_reports": True,
            "covid": True,
            "textual_obs": True,
            # Epic Test Implementations
            "epic_encounters": True,
            "epic_clinical_notes": True,
            "epic_medical_history": True,
            "epic_orders": True,
            "epic_orders_annotations": True,
            "epic_clinical_notes_annotations": True,
            "epic_imaging_reports_annotations": True,
            "epic_medical_history_annotations": True,
            "epic_lab_results": True,
            "epic_patients": True,
            "epic_imaging_reports": True,
            "epic_clinical_notes_appointments": True,
            "epic_clinical_notes_appointments_annotations": True,
        }

    def _validate_main_options(
        self,
        user_options: dict[str, bool],
        valid_options: dict[str, bool],
    ) -> None:
        """Validates user-provided main_options against valid options.

        Args:
        ----
            user_options: Dictionary of options provided by the user.
            valid_options: Dictionary of valid option names with default values.

        Raises:
        ------
            ConfigValidationError: If any user-provided option is not in the valid options list.

        """
        valid_keys = set(valid_options.keys())
        user_keys = set(user_options.keys())

        invalid_keys = user_keys - valid_keys

        if invalid_keys:
            sorted_invalid = sorted(invalid_keys)
            sorted_valid = sorted(valid_keys)

            error_lines = [
                f"Invalid main_options key(s): {', '.join(sorted_invalid)}",
            ]

            for invalid_key in sorted_invalid:
                suggestions = [
                    valid_key
                    for valid_key in sorted_valid
                    if self._levenshtein_distance(invalid_key, valid_key) <= 3
                ]
                if suggestions:
                    error_lines.append(
                        f"  - '{invalid_key}' not found. Did you mean: {', '.join(sorted(suggestions))}?",
                    )
                else:
                    error_lines.append(
                        f"  - '{invalid_key}' not found. No close matches found.",
                    )

            error_lines.append(f"\nValid options are: {', '.join(sorted_valid)}")

            msg = "\n".join(error_lines)
            raise ConfigValidationError(
                msg,
                config_field="main_options",
                context={
                    "invalid_keys": sorted_invalid,
                    "valid_keys": sorted_valid,
                },
                url="https://samorahunter.github.io/pat2vec/TROUBLESHOOTING.html",
            )

    def _levenshtein_distance(self, s1: str, s2: str) -> int:
        """Calculates the Levenshtein distance between two strings.

        Args:
        ----
            s1: First string.
            s2: Second string.

        Returns:
        -------
            The edit distance between s1 and s2.

        """
        if len(s1) < len(s2):
            return self._levenshtein_distance(s2, s1)

        if len(s2) == 0:
            return len(s1)

        previous_row = range(len(s2) + 1)
        for i, c1 in enumerate(s1):
            current_row = [i + 1]
            for j, c2 in enumerate(s2):
                insertions = previous_row[j + 1] + 1
                deletions = current_row[j] + 1
                substitutions = previous_row[j] + (c1 != c2)
                current_row.append(min(insertions, deletions, substitutions))
            previous_row = current_row

        return previous_row[-1]

    def _update_main_options(self) -> None:
        """Disables main options that are not implemented for testing.

        This ensures that when `self.testing` is True, only features with
        available dummy data generators are enabled. It modifies `self.main_options`
        in place.
        """
        test_options_dict = self._get_test_options_dict()
        for option, value in self.main_options.items():
            if value and not test_options_dict.get(option, False):
                self.main_options[option] = False

    def _ensure_annotation_raw_data_sync(self) -> None:
        """Ensures raw data options are enabled when annotation options are enabled.

        When an annotation option is enabled (e.g., epic_clinical_notes_appointments_annotations)
        but the corresponding raw data option is disabled, this method auto-enables it.
        This is required because annotations depend on having access to raw document
        data from Elasticsearch, especially when using database storage backend.
        """
        if self.storage_backend != "database":
            return

        # Map from annotation options to their corresponding raw options
        # (if annotation is enabled, enable the raw option)
        annotation_to_raw_map = {
            "epic_clinical_notes_annotations": "epic_clinical_notes",
            "epic_clinical_notes_appointments_annotations": "epic_clinical_notes_appointments",
            "epic_imaging_reports_annotations": "epic_imaging_reports",
            "epic_medical_history_annotations": "epic_medical_history",
            "epic_orders_annotations": "epic_orders",
            "annotations": None,
            "annotations_mrc": None,
        }

        for annotation_option, raw_option in annotation_to_raw_map.items():
            if self.main_options.get(annotation_option, False):
                if raw_option is not None and not self.main_options.get(
                    raw_option,
                    False,
                ):
                    self.main_options[raw_option] = True
                    logger.info(
                        f"Auto-enabled '{raw_option}' because '{annotation_option}' is enabled "
                        "(required for annotation batch to fetch and save raw data).",
                    )

        # Map from raw options to their corresponding annotation options
        # (if raw option is enabled, also enable the annotation option)
        # This handles cases where old code enables "epic_orders" instead of "epic_orders_annotations"
        raw_to_annotation_map = {
            "epic_clinical_notes": "epic_clinical_notes_annotations",
            "epic_clinical_notes_appointments": "epic_clinical_notes_appointments_annotations",
            "epic_imaging_reports": "epic_imaging_reports_annotations",
            "epic_medical_history": "epic_medical_history_annotations",
            "epic_orders": "epic_orders_annotations",
        }

        for raw_option, annotation_option in raw_to_annotation_map.items():
            if self.main_options.get(raw_option, False):
                if not self.main_options.get(annotation_option, False):
                    self.main_options[annotation_option] = True
                    logger.info(
                        f"Auto-enabled '{annotation_option}' because '{raw_option}' is enabled "
                        "(annotations are required for this data source).",
                    )

    def _validate_and_fix_global_dates(self) -> None:
        """Ensures global start date is before the end date.

        If the start date is after the end date, it swaps them to ensure
        compatibility with Elasticsearch range queries and warns the user.
        Modifies date attributes in place.
        """
        try:
            global_start = datetime(
                int(self.global_start_year),
                int(self.global_start_month),
                int(self.global_start_day),
            )
            global_end = datetime(
                int(self.global_end_year),
                int(self.global_end_month),
                int(self.global_end_day),
            )

            if (
                self.global_start_date
                and self.global_end_date
                and self.global_start_date > self.global_end_date
            ):
                logger.warning(
                    f"Warning: Global start date ({global_start.date()}) is after "
                    f"global end date ({global_end.date()}).",
                )
                logger.warning(
                    "Swapping dates to ensure Elasticsearch compatibility...",
                )

                # Swap the date attributes
                (
                    self.global_start_year,
                    self.global_start_month,
                    self.global_start_day,
                    self.global_end_year,
                    self.global_end_month,
                    self.global_end_day,
                ) = (
                    self.global_end_year,
                    self.global_end_month,
                    self.global_end_day,
                    self.global_start_year,
                    self.global_start_month,
                    self.global_start_day,
                )
                # Also swap the datetime objects
                self.global_start_date, self.global_end_date = (
                    self.global_end_date,
                    self.global_start_date,
                )

        except (ValueError, TypeError) as e:
            logger.warning(
                f"Warning: Could not validate global dates due to invalid values: {e}",
            )

    def _validate_time_window_config(self) -> None:
        """Validates time window configuration parameters.

        Checks that:
            - years, months, days are non-negative integers
            - start_date + time_delta produces a valid end date
            - For lookback=True, window makes sense (start_date is 'end' of window)
            - Time delta components are not all zero

        Raises:
            ValueError: If any time window validation fails.

        """
        errors = []

        # Validate non-negative integer values for time components
        if self.years < 0:
            errors.append(
                f"`years` must be a non-negative integer, got {self.years}.",
            )
        if self.months < 0:
            errors.append(
                f"`months` must be a non-negative integer, got {self.months}.",
            )
        if self.days < 0:
            errors.append(
                f"`days` must be a non-negative integer, got {self.days}.",
            )

        # Validate that time delta is not zero (skip for IPW mode as windows are DataFrame-defined)
        if (
            self.years == 0
            and self.months == 0
            and self.days == 0
            and not getattr(self, "individual_patient_window", False)
        ):
            errors.append(
                "Time window cannot be zero duration. "
                "Please provide at least one of years, months, or days > 0.",
            )

        # Validate that start_date + time_delta produces a valid end date
        try:
            if self.lookback:
                # For lookback=True: window is [start_date - time_delta, start_date]
                # start_date should be the END of the window
                window_start = self.start_date - self.time_delta
                if window_start > self.start_date:
                    errors.append(
                        f"Invalid time window: with lookback=True, "
                        f"window start ({window_start}) cannot be after window end ({self.start_date})."
                        " This may indicate time_delta is negative or start_date is too early.",
                    )
            else:
                # For lookback=False: window is [start_date, start_date + time_delta]
                window_end = self.start_date + self.time_delta
                if window_end < self.start_date:
                    errors.append(
                        f"Invalid time window: with lookback=False, "
                        f"window end ({window_end}) cannot be before window start ({self.start_date})."
                        " This may indicate time_delta is negative.",
                    )
        except (ValueError, TypeError) as e:
            errors.append(
                f"Could not validate time window calculation: {e}. "
                f"start_date={self.start_date}, years={self.years}, months={self.months}, days={self.days}.",
            )

        if errors:
            error_msg = "\n".join(f"- {err}" for err in errors)
            error_summary = f"Time window validation failed:\n{error_msg}"
            raise ValueError(error_summary)

    def _validate_future_dates(self) -> None:
        """Validates that no dates are set in the future.

        Checks:
            - start_date cannot be in the future (relative to current datetime)
            - Global dates must be before current date
            - IPW start dates from dataframe cannot be in the future

        Raises:
            ValueError: If any future date validation fails.

        """
        errors = []
        current_datetime = datetime.now()

        # Validate start_date is not in the future
        start_date_to_check = self.start_date
        if getattr(start_date_to_check, "tzinfo", None) is not None:
            comparison_now = datetime.now(start_date_to_check.tzinfo)
        else:
            comparison_now = current_datetime
        if start_date_to_check > comparison_now:
            errors.append(
                f"`start_date` ({self.start_date}) cannot be in the future. "
                f"Current datetime is {comparison_now}.",
            )

        # Validate global dates are not in the future (only check actual date values)
        try:
            if (
                self.global_start_year
                and self.global_start_month
                and self.global_start_day
            ):
                start_year = int(self.global_start_year)
                start_month = int(self.global_start_month)
                start_day = int(self.global_start_day)

                # Only validate if date components are valid
                try:
                    global_start_date = datetime(start_year, start_month, start_day)
                    if global_start_date > current_datetime.replace(
                        hour=0,
                        minute=0,
                        second=0,
                        microsecond=0,
                    ):
                        errors.append(
                            f"Global start date ({start_year}-{start_month:02d}-{start_day:02d}) is in the future. "
                            f"Current date is {current_datetime.strftime('%Y-%m-%d')}.",
                        )
                except ValueError:
                    pass  # Invalid date values will be caught elsewhere

            if self.global_end_year and self.global_end_month and self.global_end_day:
                end_year = int(self.global_end_year)
                end_month = int(self.global_end_month)
                end_day = int(self.global_end_day)

                try:
                    global_end_date = datetime(end_year, end_month, end_day)
                    if global_end_date > current_datetime.replace(
                        hour=0,
                        minute=0,
                        second=0,
                        microsecond=0,
                    ):
                        errors.append(
                            f"Global end date ({end_year}-{end_month:02d}-{end_day:02d}) is in the future. "
                            f"Current date is {current_datetime.strftime('%Y-%m-%d')}.",
                        )
                except ValueError:
                    pass  # Invalid date values will be caught elsewhere
        except (ValueError, TypeError):
            pass

        # Validate IPW start dates are not in the future
        if self.individual_patient_window and hasattr(
            self,
            "individual_patient_window_df",
        ):
            start_col = getattr(
                self,
                "individual_patient_window_start_column_name",
                None,
            )

            if start_col and start_col in self.individual_patient_window_df.columns:
                try:
                    df_dates = pd.to_datetime(
                        self.individual_patient_window_df[start_col],
                        errors="coerce",
                        utc=True,
                    )

                    current_date_only = current_datetime.replace(
                        hour=0,
                        minute=0,
                        second=0,
                        microsecond=0,
                    )
                    future_mask = (
                        df_dates.dt.tz_localize(None).dt.floor("D") > current_date_only
                    )

                    if future_mask.any():
                        errors.append(
                            f"Found {future_mask.sum()} patient(s) with future start dates in IPW DataFrame. "
                            f"Future dates are not allowed.",
                        )
                except Exception as e:
                    logger.debug(
                        f"Date parsing issue in future-date validation "
                        f"(caught elsewhere): {e}",
                    )

        if errors:
            error_msg = "\n".join(f"- {err}" for err in errors)
            error_summary = f"Future date validation failed:\n{error_msg}"
            raise ValueError(error_summary)

    def _validate_credentials_file(self) -> None:
        """Validates that the credentials file exists and contains valid authentication data.

        This method performs fail-fast validation of credentials to catch configuration errors
        early, rather than failing later during Elasticsearch connection attempts with obscure
        NameError or authentication failures.

        Checks:
            - If the credentials file exists, it can be imported as a Python module
            - Required credentials fields are present and valid
        A missing credentials file logs a warning and skips validation, so flows
        that do not use Elasticsearch are not blocked.

        Raises:
            ConfigValidationError: If the credentials file exists but contains
                invalid or missing authentication data. Includes helpful error
                message with guidance on how to fix.

        """
        if self.testing:
            return

        if not self.credentials_path:
            return

        if not os.path.exists(self.credentials_path):
            logger.warning(
                f"Credentials file not found at {self.credentials_path}. "
                "This may cause authentication issues later.",
            )
            return

        # Try to import and validate the credentials module
        try:
            import importlib.util

            spec = importlib.util.spec_from_file_location(
                "credentials",
                self.credentials_path,
            )
            if spec is None or spec.loader is None:
                msg = (
                    f"Could not load credentials from '{self.credentials_path}'. "
                    "Ensure it is a valid Python (.py) file."
                )
                raise ConfigValidationError(msg, config_field="credentials")
            credentials_module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(credentials_module)

            username = getattr(credentials_module, "username", None)
            password = getattr(credentials_module, "password", None)
            api_key = getattr(credentials_module, "api_key", None)
            hosts = getattr(credentials_module, "hosts", [])

            # Validate that at least one valid authentication method is configured
            if not hosts or not isinstance(hosts, list) or len(hosts) == 0:
                msg = (
                    f"Credentials file '{self.credentials_path}' does not define 'hosts'. "
                    "Please add a list of Elasticsearch host URLs (e.g., hosts = ['https://your-host:9200'])."
                )
                raise ConfigValidationError(msg, config_field="credentials")

            api_key_provided = bool(
                api_key and isinstance(api_key, str) and api_key.strip(),
            )

            if not api_key_provided:
                if (
                    not username
                    or not isinstance(username, str)
                    or not username.strip()
                ):
                    msg = (
                        f"Credentials file '{self.credentials_path}' does not define a valid 'username'. "
                        "Please add your Elasticsearch username (e.g., username = 'your_username')."
                    )
                    raise ConfigValidationError(msg, config_field="credentials")

                if (
                    not password
                    or not isinstance(password, str)
                    or not password.strip()
                ):
                    msg = (
                        f"Credentials file '{self.credentials_path}' does not define a valid 'password'. "
                        "Please add your Elasticsearch password (e.g., password = 'your_password')."
                    )
                    raise ConfigValidationError(msg, config_field="credentials")

        except ImportError as e:
            msg = (
                f"Could not load credentials from '{self.credentials_path}'. "
                f"Error: {e}. Please ensure the file is valid Python syntax and defines "
                "username, password (or api_key), and hosts."
            )
            raise ConfigValidationError(msg, config_field="credentials") from e
        except SyntaxError as e:
            msg = (
                f"Credentials file '{self.credentials_path}' contains invalid Python syntax. "
                f"Error: {e}. Please fix the syntax or provide a valid credentials file."
            )
            raise ConfigValidationError(msg, config_field="credentials") from e

    def _validate_required_fields(self) -> None:
        """Validates that required fields are properly configured.

        Checks:
            - Credentials path exists or will be provided
            - IPW required columns exist in dataframe when using individual_patient_window
            - Database connection string when using database backend (if not testing)

        Raises:
            ValueError: If any required field validation fails.

        """
        errors = []

        # Validate IPW required columns in dataframe
        if self.individual_patient_window:
            required_columns = []

            if hasattr(self, "individual_patient_id_column_name"):
                required_columns.append(
                    self.individual_patient_id_column_name,
                )
            else:
                required_columns.append("client_idcode")

            if hasattr(self, "individual_patient_window_start_column_name"):
                start_col = self.individual_patient_window_start_column_name
                if start_col:
                    required_columns.append(start_col)
            # Default column names for IPW
            elif self.lookback:
                required_columns.append("anchor_date")
            else:
                required_columns.append("start_date")

            missing_columns = []
            for col in required_columns:
                if (
                    hasattr(self, "individual_patient_window_df")
                    and self.individual_patient_window_df is not None
                    and col not in self.individual_patient_window_df.columns
                ):
                    missing_columns.append(col)

            if missing_columns:
                errors.append(
                    f"IPW requires columns '{missing_columns}' in individual_patient_window_df, "
                    "but they were not found. Please provide a DataFrame with all required columns.",
                )

        # Validate database backend configuration (unless in testing)
        if self.storage_backend == "database":
            if not self.db_connection_string:
                if not self.testing:
                    errors.append(
                        "`storage_backend` is 'database' but no `db_connection_string` provided. "
                        "Provide a connection string or set storage_backend='file'.",
                    )

        if errors:
            error_msg = "\n".join(f"- {err}" for err in errors)
            error_summary = f"Required fields validation failed:\n{error_msg}"
            raise ValueError(error_summary)

    def _validate_mutually_exclusive_options(self) -> None:
        """Validates mutually exclusive configuration options.

        Checks that:
            - testing and remote_dump should not both be enabled
            - add_opc4s requires add_icd10 to be True

        Raises:
            ValueError: If any mutually exclusive option validation fails.

        """
        errors = []

        # Validate testing and remote_dump are not both enabled
        if self.testing and self.remote_dump:
            errors.append(
                "Cannot enable both `testing` and `remote_dump`. "
                "Testing mode uses dummy data generators and does not support remote dumping.",
            )

        # Validate add_opc4s requires add_icd10
        if self.add_opc4s and not self.add_icd10:
            errors.append(
                "`add_opc4s` requires `add_icd10` to be True. "
                "OPC4S codes can only be appended when ICD-10 codes are included.",
            )

        if errors:
            error_msg = "\n".join(f"- {err}" for err in errors)
            error_summary = (
                f"Mutually exclusive options validation failed:\n{error_msg}"
            )
            raise ValueError(error_summary)


def update_global_start_date(self: T_config, start_date: datetime) -> T_config:
    """Updates the global start date if the provided start_date is later.

    This logic only applies when looking forward (lookback=False).

    Args:
    ----
        self: The configuration object instance.
        start_date: The new start date to compare against the global start date.

    Returns:
    -------
        The configuration object instance.

    """
    # This function is now defined outside the class but operates on an instance.
    # It's kept for compatibility but would be better as a private method.
    # The logic has been simplified and made more robust.
    if self.lookback:
        return self

    try:
        if self.global_start_date and start_date > self.global_start_date:
            logger.warning(
                "Warning: Updating global start date because the provided "
                "start_date is later.",
            )
            self.global_start_year = str(start_date.year)
            self.global_start_month = str(start_date.month).zfill(2)
            self.global_start_day = str(start_date.day).zfill(2)
            # Also update the datetime object to maintain consistency
            self.global_start_date = start_date
    except (ValueError, TypeError):
        logger.warning(
            "Warning: Invalid global date attributes in config. Cannot update.",
        )

    return self


def validate_and_fix_global_dates(config: T_config) -> T_config:
    """Ensures global start date is before the global end date.

    If the start date is after the end date, it swaps them to ensure
    compatibility with Elasticsearch range queries and warns the user.

    Args:
    ----
        config: The configuration object instance.

    Returns:
    -------
        The modified configuration object.

    """
    try:
        global_start = datetime(
            int(config.global_start_year),
            int(config.global_start_month),
            int(config.global_start_day),
        )
        global_end = datetime(
            int(config.global_end_year),
            int(config.global_end_month),
            int(config.global_end_day),
        )

        if global_start > global_end:
            logger.warning(
                f"Warning: Global start date ({global_start.date()}) is after "
                f"global end date ({global_end.date()}).",
            )
            logger.warning("Swapping dates to ensure Elasticsearch compatibility...")

            # Swap the date attributes
            (
                config.global_start_year,
                config.global_start_month,
                config.global_start_day,
                config.global_end_year,
                config.global_end_month,
                config.global_end_day,
            ) = (
                config.global_end_year,
                config.global_end_month,
                config.global_end_day,
                config.global_start_year,
                config.global_start_month,
                config.global_start_day,
            )
            # Also swap the datetime objects if they exist
            if hasattr(config, "global_start_date") and hasattr(
                config,
                "global_end_date",
            ):
                config.global_start_date, config.global_end_date = (
                    config.global_end_date,
                    config.global_start_date,
                )

    except (ValueError, TypeError) as e:
        logger.warning(
            f"Warning: Could not validate global dates due to invalid values: {e}",
        )

    return config
