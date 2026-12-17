import ast
import json
import logging
import os
import re
import warnings
from pathlib import Path
from typing import Any  # Keep typing imports together

import numpy as np
import pandas as pd
import psutil
from sqlalchemy import inspect, text
from sqlalchemy.schema import CreateSchema
from tqdm import tqdm

from pat2vec.util.elasticsearch_index_mapping import resolve_index_name

# Moved from pat2vec.util.post_processing_build_methods to break circular import
logger = logging.getLogger(__name__)  # Ensure logger is defined at module level

# Import MAPPINGS and EMPTY_ANNOT_COLS for schema information when creating empty tables
try:
    from .migrate_to_db import MAPPINGS
    from .post_processing_annotations import EMPTY_ANNOT_COLS
except ImportError:
    MAPPINGS = []
    EMPTY_ANNOT_COLS = []

_warned_missing_tables: set[str] = set()
_table_column_cache: dict[tuple[str, str | None], list[str]] = {}


def get_ram_usage():
    """Returns current RAM usage in GB.

    Examples
    --------
    >>> ram_gb = get_ram_usage()
    >>> print(f"RAM usage: {ram_gb:.2f} GB")
    RAM usage: 1.25 GB

    """
    return psutil.Process(os.getpid()).memory_info().rss / (1024**3)


HELPER_FUNCTIONS_VERSION = "2.5-validation-refactor"  # Logging cleanup


def sanitize_for_path(text: str) -> str:
    r"""Sanitizes a string to be safe for use in a file/directory path.

    Replaces invalid characters (\\/*?:"<>|()\\s) with underscores.

    Args:
    ----
        text: The string to sanitize.

    Returns:
    -------
        A sanitized string safe for file paths.

    Examples:
    --------
        >>> sanitize_for_path("patient data (2023)")
        'patient_data_2023'
        >>> sanitize_for_path("test/file:name*")
        'test_file_name_'

    """
    # Replace invalid characters with an underscore
    return re.sub(r'[\\/*?:"<>|()\s]', "_", text)


def normalize_datetime_column(series: pd.Series) -> pd.Series:
    """Convert timezone-aware datetimes to UTC-naive strings for SQLite compatibility.

    Args:
    ----
        series: A pandas Series that may contain timezone-aware datetime objects or strings.

    Returns:
    -------
        A pandas Series with timezone-aware values converted to naive UTC strings.
        Empty strings are returned for NaN/None/NaT values.

    """

    def normalize_value(val):
        is_na = pd.isna(val)
        if hasattr(is_na, "__iter__") and not isinstance(is_na, str):
            is_na = is_na.any() if len(is_na) > 0 else False
        if is_na or val is None or val is pd.NaT:
            return ""
        try:
            dt = pd.to_datetime(val, utc=True)
            return str(dt.tz_convert(None).replace(tzinfo=None))
        except Exception:
            pass
        return str(val)

    return series.apply(normalize_value)


def get_expected_columns_for_table(table_name: str, schema: str) -> list[str]:
    """Returns the expected columns for a given table based on MAPPINGS.

    This helper function looks up table definitions in the MAPPINGS list
    to determine what columns should exist even when the initial batch is empty.

    Args:
    ----
        table_name: The table name without schema prefix (e.g., 'raw_drugs')
        schema: The schema name ('raw_data' or 'annotations')

    Returns:
    -------
        A list of column names that should be in the table, including the ID column
        and any index columns. Returns ['client_idcode'] if not found.

    Examples:
    --------
        >>> get_expected_columns_for_table('raw_drugs', 'raw_data')
        ['client_idcode', 'drug_name', 'dose', 'order_timestamp']

    """
    for mapping in MAPPINGS:
        # mapping format: (dir_attr, schema, table, id_col, index_columns, filter_val)
        if len(mapping) >= 5:
            _, m_schema, m_table, m_id_col, m_index_cols = mapping[:5]
            if m_schema == schema and m_table == table_name:
                # Start with ID column
                columns = [m_id_col] if m_id_col else []
                # Add index columns (they represent expected data columns)
                if m_index_cols:
                    for col in m_index_cols:
                        if col not in columns:
                            columns.append(col)
                return columns

    # Fallback: default to client_idcode at minimum
    return ["client_idcode"]


def extract_nhs_numbers(input_string: str) -> list[str]:
    """Extracts all occurrences of "NHS" followed by a 10-digit number.

    The function searches for the pattern "NHS" followed by a 10-digit number,
    which may contain spaces. It then cleans the extracted numbers by removing
    any spaces.

    Args:
    ----
        input_string: The string to search for NHS numbers.

    Returns:
    -------
        A list of all extracted 10-digit NHS numbers as strings.

    Examples:
    --------
        >>> extract_nhs_numbers("NHS 123 456 7890")
        ['1234567890']
        >>> extract_nhs_numbers("NHS 123 456 7890 and NHS 098 765 4321")
        ['1234567890', '0987654321']

    """
    # Find all occurrences of "NHS" followed by a 10-digit number
    matches = re.findall(r"NHS\s*(\d{3}\s*\d{3}\s*\d{4})", input_string)
    # Remove spaces from each extracted number
    return [re.sub(r"\s+", "", number) for number in matches]


def get_search_client_idcode_list_from_nhs_number_list(
    nhs_numbers: list[str],
    pat2vec_obj: Any,
) -> list[str]:
    """Retrieves a unique list of hospital IDs from a list of NHS numbers.

    This function uses a `pat2vec_obj` to perform a cohort search against an
    index (e.g., 'pims_apps*') to find the corresponding 'HospitalID' for each
    'PatNHSNo' in the provided list.

    Args:
    ----
        nhs_numbers: A list of NHS numbers to search for.
        pat2vec_obj: An object with a `cohort_searcher_with_terms_and_search`
            method for querying the data source.

    Returns:
    -------
        A unique list of hospital IDs found for the given NHS numbers.

    Examples:
    --------
        >>> nhs_numbers = ["1234567890", "0987654321"]
        >>> hospital_ids = get_search_client_idcode_list_from_nhs_number_list(
        ...     nhs_numbers, pat2vec_obj
        ... )
        ['HOSP_001', 'HOSP_002']

    """
    # Perform cohort search
    df = pat2vec_obj.cohort_searcher_with_terms_and_search(
        index_name=resolve_index_name("get_appointments", fallback="pims_apps*"),
        fields_list=["PatNHSNo", "HospitalID"],
        term_name="PatNHSNo",
        entered_list=nhs_numbers,
        search_string="*",
    )

    # Extract unique hospital IDs
    unique_hospital_ids = list(df["HospitalID"].unique())

    # Check for missing hospital IDs
    missing_ids = df[df["HospitalID"].isna() | (df["HospitalID"] == "")][
        "PatNHSNo"
    ].tolist()
    if missing_ids:
        warnings.warn(
            f"The following NHS numbers do not have associated Hospital IDs: {missing_ids}",
            stacklevel=2,
        )

    return unique_hospital_ids


def ensure_index(
    connection: Any,
    table_name: str,
    schema_name: str | None,
    column_name: str,
    engine_name: str,
) -> None:
    """Ensures a database index exists for a given column.

    Args:
    ----
        connection: Database connection object.
        table_name: Name of the table to index.
        schema_name: Schema name (None for SQLite).
        column_name: Column to create index on.
        engine_name: Database engine name ('sqlite' or 'postgresql').

    Examples:
    --------
        >>> ensure_index(connection, 'patients', 'raw_data', 'patient_id', 'postgresql')

    """
    try:
        idx_name = f"idx_{table_name}_{column_name}"

        if engine_name == "sqlite":
            # SQLite flattening logic matching other functions
            target_table = f"{schema_name}_{table_name}" if schema_name else table_name
            sql = f'CREATE INDEX IF NOT EXISTS "{idx_name}" ON "{target_table}" ("{column_name}")'
        else:
            # Standard SQL with schema support
            if schema_name:
                target_table = f'"{schema_name}"."{table_name}"'
            else:
                target_table = f'"{table_name}"'
            sql = f'CREATE INDEX IF NOT EXISTS "{idx_name}" ON {target_table} ("{column_name}")'

        connection.execute(text(sql))
    except Exception as e:
        logger.warning(f"Could not create index {idx_name} on {table_name}: {e}")


def clear_patient_features(patient_id: str, config_obj: Any) -> None:
    """Deletes all features for a specific patient from the database.

    Args:
    ----
        patient_id: The unique identifier for the patient.
        config_obj: Configuration object with storage backend settings.

    Examples:
    --------
        >>> config = ConfigSchema(proj_name="test_project")
        >>> clear_patient_features("PAT_123", config)

    """
    if config_obj.storage_backend != "database":
        return

    try:
        engine = config_obj.db_engine
        if not engine:
            return

        table_name = "features"
        schema_name = "features"
        id_column = config_obj.patient_id_column_name

        with engine.begin() as connection:
            if engine.name == "sqlite":
                target_table = f"{schema_name}_{table_name}"
                del_query = text(
                    f'DELETE FROM "{target_table}" WHERE "{id_column}" = :pat_id',
                )
                if inspect(connection).has_table(target_table):
                    connection.execute(del_query, {"pat_id": patient_id})
            # Postgres/others
            elif inspect(connection).has_table(table_name, schema=schema_name):
                del_query = text(
                    f'DELETE FROM "{schema_name}"."{table_name}" WHERE "{id_column}" = :pat_id',
                )
                connection.execute(del_query, {"pat_id": patient_id})
    except Exception as e:
        logger.error(f"Failed to clear features for patient {patient_id}: {e}")


def try_parse_list_string(val: Any) -> Any:
    r"""Handles stringified list types like \"['procedure']\" or actual Python lists.

    Args:
    ----
        val: Value that may be a stringified list or actual list.

    Returns:
    -------
        The first element of the list as a string, or original value if not a list.

    Examples:
    --------
        >>> try_parse_list_string("['procedure']")
        'procedure'
        >>> try_parse_list_string(['procedure'])
        'procedure'
        >>> try_parse_list_string('not_a_list')
        'not_a_list'

    """
    if isinstance(val, list):
        return str(val[0]) if len(val) > 0 else "Unknown"

    if isinstance(val, str) and val.startswith("[") and val.endswith("]"):
        try:
            parsed = ast.literal_eval(val)
            if isinstance(parsed, list) and len(parsed) > 0:
                return str(parsed[0])
            return str(parsed)
        except (ValueError, SyntaxError):
            return val.strip("[]'\" ")
    return val


def save_patient_features(
    features_df: pd.DataFrame,
    patient_id: str,
    config_obj: Any,
    overwrite: bool = True,
) -> None:
    """Saves the feature vector(s) for a single patient to the configured backend.

    If `storage_backend` is 'database', it appends/overwrites the features in a
    'features' table within a 'features' schema.

    If `storage_backend` is 'file', it saves the features to a CSV file in the
    `current_pat_lines_path` directory, preserving the original behavior.

    Args:
    ----
        features_df: The DataFrame containing one or more feature vectors for the patient.
        patient_id: The unique identifier for the patient.
        config_obj: The configuration object containing backend settings and paths.
        overwrite: If True, delete existing features for the patient before saving. Defaults to True.

    Raises:
    ------
        ValueError: If an unknown `storage_backend` is specified.
        Exception: Propagates exceptions from database operations.

    Examples:
    --------
        >>> import pandas as pd
        >>> df = pd.DataFrame({'age': [65], 'bmi': [24.5]})
        >>> config = ConfigSchema(proj_name="test_project", storage_backend="file")
        >>> save_patient_features(df, "PAT_123", config)

    """
    if features_df.empty:
        logger.debug(f"features_df is empty for patient {patient_id}, skipping save.")
        return

    if config_obj.storage_backend == "database":
        try:
            engine = config_obj.db_engine
            if not engine:
                msg = "Database engine not initialized in config_obj."
                raise ValueError(msg)

            # For SQLite, check permissions BEFORE attempting writes
            if engine.name == "sqlite":
                db_path = getattr(config_obj, "db_connection_string", "")
                if db_path.startswith("sqlite:///") and not db_path.startswith(
                    "sqlite:///:memory:",
                ):
                    db_file = db_path.replace("sqlite:///", "")
                    try:
                        db_dir = os.path.dirname(db_file)
                        if db_dir and not os.access(db_dir, os.W_OK):
                            logger.warning(
                                f"Database directory {db_dir} is not writable. "
                                "Skipping feature saving to avoid readonly errors.",
                            )
                            return
                        if os.path.exists(db_file) and not os.access(db_file, os.W_OK):
                            logger.warning(
                                f"Database file {db_file} exists but isn't writable. "
                                "Skipping feature saving to avoid readonly errors.",
                            )
                            return
                    except (PermissionError, OSError) as perm_err:
                        logger.warning(
                            f"Cannot access database location {db_path}: {perm_err}. "
                            "Skipping feature saving.",
                        )
                        return

            table_name = "features"
            schema_name = "features"
            id_column = config_obj.patient_id_column_name

            # Ensure the patient ID column exists in the DataFrame
            if id_column not in features_df.columns:
                features_df[id_column] = patient_id

            # For database storage with many features, pack features into JSON to avoid SQLite column limits
            # JSON packing is used when: SQLite or when column count exceeds threshold (e.g., 500)
            use_json_packing = engine.name == "sqlite" or len(features_df.columns) > 500

            with engine.begin() as connection:
                # Handle SQLite differences
                if engine.name == "sqlite":
                    target_table = f"{schema_name}_{table_name}"
                    target_schema = None
                    del_query_str = (
                        f'DELETE FROM "{target_table}" WHERE "{id_column}" = :pat_id'
                    )
                else:
                    target_table = table_name
                    target_schema = schema_name
                    del_query_str = f'DELETE FROM "{schema_name}"."{table_name}" WHERE "{id_column}" = :pat_id'

                # Ensure the schema exists
                if engine.name != "sqlite" and not connection.dialect.has_schema(
                    connection,
                    schema_name,
                ):
                    connection.execute(CreateSchema(schema_name))

                inspector = inspect(connection)

                # Check if table exists before trying to delete
                if overwrite:
                    if inspector.has_table(target_table, schema=target_schema):
                        del_query = text(del_query_str)
                        connection.execute(del_query, {"pat_id": patient_id})

                # Skip schema evolution for JSON packing mode (all features go into single column)
                if use_json_packing:
                    logger.info(
                        f"Using JSON packing mode to avoid column limit issues ({len(features_df.columns)} columns)",
                    )
                else:
                    # Check for missing columns and update schema
                    inspector = inspect(connection)
                    if inspector.has_table(target_table, schema=target_schema):
                        existing_cols = {
                            c["name"]
                            for c in inspector.get_columns(
                                target_table,
                                schema=target_schema,
                            )
                        }
                        missing_cols = [
                            c for c in features_df.columns if c not in existing_cols
                        ]

                        if missing_cols:
                            logger.info(
                                f"Schema evolution: Adding {len(missing_cols)} new columns to table '{target_table}'",
                            )
                            for col in missing_cols:
                                dtype = features_df[col].dtype
                                if pd.api.types.is_integer_dtype(dtype):
                                    sql_type = "INTEGER"
                                elif pd.api.types.is_float_dtype(dtype):
                                    sql_type = "FLOAT"
                                else:
                                    sql_type = "TEXT"

                                # Quote identifiers to handle special characters in column names
                                col_clean = col.replace('"', '""')
                                quoted_col = f'"{col_clean}"'
                                if engine.name == "sqlite":
                                    table_ref = f'"{target_table}"'
                                else:
                                    table_ref = (
                                        f'"{target_schema}"."{target_table}"'
                                        if target_schema
                                        else f'"{target_table}"'
                                    )

                                try:
                                    connection.execute(
                                        text(
                                            f"ALTER TABLE {table_ref} ADD COLUMN {quoted_col} {sql_type}",
                                        ),
                                    )
                                except Exception as e:
                                    logger.error(
                                        f"Failed to add column {col} to table: {e}",
                                    )
                                    raise

                if use_json_packing:
                    # Pack all features (except patient ID) into a JSON column
                    id_col = config_obj.patient_id_column_name
                    feature_cols = [c for c in features_df.columns if c != id_col]

                    # Custom JSON encoder to handle Timestamps and other non-serializable types
                    class FeatureJSONEncoder(json.JSONEncoder):
                        def default(self, obj):
                            if isinstance(obj, pd.Timestamp):
                                return obj.isoformat()
                            if hasattr(obj, "isoformat"):
                                return obj.isoformat()
                            return super().default(obj)

                    packed_features = []
                    for _, row in features_df.iterrows():
                        # Create a dictionary of feature_name: value for all feature columns
                        feature_dict = {col: row[col] for col in feature_cols}
                        packed_row = {
                            id_col: row[id_col],
                            "features_json": json.dumps(
                                feature_dict,
                                cls=FeatureJSONEncoder,
                            ),
                        }
                        packed_features.append(packed_row)

                    features_df_packed = pd.DataFrame(packed_features)

                    logger.info(
                        f"Packing {len(features_df.columns)} features into JSON for patient {patient_id}",
                    )

                    # Ensure the table exists with the correct schema (just ID + JSON column)
                    if not inspector.has_table(target_table, schema=target_schema):
                        create_sql = text(
                            f'CREATE TABLE IF NOT EXISTS "{target_table}" '
                            f'("{id_col}" TEXT, "features_json" TEXT)',
                        )
                        connection.execute(create_sql)

                    # Delete existing rows for this patient(s) before inserting new ones
                    if overwrite and not features_df_packed.empty:
                        id_values = list(features_df_packed[id_col].unique())
                        placeholders = ", ".join(
                            [f":id_{i}" for i in range(len(id_values))],
                        )
                        delete_query = text(
                            f'DELETE FROM "{target_table}" WHERE "{id_col}" IN ({placeholders})',
                        )
                        connection.execute(
                            delete_query,
                            {f"id_{i}": v for i, v in enumerate(id_values)},
                        )

                    # Save packed features (append mode)
                    if not features_df_packed.empty:
                        features_df_packed.to_sql(
                            name=target_table,
                            con=connection,
                            schema=target_schema,
                            if_exists="append",
                            index=False,
                        )
                else:
                    logger.info(
                        f"Inserting {len(features_df)} rows for patient {patient_id} into {target_table} (cols: {len(features_df.columns)})",
                    )
                    # Append the new features
                    features_df.to_sql(
                        name=target_table,
                        con=connection,
                        schema=target_schema,
                        if_exists="append",
                        index=False,
                    )

                # Ensure index on ID column for performance
                ensure_index(
                    connection,
                    table_name,
                    schema_name,
                    id_column,
                    engine.name,
                )
        except Exception as e:
            logger.error(
                f"Failed to save features for patient {patient_id} to database: {e}",
            )
            raise

    elif config_obj.storage_backend == "file":
        output_dir = os.path.join(config_obj.current_pat_lines_path, str(patient_id))
        os.makedirs(output_dir, exist_ok=True)
        output_file = os.path.join(output_dir, f"{patient_id}.csv")
        if overwrite:
            pass  # pandas to_csv with mode='a' and header control handles overwriting

        features_df.to_csv(
            output_file,
            index=False,
            mode="a",
            header=not os.path.exists(output_file),
        )
        logger.debug(f"Saved features for patient {patient_id} to {output_file}")
    else:
        msg = f"Unknown storage_backend: {config_obj.storage_backend}"
        raise ValueError(msg)


def save_raw_patient_batch(
    df: pd.DataFrame,
    patient_id: str,
    table_name: str,
    config_obj: Any,
    id_column: str = "client_idcode",
    anonymize_before_save: bool = False,
    model_path: str | Path | None = None,
) -> None:
    """Saves a raw data batch for a patient to the database.

    Args:
    ----
        df: The DataFrame containing the raw data.
        patient_id: The patient identifier.
        table_name: The target table name (without schema prefix).
        config_obj: The configuration object.
        id_column: The column name for the patient ID in this table.
        anonymize_before_save: If True, anonymize documents before saving to DB.
        model_path: Path to DeIdModel pack for anonymization. Required if anonymize_before_save=True.

    Raises:
    ------
        RuntimeError: If database save fails.

    Examples:
    --------
        >>> import pandas as pd
        >>> df = pd.DataFrame({'patient_id': ['PAT_001'], 'drug_name': ['aspirin']})
        >>> config = ConfigSchema(proj_name="test_project")
        >>> save_raw_patient_batch(df, "PAT_001", "raw_drugs", config)

    """
    if config_obj.verbosity >= 6:
        logger.debug(f"Saving raw batch for {patient_id}, table: {table_name}")
    if config_obj.storage_backend != "database":
        return

    try:
        engine = config_obj.db_engine
        if not engine:
            return

        # For SQLite, check permissions BEFORE attempting writes
        if engine.name == "sqlite":
            db_path = getattr(config_obj, "db_connection_string", "")
            if db_path.startswith("sqlite:///") and not db_path.startswith(
                "sqlite:///:memory:",
            ):
                db_file = db_path.replace("sqlite:///", "")
                # Skip DB backend entirely if we can't access the file/directory
                import os

                try:
                    db_dir = os.path.dirname(db_file)
                    if db_dir and not os.access(db_dir, os.W_OK):
                        logger.warning(
                            f"Database directory {db_dir} is not writable. "
                            "Skipping database operations to avoid readonly errors.",
                        )
                        return
                    if os.path.exists(db_file) and not os.access(db_file, os.W_OK):
                        logger.warning(
                            f"Database file {db_file} exists but isn't writable. "
                            "Skipping database operations to avoid readonly errors.",
                        )
                        return
                except (PermissionError, OSError) as perm_err:
                    logger.warning(
                        f"Cannot access database location {db_path}: {perm_err}. "
                        "Skipping database operations.",
                    )
                    return

        schema_name = "raw_data"

        # Ensure ID column is present
        if id_column not in df.columns:
            df[id_column] = patient_id

        with engine.begin() as connection:
            if engine.name == "sqlite":
                target_table = f"{schema_name}_{table_name}"
                target_schema = None
                del_query = text(
                    f'DELETE FROM "{target_table}" WHERE "{id_column}" = :pat_id',
                )
            else:
                target_table = table_name
                target_schema = schema_name
                del_query = text(
                    f'DELETE FROM "{schema_name}"."{table_name}" WHERE "{id_column}" = :pat_id',
                )

                if not connection.dialect.has_schema(connection, schema_name):
                    connection.execute(CreateSchema(schema_name))

            inspector = inspect(connection)
            if inspector.has_table(target_table, schema=target_schema):
                try:
                    connection.execute(del_query, {"pat_id": patient_id})
                except Exception as e:
                    logger.debug(
                        f"Failed to delete existing records for {patient_id} from {target_table}: {e}",
                    )
            else:
                logger.info(f"  Creating new table: {target_table}")

            # Drop Elasticsearch/MongoDB metadata columns and duplicate time-related fields
            cols_to_drop = ["_id", "_index", "_score", "search_term", "index"]
            for col in cols_to_drop:
                if col in df.columns:
                    df = df.drop(columns=col)

            # Handle duplicate time columns - rename document_*Time columns to updatetime
            if "document_UpdatedWhen" in df.columns:
                df = df.rename(columns={"document_UpdatedWhen": "updatetime"})
            if "document_CreatedWhen" in df.columns:
                df = df.rename(columns={"document_CreatedWhen": "updatetime"})

            # Handle epic_clinical_notes_appointments specific column renaming
            if table_name == "raw_epic_clinical_notes_appointments":
                if "document_Name" in df.columns:
                    df = df.rename(columns={"document_Name": "document_description"})
                if "id" in df.columns:
                    df = df.rename(columns={"id": "document_guid"})
            # Remove any remaining duplicate updatetime columns by index
            # pop(0) removes the FIRST element, keeping the latter (UpdatedWhen)
            updatetime_idx = [
                i for i, col in enumerate(df.columns) if col == "updatetime"
            ]
            while len(updatetime_idx) > 1:
                drop_idx = updatetime_idx.pop(0)
                df = df.iloc[:, [i for i in range(len(df.columns)) if i != drop_idx]]

            # Anonymize documents before saving to database (if model_path and anonymize_before_save=True)
            if model_path and anonymize_before_save:
                try:
                    from .anonymise_raw_docs import anonymize_dataframe_for_raw_table

                    logger.info(f"Anonymizing documents for table {table_name}")
                    columns_before_anon = list(df.columns)
                    body_analysed_nan_before = (
                        df["body_analysed"].isna().sum()
                        if "body_analysed" in df.columns
                        else 0
                    )
                    logger.debug(
                        f"save_raw_patient_batch - Columns BEFORE anonymization: {columns_before_anon}",
                    )
                    logger.debug(
                        f"save_raw_patient_batch - body_analysed NaN count BEFORE anonymization: {body_analysed_nan_before}",
                    )
                    df = anonymize_dataframe_for_raw_table(
                        df=df,
                        table_name=table_name,
                        model_path=model_path,
                        redact=True,
                        suffix="_anonymized",
                        inplace=False,
                    )
                    body_analysed_nan_after = (
                        df["body_analysed"].isna().sum()
                        if "body_analysed" in df.columns
                        else 0
                    )
                    logger.debug(
                        f"save_raw_patient_batch - body_analysed NaN count AFTER anonymization (before processing originals): {body_analysed_nan_after}",
                    )
                except Exception as anon_error:
                    logger.error(
                        f"Failed to anonymize documents for table {table_name}: {anon_error}",
                    )
                else:
                    # Merge anonymized content into original column and drop _anonymized variants only
                    from .anonymise_raw_docs import get_text_columns_for_table

                    logger.info(
                        f"Columns BEFORE merging: {list(df.columns)}",
                    )
                    text_columns = get_text_columns_for_table(table_name)
                    logger.debug(
                        f"text_columns for table {table_name}: {text_columns}",
                    )

                    if text_columns:
                        # For each text column, copy _anonymized content back to original
                        for col in text_columns:
                            anon_col = f"{col}_anonymized"
                            if col in df.columns and anon_col in df.columns:
                                logger.info(f"Merging {anon_col} → {col}")
                                # Copy anonymized values back to original column
                                for idx in df.index:
                                    val = df.loc[idx, anon_col]
                                    if pd.notna(val):
                                        df.loc[idx, col] = val

                        # Drop all text columns (both originals and anonymized)
                        cols_to_drop = [
                            col for col in df.columns if col.endswith("_anonymized")
                        ]
                        logger.info(f"Dropping columns: {cols_to_drop}")
                        if cols_to_drop:
                            df = df.drop(columns=cols_to_drop)
                            logger.info(
                                f"Columns AFTER dropping: {list(df.columns)}",
                            )

                    body_analysed_nan_after = (
                        df["body_analysed"].isna().sum()
                        if "body_analysed" in df.columns
                        else 0
                    )
                    logger.debug(
                        f"body_analysed NaN count AFTER processing: {body_analysed_nan_after}",
                    )

            # Normalize timezone-aware datetime strings to UTC-naive for SQLite compatibility
            # Apply to all object columns; normalize_value returns original string if not a datetime
            datetime_columns = [col for col in df.columns if df[col].dtype == "object"]
            for col in datetime_columns:
                try:
                    df[col] = normalize_datetime_column(df[col])
                    logger.debug(
                        f"Normalized column '{col}' for SQLite compatibility",
                    )
                except Exception as e:
                    logger.debug(
                        f"Could not normalize column '{col}': {e}",
                    )

            # Convert any list/dict/tuple columns to JSON strings for database compatibility
            for col in df.columns:
                if df[col].apply(lambda x: isinstance(x, (list, dict, tuple))).any():
                    df[col] = df[col].apply(
                        lambda x: (
                            json.dumps(x) if isinstance(x, (list, dict, tuple)) else x
                        ),
                    )

            # Convert NaN/None/NaT values to SQLite-compatible defaults
            for col in df.columns:
                # For datetime columns, convert to string or empty string if NaT
                if "datetime" in str(df[col].dtype) or "timer" in str(df[col].dtype):
                    df[col] = df[col].apply(
                        lambda x: "" if pd.isna(x) or x is pd.NaT else str(x),
                    )
                # For numeric columns (int/float dtype), replace NaN with 0
                elif df[col].dtype.name.startswith(("int", "float")):
                    df[col] = df[col].fillna(0)
                # For object columns, replace None/NaN with empty string (or keep as NULL if all are None)
                elif df[col].dtype == "object":
                    sample_values = df[col].dropna()
                    has_non_null_values = len(sample_values) > 0
                    if not has_non_null_values:
                        # All values are None - keep as NULL for proper NaN handling in SQLite
                        pass
                    else:
                        # For object columns with actual data, replace None/NaN with empty string
                        df[col] = df[col].apply(
                            lambda x: "" if pd.isna(x) or x is None else x,
                        )
            # Create table if it doesn't exist (even with empty DataFrame to ensure schema)
            if not inspector.has_table(target_table, schema=target_schema):
                # Use an empty DataFrame with expected columns to create the table
                # This ensures all columns are created without adding any rows
                # Check for truly empty DataFrame (no rows AND no columns) vs DataFrame with columns but no data
                if df.empty and len(df.columns) == 0:
                    # Truly empty - use minimum columns from MAPPINGS as fallback
                    expected_cols = get_expected_columns_for_table(
                        table_name,
                        schema_name,
                    )
                    if id_column not in expected_cols:
                        expected_cols.insert(0, id_column)
                    create_df = pd.DataFrame({col: [] for col in expected_cols})
                else:
                    # DataFrame has columns (possibly no data) - use those columns to ensure table schema matches ES fields
                    create_df = df.iloc[:0].copy()
                    logger.debug(
                        f"Creating table {target_table} with columns: {list(create_df.columns)}",
                    )
                create_df.to_sql(
                    name=target_table,
                    con=connection,
                    schema=target_schema,
                    if_exists="append",
                    index=False,
                )

            # Schema evolution: for existing tables, check if new columns exist in incoming data
            existing_cols = [
                c["name"]
                for c in inspector.get_columns(target_table, schema=target_schema)
            ]
            new_cols = [col for col in df.columns if col not in existing_cols]
            if new_cols:
                logger.debug(
                    f"Table {target_table} needs schema evolution. Adding columns: {new_cols}",
                )
                for col in new_cols:
                    # Determine column type based on first non-null value or default to TEXT
                    sample_values = df[col].dropna()
                    if len(sample_values) > 0:
                        sample_val = sample_values.iloc[0]
                        if isinstance(sample_val, (int, np.integer)):
                            col_type = "INTEGER"
                        elif isinstance(sample_val, (float, np.floating)):
                            col_type = "REAL"
                        else:
                            col_type = "TEXT"
                    else:
                        col_type = "TEXT"

                    try:
                        connection.execute(
                            text(
                                f'ALTER TABLE "{target_table}" ADD COLUMN "{col}" {col_type}',
                            ),
                        )
                        logger.debug(f"Added column '{col}' to table {target_table}")
                    except Exception as alter_error:
                        logger.warning(
                            f"Could not add column '{col}' to table {target_table}: {alter_error}",
                        )

            # Save actual data if not empty
            if not df.empty:
                logger.info(f"Saving {len(df)} rows to table {target_table}")
                df.to_sql(
                    name=target_table,
                    con=connection,
                    schema=target_schema,
                    if_exists="append",
                    index=False,
                )

                # Ensure index on ID column
                ensure_index(
                    connection,
                    table_name,
                    schema_name,
                    id_column,
                    engine.name,
                )
    except Exception as e:
        err_msg = f"Failed to save raw batch {table_name} for {patient_id}"
        logger.critical(f"{err_msg}: {e}")
        raise RuntimeError(err_msg) from e


def save_annotations_to_db(
    df: pd.DataFrame,
    patient_id: str,
    table_name: str,
    config_obj: Any,
    id_column: str = "client_idcode",
) -> None:
    """Saves an annotation batch for a patient to the database.

    Args:
    ----
        df: The DataFrame containing the annotations.
        patient_id: The patient identifier.
        table_name: The target table name (without schema prefix).
        config_obj: The configuration object.
        id_column: The column name for the patient ID in this table.

    Examples:
    --------
        >>> import pandas as pd
        >>> df = pd.DataFrame({'client_idcode': ['PAT_001'], 'mention': ['diabetes']})
        >>> config = ConfigSchema(proj_name="test_project")
        >>> save_annotations_to_db(df, "PAT_001", "annotations_mrc", config)

    """
    if config_obj.storage_backend != "database":
        return

    try:
        engine = config_obj.db_engine
        if not engine:
            return

        # For SQLite, check permissions BEFORE attempting writes
        if engine.name == "sqlite":
            db_path = getattr(config_obj, "db_connection_string", "")
            if db_path.startswith("sqlite:///") and not db_path.startswith(
                "sqlite:///:memory:",
            ):
                db_file = db_path.replace("sqlite:///", "")
                import os

                try:
                    db_dir = os.path.dirname(db_file)
                    if db_dir and not os.access(db_dir, os.W_OK):
                        logger.warning(
                            f"Database directory {db_dir} is not writable. "
                            "Skipping annotation database operations to avoid readonly errors.",
                        )
                        return
                    if os.path.exists(db_file) and not os.access(db_file, os.W_OK):
                        logger.warning(
                            f"Database file {db_file} exists but isn't writable. "
                            "Skipping annotation database operations to avoid readonly errors.",
                        )
                        return
                except (PermissionError, OSError) as perm_err:
                    logger.warning(
                        f"Cannot access database location {db_path}: {perm_err}. "
                        "Skipping annotation database operations.",
                    )
                    return

        schema_name = "annotations"

        # Ensure ID column is present
        if id_column not in df.columns:
            df[id_column] = patient_id

        anonymize_before_save = (
            False  # Default: no anonymization if processing attribute is missing
        )
        model_path = None

        processing = getattr(
            config_obj,
            "processing",
            None,
        )

        if processing is not None:
            anonymize_before_save = getattr(
                processing,
                "anonymize_before_save",
                True,
            )
            model_path = getattr(processing, "anonymization_model_path", None)

        # Note: Annotation tables (ann_*) contain text that was already anonymized
        # before MedCAT processing. We do NOT re-anonymize them to avoid redundant work.
        if anonymize_before_save and model_path and not table_name.startswith("ann_"):
            try:
                from .anonymise_raw_docs import anonymize_dataframe_for_raw_table

                logger.info(f"Anonymizing annotations for table {table_name}")
                df = anonymize_dataframe_for_raw_table(
                    df=df,
                    table_name=table_name,
                    model_path=model_path,
                    redact=True,
                    suffix="_anonymized",
                    inplace=False,
                )
            except Exception as anon_error:
                logger.error(
                    f"Failed to anonymize annotations for table {table_name}: {anon_error}",
                )
            else:
                # Drop original text columns, keeping only the anonymized versions
                from .anonymise_raw_docs import get_text_columns_for_table

                text_columns = get_text_columns_for_table(table_name)
                if text_columns:
                    cols_to_drop = [
                        col
                        for col in df.columns
                        if col in text_columns and not col.endswith("_anonymized")
                    ]
                    if cols_to_drop:
                        logger.debug(
                            f"Dropping original annotation text columns after anonymization: {cols_to_drop}",
                        )
                        df = df.drop(columns=cols_to_drop)

        with engine.begin() as connection:
            if engine.name == "sqlite":
                target_table = f"{schema_name}_{table_name}"
                target_schema = None
                del_query = text(
                    f'DELETE FROM "{target_table}" WHERE "{id_column}" = :pat_id',
                )
            else:
                target_table = table_name
                target_schema = schema_name
                del_query = text(
                    f'DELETE FROM "{schema_name}"."{table_name}" WHERE "{id_column}" = :pat_id',
                )

                if not connection.dialect.has_schema(connection, schema_name):
                    connection.execute(CreateSchema(schema_name))

            inspector = inspect(connection)

            # Validate schema for existing annotation tables and drop if incomplete
            table_is_valid = True
            if inspector.has_table(target_table, schema=target_schema):
                if schema_name == "annotations":
                    # For annotation tables, check if table has all expected columns from df
                    existing_cols = [
                        c["name"]
                        for c in inspector.get_columns(
                            target_table,
                            schema=target_schema,
                        )
                    ]
                    required_cols = set(EMPTY_ANNOT_COLS)
                    existing_col_set = set(existing_cols)
                    missing_cols = required_cols - existing_col_set
                    # Also check if df has extra columns that aren't in the table
                    # (like custom time columns such as observationdocument_recordeddtm, basicobs_entered)
                    df_cols = set(df.columns)
                    table_has_all_df_cols = df_cols.issubset(
                        existing_col_set | required_cols,
                    )
                    if missing_cols or not table_has_all_df_cols:
                        logger.debug(
                            f"Annotation table '{target_table}' schema mismatch. "
                            f"Missing: {missing_cols}, Table has all df columns: {table_has_all_df_cols}",
                        )
                        table_is_valid = False

                if not table_is_valid:
                    # Drop table and recreate with correct schema
                    connection.execute(text(f'DROP TABLE IF EXISTS "{target_table}"'))
                    # Refresh inspector: the cached state still reports the dropped table
                    inspector = inspect(connection)

            # Only delete existing data if we have actual data to insert (not an empty DataFrame used for schema setup)
            # This prevents overwriting real annotations that were just saved by get_pat_batch_* functions
            if inspector.has_table(target_table, schema=target_schema) and not df.empty:
                connection.execute(del_query, {"pat_id": patient_id})

            # Normalize timezone-aware datetime strings to UTC-naive for SQLite compatibility
            # Apply to all object columns; normalize_value returns original string if not a datetime
            datetime_columns = [col for col in df.columns if df[col].dtype == "object"]
            for col in datetime_columns:
                try:
                    df[col] = normalize_datetime_column(df[col])
                    logger.debug(
                        f"Normalized column '{col}' for SQLite compatibility",
                    )
                except Exception as e:
                    logger.debug(
                        f"Could not normalize column '{col}': {e}",
                    )

            # Convert any list/dict/tuple columns to JSON strings for database compatibility
            for col in df.columns:
                if df[col].apply(lambda x: isinstance(x, (list, dict, tuple))).any():
                    df[col] = df[col].apply(
                        lambda x: (
                            json.dumps(x) if isinstance(x, (list, dict, tuple)) else x
                        ),
                    )

            # Convert NaN/None/NaT values to SQLite-compatible defaults
            for col in df.columns:
                # For datetime columns, convert to string or empty string if NaT
                if "datetime" in str(df[col].dtype) or "timer" in str(df[col].dtype):
                    df[col] = df[col].apply(
                        lambda x: "" if pd.isna(x) or x is pd.NaT else str(x),
                    )
                # For numeric columns (int/float dtype), replace NaN with 0
                elif df[col].dtype.name.startswith(("int", "float")):
                    df[col] = df[col].fillna(0)
                # For object columns, replace None/NaN with empty string (or keep as NULL if all are None)
                elif df[col].dtype == "object":
                    sample_values = df[col].dropna()
                    has_non_null_values = len(sample_values) > 0
                    if not has_non_null_values:
                        # All values are None - keep as NULL for proper NaN handling in SQLite
                        pass
                    else:
                        # For object columns with actual data, replace None/NaN with empty string
                        df[col] = df[col].apply(
                            lambda x: "" if pd.isna(x) or x is None else x,
                        )
            # Create table if it doesn't exist (even with empty DataFrame to ensure schema)
            if not inspector.has_table(target_table, schema=target_schema):
                # Use an empty DataFrame with expected columns to create the table
                # This ensures all columns are created without adding any rows
                # Check for truly empty DataFrame (no rows AND no columns) vs DataFrame with columns but no data
                if df.empty and len(df.columns) == 0:
                    # Truly empty - use minimum columns from MAPPINGS as fallback
                    expected_cols = get_expected_columns_for_table(
                        table_name,
                        schema_name,
                    )
                    if id_column not in expected_cols:
                        expected_cols.insert(0, id_column)
                    create_df = pd.DataFrame({col: [] for col in expected_cols})
                else:
                    # DataFrame has columns (possibly no data) - use those columns
                    create_df = df.iloc[:0].copy()

                # For annotation tables, ensure core annotation columns are always present
                if schema_name == "annotations":
                    # Add any missing standard annotation columns from EMPTY_ANNOT_COLS
                    for col in EMPTY_ANNOT_COLS:
                        if col not in create_df.columns:
                            create_df[col] = pd.NA

                create_df.to_sql(
                    name=target_table,
                    con=connection,
                    schema=target_schema,
                    if_exists="append",
                    index=False,
                )

            # Save actual data if not empty
            if not df.empty:
                df.to_sql(
                    name=target_table,
                    con=connection,
                    schema=target_schema,
                    if_exists="append",
                    index=False,
                )

                # Ensure index on ID column
                ensure_index(
                    connection,
                    table_name,
                    schema_name,
                    id_column,
                    engine.name,
                )
    except Exception as e:
        logger.error(
            f"Failed to save annotation batch {table_name} for {patient_id}: {e}",
        )
        raise


def get_all_features(config_obj: Any) -> pd.DataFrame:
    """Retrieves all patient features from the configured backend.

    If storage_backend is 'database', it reads the entire 'features' table.

    If storage_backend is 'file', it reads and concatenates all individual
    patient CSV files from the `current_pat_lines_path` directory.

    Args:
    ----
        config_obj: Configuration object with storage backend settings.

    Returns:
    -------
        DataFrame containing all patient features, or empty DataFrame on error.

    Examples:
    --------
        >>> config = ConfigSchema(proj_name="test_project", storage_backend="file")
        >>> df = get_all_features(config)
        >>> print(f"Loaded {len(df)} patients with features")

    """
    logger.info(f"get_all_features called with backend: {config_obj.storage_backend}")
    if config_obj.storage_backend == "database":
        try:
            engine = config_obj.db_engine
            if not engine:
                logger.error("Database engine not initialized in config_obj.")
                return pd.DataFrame()

            table_name = "features"
            schema_name = "features"

            # Determine actual table name for inspection/reading
            if engine.name == "sqlite":
                target_table = f"{schema_name}_{table_name}"
                target_schema = None
            else:
                target_table = table_name
                target_schema = schema_name

            with engine.connect() as connection:
                inspector = inspect(connection)
                if not inspector.has_table(target_table, schema=target_schema):
                    warn_key = f"features.{target_table}"
                    if warn_key not in _warned_missing_tables:
                        logger.warning(
                            f"Table '{target_table}' not found in database. Returning empty DataFrame.",
                        )
                        _warned_missing_tables.add(warn_key)
                    return pd.DataFrame()

                df = pd.read_sql_table(target_table, connection, schema=target_schema)

                # Check for packed JSON features and unpack if present
                if "features_json" in df.columns:
                    logger.debug("Unpacking 'features_json' column...")
                    json_mask = df["features_json"].notna()
                    if json_mask.any():
                        unpacked = pd.json_normalize(
                            df.loc[json_mask, "features_json"]
                            .apply(json.loads)
                            .tolist(),
                        )
                        unpacked.index = df.loc[json_mask].index
                        df = df.drop(columns=["features_json"]).combine_first(unpacked)

                logger.debug(
                    f"Loaded DataFrame from DB table {target_table}. Shape: {df.shape}",
                )
                return df
        except Exception as e:
            logger.error(f"Error in get_all_features reading from database: {e}")
            return pd.DataFrame()

    elif config_obj.storage_backend == "file":
        path = Path(config_obj.current_pat_lines_path)
        all_files = [str(f) for f in path.iterdir() if f.suffix == ".csv"]
        if not all_files:
            return pd.DataFrame()
        df_from_each_file = (
            pd.read_csv(f) for f in tqdm(all_files, desc="Loading feature files")
        )
        return pd.concat(df_from_each_file, ignore_index=True)

    msg = f"Unknown storage_backend: {config_obj.storage_backend}"
    raise ValueError(msg)


def get_df_from_db(
    config_obj: Any,
    schema: str,
    table: str,
    patient_ids: list[str] | None = None,
    patient_id_column: str = "client_idcode",
    columns: list[str] | None = None,
    warn_on_missing: bool = True,
) -> pd.DataFrame:
    """Generic helper to retrieve a DataFrame from the database backend.

    This function handles database connections, dialect-specific table naming
    (e.g., for SQLite), and filtering by a list of patient IDs.

    Args:
    ----
        config_obj: The configuration object.
        schema: The database schema name (e.g., 'raw_data').
        table: The database table name (e.g., 'raw_drugs').
        patient_ids: An optional list of patient IDs to filter the DataFrame.
        patient_id_column: The name of the patient ID column.
        columns: An optional list of columns to select.
        warn_on_missing: When True (default) log a warning if the table does not exist; when False log at debug level instead (used for DB cache probes where a missing table is expected on first run).

    Returns:
    -------
        A pandas DataFrame with the requested data, or an empty DataFrame on error.

    Examples:
    --------
        >>> config = ConfigSchema(proj_name="test_project")
        >>> df = get_df_from_db(config, 'raw_data', 'raw_drugs', patient_ids=['PAT_001'])
        >>> print(f"Found {len(df)} drug records")

    """
    _validate_sql_identifier(schema, "schema name")
    _validate_sql_identifier(table, "table name")

    try:
        engine = config_obj.db_engine
        if not engine:
            logger.error("Database engine not initialized in config_obj.")
            return pd.DataFrame()

        with engine.connect() as connection:
            # Determine actual table name for inspection/reading
            if engine.name == "sqlite":
                target_table = f"{schema}_{table}"
                target_schema = None
            else:
                target_table = table
                target_schema = schema

            inspector = inspect(connection)

            # Cache table column info to avoid repeated inspections
            cache_key = (target_table, target_schema)
            if cache_key not in _table_column_cache:
                if not inspector.has_table(target_table, schema=target_schema):
                    error_msg = f"Table '{target_table}' not found in database."
                    warn_key = f"{schema}.{table}"
                    if warn_on_missing:
                        if warn_key not in _warned_missing_tables:
                            logger.warning(f"{error_msg} Returning empty DataFrame.")
                            _warned_missing_tables.add(warn_key)
                    else:
                        logger.debug(f"{error_msg} Returning empty DataFrame.")
                    return pd.DataFrame()

                table_columns = [
                    c["name"]
                    for c in inspector.get_columns(target_table, schema=target_schema)
                ]
                _table_column_cache[cache_key] = table_columns
            else:
                table_columns = _table_column_cache[cache_key]

            if columns is not None:
                available_columns = [c for c in columns if c in table_columns]
                missing_columns = [c for c in columns if c not in table_columns]
                if (
                    missing_columns
                    and logger.isEnabledFor(logging.DEBUG)
                    and config_obj.verbosity > 5
                ):
                    logger.debug(
                        f"Columns {missing_columns} not found. Available: {len(table_columns)} cols",
                    )
                columns_to_use = available_columns or None
            else:
                columns_to_use = None

            chunk_size = 500
            all_data = []

            if patient_ids is None:
                query_str = f"SELECT {', '.join(columns_to_use) if columns_to_use else '*'} FROM {target_table}"
                return pd.read_sql(text(query_str), connection, params={})

            if len(patient_ids) == 0:
                return pd.DataFrame()

            logger.info(
                f"Loading {len(patient_ids)} patients in chunks of {chunk_size}...",
            )

            for i in tqdm(
                range(0, len(patient_ids), chunk_size),
                desc="Database loading",
            ):
                chunk = patient_ids[i : i + chunk_size]

                query_str_chunk = f"SELECT {', '.join(columns_to_use) if columns_to_use else '*'} FROM {target_table}"

                placeholders = ", ".join([f":id_{j}" for j in range(len(chunk))])
                query_str_chunk += f' WHERE "{patient_id_column}" IN ({placeholders})'
                params = {f"id_{j}": pid for j, pid in enumerate(chunk)}

                df_chunk = pd.read_sql(text(query_str_chunk), connection, params=params)

                # Unpack JSON features for the features table
                if schema == "features" and "features_json" in df_chunk.columns:
                    json_mask = df_chunk["features_json"].notna()
                    if json_mask.any():
                        unpacked = pd.json_normalize(
                            df_chunk.loc[json_mask, "features_json"]
                            .apply(json.loads)
                            .tolist(),
                        )
                        unpacked.index = df_chunk.loc[json_mask].index
                        df_chunk = df_chunk.drop(
                            columns=["features_json"],
                        ).combine_first(unpacked)

                all_data.append(df_chunk)

            return (
                pd.concat(all_data, ignore_index=True) if all_data else pd.DataFrame()
            )

    except Exception as e:
        logger.error(
            f"Error in get_df_from_db reading from database for {schema}.{table}: {e}",
        )
        return pd.DataFrame()


def get_df_from_db_with_temporal_filter(
    config_obj: Any,
    schema: str,
    table: str,
    patient_ids: list[str] | None = None,
    time_column: str = "updatetime",
    start_date: Any | None = None,
    end_date: Any | None = None,
    patient_id_column: str = "client_idcode",
) -> pd.DataFrame:
    """Retrieves DataFrame from database with optional temporal filtering.

    Args:
    ----
        config_obj: Configuration object with database engine.
        schema: Database schema name.
        table: Table name.
        patient_ids: List of patient IDs to filter.
        time_column: Name of the datetime column to filter on.
        start_date: Start date for temporal filter (inclusive).
        end_date: End date for temporal filter (inclusive).
        patient_id_column: Name of the patient ID column.

    Returns:
    -------
        DataFrame with filtered data, or empty DataFrame on error.

    """
    _validate_sql_identifier(schema, "schema name")
    _validate_sql_identifier(table, "table name")

    try:
        engine = config_obj.db_engine
        if not engine:
            logger.error("Database engine not initialized in config_obj.")
            return pd.DataFrame()

        with engine.connect() as connection:
            # Chunking for SQLite parameter limits
            chunk_size = 500
            all_data = []

            if patient_ids is None or len(patient_ids) == 0:
                return pd.DataFrame()

            for i in range(0, len(patient_ids), chunk_size):
                chunk = patient_ids[i : i + chunk_size]

                # Build table reference based on dialect
                if engine.name == "sqlite":
                    full_table_name = f'"{schema}_{table}"'
                else:
                    full_table_name = f'"{schema}"."{table}"'

                # Build WHERE clause
                where_clauses = []
                params = {}

                # Patient ID filter
                patient_where = f'"{patient_id_column}" IN ({", ".join([f":p{i}" for i in range(len(chunk))])})'
                where_clauses.append(patient_where)
                params.update({f"p{i}": str(pid) for i, pid in enumerate(chunk)})

                # Temporal filter if dates provided
                if start_date is not None and end_date is not None:

                    def _format_datetime_for_sql(dt):
                        """Convert datetime to string suitable for SQL comparison.

                        For timezone-aware datetimes, extracts just the date portion.
                        For naive datetimes, uses the date part only.
                        Ensures proper handling of the full day by using date-only strings
                        which SQLite will compare as 'string <= date'.
                        """
                        if pd.isna(dt):
                            return None
                        # Convert to string representation
                        dt_str = str(dt)
                        # Extract just the date portion (YYYY-MM-DD)
                        # Handle both ISO format (2023-01-01T00:00:00+00:00) and space-separated formats
                        if "T" in dt_str:
                            # ISO format like '2023-01-01T00:00:00+00:00'
                            date_part = dt_str.split("T", maxsplit=1)[0]
                        elif " " in dt_str:
                            # Space-separated like '2023-01-01 00:00:00' or '2023-01-01 00:00:00+00:00'
                            parts = dt_str.split(" ")
                            date_part = parts[0]
                        else:
                            # Already just the date part
                            date_part = dt_str
                        return date_part

                    params["start_date"] = _format_datetime_for_sql(start_date)

                    # For end_date, we need to ensure it includes the entire day.
                    # The issue: '2023-01-01T00:00:00' <= '2023-01-01' is FALSE in SQLite
                    # because string comparison treats '2023-01-01...' > '2023-01-01'.
                    # The solution: use date + 1 day for end, and use < instead of <=
                    import datetime as dt

                    end_date_obj = pd.to_datetime(end_date)
                    if isinstance(end_date_obj, pd.Timestamp) and hasattr(
                        end_date_obj,
                        "date",
                    ):
                        end_date_only = end_date_obj.date()
                        # Add one day to include the entire end date
                        end_date_next = (
                            end_date_only + dt.timedelta(days=1)
                        ).isoformat()
                        params["end_date"] = (
                            end_date_next.split("T")[0]
                            if "T" in end_date_next
                            else end_date_next
                        )
                    else:
                        # Fallback to original behavior
                        params["end_date"] = _format_datetime_for_sql(end_date)

                    where_clauses.append(
                        f'"{time_column}" >= :start_date AND "{time_column}" < :end_date',
                    )

                where_clause = " WHERE " + " AND ".join(where_clauses)

                query_str = f"SELECT * FROM {full_table_name} {where_clause}"
                query = text(query_str)

                df_chunk = pd.read_sql(query, connection, params=params)

                # Unpack JSON features for the features table
                if schema == "features" and "features_json" in df_chunk.columns:
                    json_mask = df_chunk["features_json"].notna()
                    if json_mask.any():
                        unpacked = pd.json_normalize(
                            df_chunk.loc[json_mask, "features_json"]
                            .apply(json.loads)
                            .tolist(),
                        )
                        unpacked.index = df_chunk.loc[json_mask].index
                        df_chunk = df_chunk.drop(
                            columns=["features_json"],
                        ).combine_first(unpacked)

                all_data.append(df_chunk)

            return (
                pd.concat(all_data, ignore_index=True) if all_data else pd.DataFrame()
            )

    except Exception as e:
        logger.error(f"Error with temporal database filter for {table}: {e}")
        return pd.DataFrame()


def clear_table_column_cache() -> None:
    """Clear the table column inspection cache to free memory.

    Call this after completing batch operations to release cached metadata.
    """
    _table_column_cache.clear()


def _is_valid_sql_identifier(name: str) -> bool:
    """Validate that a string is a safe SQL identifier (no injection risk).

    Uses regex to ensure the name contains only alphanumeric characters,
    underscores, and dots (for schema.table format).

    Args:
        name: The identifier string to validate.

    Returns:
        True if the identifier is valid, False otherwise.

    """
    import re

    pattern = r"^[a-zA-Z_][a-zA-Z0-9_.]*$"
    return bool(re.match(pattern, name))


def _validate_sql_identifier(name: str, param_name: str) -> None:
    """Validate a SQL identifier or raise ValueError.

    Args:
        name: The identifier string to validate.
        param_name: Name of the parameter for error messages.

    Raises:
        ValueError: If the identifier is invalid.

    """
    if not _is_valid_sql_identifier(name):
        msg = (
            f"Invalid {param_name}: '{name}'. Must contain only alphanumeric "
            "characters, underscores, and dots (for schema.table format)."
        )
        raise ValueError(msg)
