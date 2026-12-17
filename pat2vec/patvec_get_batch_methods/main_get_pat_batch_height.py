import logging
import os
from typing import Any

_logger = logging.getLogger(__name__)

import pandas as pd
from sqlalchemy import inspect, text

from pat2vec.util.elasticsearch_index_config import BMI_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.helper_functions import get_df_from_db
from pat2vec.util.methods_get import exist_check

HEIGHT_DB_TABLE = "raw_height"
HEIGHT_SCHEMA_NAME = "raw_data"


def _validate_config(config_obj: Any) -> None:
    if config_obj is None:
        msg = "Invalid configuration. config_obj is None"
        raise ValueError(msg)

    required_attributes = [
        "global_start_year",
        "global_start_month",
        "global_start_day",
        "global_end_year",
        "global_end_month",
        "global_end_day",
        "storage_backend",
        "overwrite_stored_pat_observations",
        "store_pat_batch_observations",
        "pre_height_batch_path",
        "client_idcode_term_name",
    ]
    missing_attributes = [
        attr for attr in required_attributes if not hasattr(config_obj, attr)
    ]
    if missing_attributes:
        msg = f"Invalid configuration. Missing attributes: {missing_attributes}"
        raise ValueError(msg)


def _validate_config_and_engine(config_obj: Any) -> None:
    """Validate config and db_engine in database mode."""
    _validate_config(config_obj)

    if config_obj.storage_backend == "database":
        if not hasattr(config_obj, "db_engine"):
            msg = "Invalid configuration. Missing attribute: db_engine"
            raise ValueError(msg)
        if config_obj.db_engine is None:
            msg = "Invalid configuration. db_engine cannot be None in database mode"
            raise ValueError(msg)


def _build_date_range_string(config_obj: Any) -> str:
    """Build Elasticsearch date range string from config."""
    global_start_year = str(config_obj.global_start_year).zfill(4)
    global_start_month = str(config_obj.global_start_month).zfill(2)
    global_end_year = str(config_obj.global_end_year).zfill(4)
    global_end_month = str(config_obj.global_end_month).zfill(2)
    global_start_day = str(config_obj.global_start_day).zfill(2)
    global_end_day = str(config_obj.global_end_day).zfill(2)

    return (
        f"observationdocument_recordeddtm:[{global_start_year}-{global_start_month}-"
        f"{global_start_day} TO {global_end_year}-{global_end_month}-{global_end_day}]"
    )


def _get_csv_path(config_obj: Any, patient_id: str) -> str:
    """Get CSV cache path for a patient."""
    return os.path.join(
        config_obj.pre_height_batch_path,
        str(patient_id) + ".csv",
    )


def _fetch_height(
    patient_id: str,
    config_obj: Any,
    searcher: Any,
) -> pd.DataFrame:
    """Fetch height observations from Elasticsearch."""
    return searcher(
        index_name=resolve_index_name(
            "get_current_pat_height",
            fallback="observations",
        ),
        fields_list=BMI_FIELDS,
        term_name=config_obj.client_idcode_term_name,
        entered_list=[patient_id],
        search_string='obscatalogmasteritem_displayname:"OBS Height" AND '
        f"{_build_date_range_string(config_obj)}",
    )


def _get_db_table_and_schema(
    engine: Any,
) -> tuple[str, str | None]:
    """Get database table and schema name, handling SQLite flattening."""
    if engine.name == "sqlite":
        return HEIGHT_SCHEMA_NAME + "_" + HEIGHT_DB_TABLE, None
    return HEIGHT_DB_TABLE, HEIGHT_SCHEMA_NAME


def get_pat_batch_height(
    current_pat_client_id_code: str,
    config_obj: Any,
    cohort_searcher_with_terms_and_search: Any,
) -> pd.DataFrame:
    """Retrieves a batch of height-related observations for a patient.

    Args:
        current_pat_client_id_code: The patient's unique identifier.
        config_obj: The main configuration object.
        cohort_searcher_with_terms_and_search: The search function to use.

    Returns:
        A DataFrame containing the batch of height-related observations.

    Raises:
        ValueError: If configuration is invalid or missing required attributes.

    """
    _validate_config_and_engine(config_obj)

    if config_obj.storage_backend == "database":
        return _get_from_database(
            current_pat_client_id_code,
            config_obj,
            cohort_searcher_with_terms_and_search,
        )
    return _get_from_csv_cache(
        current_pat_client_id_code,
        config_obj,
        cohort_searcher_with_terms_and_search,
    )


def _get_from_database(
    patient_id: str,
    config_obj: Any,
    searcher: Any,
) -> pd.DataFrame:
    """Get height data from database cache or fetch and store."""
    if not config_obj.overwrite_stored_pat_observations:
        df = get_df_from_db(
            config_obj,
            HEIGHT_SCHEMA_NAME,
            HEIGHT_DB_TABLE,
            patient_ids=[patient_id],
            warn_on_missing=False,
        )
        if not df.empty:
            return df

    batch_target = _fetch_height(patient_id, config_obj, searcher)

    if (
        config_obj.store_pat_batch_observations
        or config_obj.overwrite_stored_pat_observations
    ):
        _save_to_database(
            config_obj,
            patient_id,
            batch_target,
        )

    return batch_target


def _save_to_database(config_obj: Any, patient_id: str, df: pd.DataFrame) -> None:
    """Save height data to database with proper delete handling."""
    engine = config_obj.db_engine

    with engine.begin() as connection:
        db_table, db_schema = _get_db_table_and_schema(engine)

        if config_obj.overwrite_stored_pat_observations:
            inspector = inspect(connection)
            table_exists = inspector.has_table(
                db_table,
                schema=db_schema,
            )

            # Extract the base table name for SQLite (schema_table -> table)
            base_db_table = (
                HEIGHT_DB_TABLE
                if engine.name == "sqlite"
                else f"{HEIGHT_SCHEMA_NAME}.{HEIGHT_DB_TABLE}"
            )

            if table_exists:
                connection.execute(
                    text(f"DELETE FROM {base_db_table} WHERE client_idcode = :pat_id"),
                    {"pat_id": patient_id},
                )

        # Only to_sql if df has data (to_sql creates the table if it doesn't exist)
        if not df.empty:
            df.to_sql(
                name=db_table,
                con=connection,
                schema=db_schema,
                if_exists="append",
                index=False,
            )


def _get_from_csv_cache(
    patient_id: str,
    config_obj: Any,
    searcher: Any,
) -> pd.DataFrame:
    """Get height data from CSV cache or fetch and store."""
    cache_path = _get_csv_path(config_obj, patient_id)

    if not config_obj.overwrite_stored_pat_observations and exist_check(
        cache_path,
        config_obj,
    ):
        return pd.read_csv(cache_path)

    batch_target = _fetch_height(patient_id, config_obj, searcher)

    if (
        config_obj.store_pat_batch_observations
        or config_obj.overwrite_stored_pat_observations
    ) and not batch_target.empty:
        os.makedirs(os.path.dirname(cache_path), exist_ok=True)
        batch_target.to_csv(cache_path, index=False)

    # Handle overwrite with empty result - delete stale CSV file
    if (
        config_obj.overwrite_stored_pat_observations
        and batch_target.empty
        and os.path.exists(cache_path)
    ):
        os.remove(cache_path)

    return batch_target
