import logging
import os
from collections.abc import Callable
from typing import Any

import pandas as pd
from IPython.display import display
from tqdm import tqdm

from pat2vec.util.elasticsearch_index_config import EPIC_ORDERS_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_epic_orders(
    cohort_searcher_with_terms_and_search: Any | None = None,
    patient_durable_keys: str | list[str] | None = None,
    id_field_name: str = "document_PatientDurableKey",
    time_field: str = "document_UpdatedWhen",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string: str | None = None,
    index_name: str | None = None,
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any | None = None,
    t: tqdm | None = None,
):
    """Searches for Epic orders data for patients within a date range.

    Uses a cohort searcher to query the Elasticsearch index for Epic orders.
    If `output_filename` is provided, the function will attempt to load
    existing data from disk or save the search results to disk.

    Args:
    ----
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Required for executing queries.
        patient_durable_keys (Optional[Union[str, List[str]]]): The patient durable key(s)
            for filtering orders. Required for specifying patients.
        id_field_name (str): The field name to filter on for patient keys.
            Defaults to "document_PatientDurableKey".
        time_field (str): The timestamp field for filtering orders.
            Defaults to "document_UpdatedWhen".
        fields_override (Optional[List[str]]): A list of fields to override the
            default `EPIC_ORDERS_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "epic_orders".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None (no caching).
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path
            and proj_name. Defaults to None.
        t: Optional tqdm progress bar instance for updating progress during search.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the raw Epic orders data.

    Raises:
    ------
        ValueError: When `cohort_searcher_with_terms_and_search` or `patient_durable_keys`
            is None, or when date components are invalid.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_epic_orders",
            fallback="epic_orders",
        )

    now = pd.Timestamp.now(tz="UTC").normalize()

    if end_year is None and end_month is None and end_day is None:
        end_year, end_month, end_day = now.year, now.month, now.day
    else:
        if end_year is None or end_month is None or end_day is None:
            msg = (
                "end_year, end_month, and end_day must all be None or all be provided."
            )
            raise ValueError(msg)

    start_year, start_month, start_day, end_yr, end_mon, end_dy = validate_input_dates(
        int(start_year),
        int(start_month),
        int(start_day),
        int(end_year),
        int(end_month),
        int(end_day),
    )

    search_string = build_search_string(
        time_field=time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
    )

    fields_to_use = EPIC_ORDERS_FIELDS
    if fields_override:
        fields_to_use = fields_override

    if (
        output_filename
        and config_obj
        and hasattr(config_obj, "root_path")
        and hasattr(config_obj, "proj_name")
    ):
        output_filename = os.path.join(
            config_obj.root_path,
            config_obj.proj_name,
            output_filename,
        )

    if output_filename and os.path.exists(output_filename) and not overwrite:
        logger.debug("Loading existing epic orders data from %s", output_filename)
        return pd.read_csv(output_filename)

    results = execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=patient_durable_keys,
        time_field=time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=id_field_name,
    )

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if patient_durable_keys is None:
        msg = "patient_durable_keys cannot be None."
        raise ValueError(msg)

    column_mapping = {
        "document_CreatedWhen": "updatetime",
        "document_UpdatedWhen": "updatetime",
    }

    for old_col, new_col in column_mapping.items():
        if old_col in results.columns:
            results = results.rename(columns={old_col: f"{new_col}_temp"})

    duplicate_cols = [col for col in results.columns if "updatetime_temp" in col]
    if len(duplicate_cols) > 1:
        results = results.drop(columns=list(duplicate_cols[1:]))

    return results.rename(
        columns={duplicate_cols[0]: "updatetime"} if duplicate_cols else {},
    )


def get_epic_orders(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    t: tqdm | None = None,
):
    """Retrieves Epic orders features for a patient within a date range.

    This function retrieves Epic orders data, either from a pre-loaded
    batch DataFrame or by querying the database, and then processes it to create
    one-hot encoded binary features based on order class and order status.

    Args:
    ----
        current_pat_client_id_code: The client ID code of the patient.
        target_date_range (Tuple): A tuple representing the target date range as
            (start_year, start_month, end_year, end_month).
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object. Required for processing settings.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Used when not in batch mode.
        t: Optional progress bar instance for updating status during processing.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing Epic orders features for the specified patient.
            Binary columns are created for each unique order class and status.
            If no data is found, a DataFrame with only the 'client_idcode' is returned.

    Raises:
    ------
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    getattr(config_obj, "verbosity", 0)
    getattr(config_obj, "start_time", None)

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    id_field_name = "document_PatientDurableKey"

    time_field_es = getattr(
        config_obj,
        "epic_orders_time_field",
        "document_UpdatedWhen",
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if batch_mode:
        # When data comes from database, timestamp columns are renamed to updatetime
        # For direct DataFrame input (e.g., tests), rename ES-style timestamp columns
        df_for_filter = pat_batch.copy()
        if "document_CreatedWhen" in df_for_filter.columns:
            df_for_filter = df_for_filter.rename(
                columns={"document_CreatedWhen": "updatetime"},
            )
        elif "document_UpdatedWhen" in df_for_filter.columns:
            df_for_filter = df_for_filter.rename(
                columns={"document_UpdatedWhen": "updatetime"},
            )

        current_pat_raw = filter_dataframe_by_timestamp(
            df_for_filter,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            "updatetime",
        )
    else:
        # For ES search, use the configured time field
        current_pat_raw = search_epic_orders(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            patient_durable_keys=current_pat_client_id_code,
            id_field_name=id_field_name,
            time_field=time_field_es,
            output_filename=None,
            config_obj=config_obj,
            t=t,
        )

    # Standardize identifier column for pat2vec joining
    if id_field_name in current_pat_raw.columns:
        current_pat_raw = current_pat_raw.rename(
            columns={id_field_name: "client_idcode"},
        )

    features = pd.DataFrame(
        data=[current_pat_client_id_code],
        columns=["client_idcode"],
    )

    # Add required column for datetime to preserve empty frame structure
    if "updatetime" not in current_pat_raw.columns:
        current_pat_raw["updatetime"] = pd.NaT

    if len(current_pat_raw) == 0:
        return features

    updatetime_field = (
        "document_UpdatedWhen"
        if "document_UpdatedWhen" in current_pat_raw.columns
        else "updatetime"
    )

    if "datetime" in current_pat_raw.columns:
        del current_pat_raw["datetime"]

    current_pat_raw["datetime"] = pd.to_datetime(
        current_pat_raw[updatetime_field],
        errors="coerce",
        utc=True,
        format="mixed",
    )

    # Extract binary features based on document_OrderClass
    if "document_OrderClass" in current_pat_raw.columns:
        unique_order_classes = (
            current_pat_raw["document_OrderClass"]
            .dropna()
            .astype(str)
            .unique()
            .tolist()
        )
        for oc_val in unique_order_classes:
            sanitized_oc = "".join(c if c.isalnum() else "_" for c in oc_val)
            features[f"epic_order_class_{sanitized_oc}"] = 1

    # Extract binary features based on document_OrderStatus
    if "document_OrderStatus" in current_pat_raw.columns:
        unique_order_statuses = (
            current_pat_raw["document_OrderStatus"]
            .dropna()
            .astype(str)
            .unique()
            .tolist()
        )
        for os_val in unique_order_statuses:
            sanitized_os = "".join(c if c.isalnum() else "_" for c in os_val)
            features[f"epic_order_status_{sanitized_os}"] = 1

    if config_obj.verbosity >= 6:
        display(features)

    return features
