import logging
import os

import pandas as pd
from IPython.display import display
from tqdm import tqdm

from pat2vec.util.elasticsearch_index_config import EPIC_ORDERS_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates

logger = logging.getLogger(__name__)


def search_epic_orders(
    cohort_searcher_with_terms_and_search=None,
    patient_durable_keys=None,
    id_field_name="document_PatientDurableKey",
    time_field="document_UpdatedWhen",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str = 2025,
    end_month: int | str = 12,
    end_day: int | str = 12,
    additional_custom_search_string=None,
    index_name: str = "epic_orders",
    output_filename: str | None = "epic_orders_results.csv",
    overwrite: bool = False,
    config_obj: object | None = None,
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
        end_year (Union[int, str]): End year for the search. Defaults to 2025.
        end_month (Union[int, str]): End month for the search. Defaults to 12.
        end_day (Union[int, str]): End day for the search. Defaults to 12.
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "epic_orders".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to "epic_orders_results.csv".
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

    start_time = config_obj.start_time

    update_pbar(
        current_pat_client_id_code="",
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching Epic orders data",
        t=t,
        config_obj=config_obj,
        skip_if_disabled=["epic_orders_annotations"],
    )

    if output_filename and os.path.exists(output_filename) and not overwrite:
        logger.debug(f"Loading existing epic orders data from {output_filename}")
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if patient_durable_keys is None:
        msg = "patient_durable_keys cannot be None."
        raise ValueError(msg)

    if isinstance(patient_durable_keys, str):
        patient_durable_keys = [patient_durable_keys]

    start_year, start_month, start_day, end_year, end_month, end_day = (
        validate_input_dates(
            start_year,
            start_month,
            start_day,
            end_year,
            end_month,
            end_day,
        )
    )

    search_string = f"{time_field}:[{start_year}-{start_month}-{start_day} TO {end_year}-{end_month}-{end_day}]"

    if additional_custom_search_string:
        search_string += f" {additional_custom_search_string}"

    fields_to_use = EPIC_ORDERS_FIELDS
    if fields_override:
        fields_to_use = fields_override

    results = cohort_searcher_with_terms_and_search(
        index_name=index_name,
        fields_list=fields_to_use,
        term_name=id_field_name,
        entered_list=patient_durable_keys,
        search_string=search_string,
    )

    if output_filename:
        if os.path.dirname(output_filename):
            os.makedirs(os.path.dirname(output_filename), exist_ok=True)
        logger.debug(f"Saving epic orders data to {output_filename}")
        results.to_csv(output_filename, index=False)

    column_mapping = {
        "document_CreatedWhen": "updatetime",
        "document_UpdatedWhen": "updatetime",
    }

    for old_col, new_col in column_mapping.items():
        if old_col in results.columns:
            results = results.rename(columns={old_col: new_col})

    return results


def get_epic_orders(
    current_pat_client_id_code,
    target_date_range,
    pat_batch,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
    t=None,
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

    batch_mode = config_obj.batch_mode
    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    id_field_name = "document_PatientDurableKey"

    # ES search time field; DB filtering uses updatetime (renamed from ES fields)
    time_field_es = getattr(
        config_obj,
        "epic_orders_time_field",
        "document_UpdatedWhen",
    )

    if pat_batch.empty and batch_mode:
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

    if len(current_pat_raw) == 0:
        return features

    # Extract binary features based on document_OrderClass
    if "document_OrderClass" in current_pat_raw.columns:
        unique_order_classes = current_pat_raw["document_OrderClass"].dropna().unique()
        for oc_val in unique_order_classes:
            sanitized_oc = "".join(c if c.isalnum() else "_" for c in oc_val)
            features[f"epic_order_class_{sanitized_oc}"] = 1

    # Extract binary features based on document_OrderStatus
    if "document_OrderStatus" in current_pat_raw.columns:
        unique_order_statuses = (
            current_pat_raw["document_OrderStatus"].dropna().unique()
        )
        for os_val in unique_order_statuses:
            sanitized_os = "".join(c if c.isalnum() else "_" for c in os_val)
            features[f"epic_order_status_{sanitized_os}"] = 1

    if config_obj.verbosity >= 6:
        display(features)

    return features
