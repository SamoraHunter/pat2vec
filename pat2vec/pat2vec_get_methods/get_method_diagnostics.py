import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_orders import search_epic_orders
from pat2vec.util.elasticsearch_index_config import DIAGNOSTICS_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_diagnostic_orders(
    cohort_searcher_with_terms_and_search: Callable | None = None,
    client_id_codes: str | list[str] | None = None,
    diagnostic_time_field: str = "order_createdwhen",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string: str | None = None,
    index_name: str = "order",
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Searches for diagnostic order data for patients within a date range.

    Uses a cohort searcher to find diagnostic orders.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        diagnostic_time_field (str): The timestamp field for filtering diagnostic
            orders. Defaults to 'order_createdwhen'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `DIAGNOSTICS_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "order".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None (no caching).
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the raw diagnostic order data.

    Raises:
        ValueError: If essential arguments are None.

    """
    now = pd.Timestamp.now(tz="UTC").normalize()

    if end_year is None and end_month is None and end_day is None:
        end_year, end_month, end_day = now.year, now.month, now.day
    else:
        if end_year is None or end_month is None or end_day is None:
            msg = (
                "end_year, end_month, and end_day must all be None or all be provided."
            )
            raise ValueError(msg)

    if isinstance(client_id_codes, str):
        client_id_codes = [client_id_codes]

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
        logger.debug("Loading existing diagnostics data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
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
        time_field=diagnostic_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term=None,
    )

    fields_to_use = DIAGNOSTICS_FIELDS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=diagnostic_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def get_current_pat_diagnostics(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    cohort_searcher_with_terms_and_search: Callable | None = None,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Retrieves diagnostic test features for a patient within a date range.

    This function fetches diagnostic order data, either from a pre-loaded batch
    or by searching. It then calculates time-based features for each type of
    diagnostic order found.

    Args:
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): A tuple containing
            ((start_year, start_month), (end_year, end_month)) for the date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        config_obj (Optional[Any]): Configuration object with settings like
            `batch_mode`, `diagnostic_time_field`, and `main_options`. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing diagnostic test features for the
            specified patient.

    Raises:
        ValueError: If config_obj is None or missing required attributes.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    diagnostic_time_field = getattr(
        config_obj,
        "diagnostic_time_field",
        "order_createdwhen",
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_diagnostics = pd.DataFrame()
        else:
            current_pat_diagnostics = filter_dataframe_by_timestamp(
                pat_batch,
                int(start_year),
                int(start_month),
                int(end_year),
                int(end_month),
                int(start_day),
                int(end_day),
                diagnostic_time_field,
            ).copy()
    else:
        current_pat_diagnostics = search_diagnostic_orders(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            diagnostic_time_field=diagnostic_time_field,
            start_year=int(start_year),
            start_month=int(start_month),
            start_day=int(start_day),
            end_year=int(end_year),
            end_month=int(end_month),
            end_day=int(end_day),
            output_filename=None,
            config_obj=config_obj,
        )

    if verbosity >= 1:
        logger.info(
            "After diagnostics load: %d rows for %s",
            len(current_pat_diagnostics),
            current_pat_client_id_code,
        )

    main_options = getattr(config_obj, "main_options", None) or {}
    if main_options.get("epic_orders", False):
        epic_order_data = search_epic_orders(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            patient_durable_keys=current_pat_client_id_code,
            id_field_name="document_PatientDurableKey",
            time_field="document_UpdatedWhen",
            fields_override=[
                "document_PatientDurableKey",
                "document_UpdatedWhen",
                "document_Name",
                "id",
            ],
            start_year=int(start_year),
            start_month=int(start_month),
            start_day=int(start_day),
            end_year=int(end_year),
            end_month=int(end_month),
            end_day=int(end_day),
            additional_custom_search_string='document_OrderClass:("Imaging" OR "Procedure" OR "Diagnostic")',
            index_name="epic_orders",
            output_filename=None,
            config_obj=config_obj,
        )

        if not epic_order_data.empty:
            epic_order_data = epic_order_data.rename(
                columns={
                    "document_PatientDurableKey": "client_idcode",
                    "document_UpdatedWhen": diagnostic_time_field,
                    "document_Name": "order_name",
                    "id": "order_guid",
                },
            )

            if current_pat_diagnostics.empty:
                current_pat_diagnostics = epic_order_data.copy()
            else:
                current_pat_diagnostics = pd.concat(
                    [current_pat_diagnostics, epic_order_data],
                    ignore_index=True,
                )

    required_columns = {
        "order_name": np.nan,
        diagnostic_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_diagnostics.columns:
            current_pat_diagnostics[col] = fill

    current_pat_diagnostics["datetime"] = pd.to_datetime(
        current_pat_diagnostics[diagnostic_time_field],
        errors="coerce",
        utc=True,
        format="mixed",
    )

    grouped_data = current_pat_diagnostics.groupby("order_name")

    if (
        grouped_data.ngroups == 0
        or not current_pat_diagnostics["order_name"].dropna().any()
    ):
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    reference_date = pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    for col_name, group_df in grouped_data:
        cleaned_df = group_df.dropna(subset=["datetime"]).copy()

        df_len = len(cleaned_df)

        if df_len >= 1:
            feature_dict[col_name + "_num-diagnostic-order"] = [df_len]

            sorted_df = cleaned_df.sort_values(by="datetime", kind="stable")
            latest_date_object = sorted_df.iloc[-1]["datetime"]
            delta_days_since_last = max(0, (reference_date - latest_date_object).days)
            feature_dict[col_name + "_days-since-last-diagnostic-order"] = [
                delta_days_since_last,
            ]

            if df_len >= 2:
                oldest_date_object = sorted_df.iloc[0]["datetime"]
                delta_between_first_last = (
                    latest_date_object - oldest_date_object
                ).days
                feature_dict[col_name + "_days-between-first-last-diagnostic"] = [
                    delta_between_first_last,
                ]

    return pd.DataFrame(feature_dict)
