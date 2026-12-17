"""
Medication/drug order extraction methods.

This module provides methods to extract and process medication drug orders from patient
records, including time-based features for tracking treatment history and patterns.

Key Functions:
    - search_drug_orders(): Search for medication orders within a date range
    - get_current_pat_drugs(): Retrieve and engineer drug order features for a patient
    - calculate_drug_features(): Engineered time-based features from extracted drug data
    - prepare_drug_datetime(): Prepare datetime information for drug orders

Notes:
    - Uses index: order (Epic orders system)
    - Supports Epic orders integration if enabled in configuration
    - Default time window starts from 1995, ends at current date if not specified

"""

import logging
import os
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_orders import search_epic_orders
from pat2vec.util.elasticsearch_index_config import DRUG_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)

COLUMNS_TO_DROP = [
    "_index",
    "_id",
    "_score",
    "order_guid",
    "order_name",
    "order_summaryline",
    "order_holdreasontext",
    "order_entered",
    "clientvisit_visitidcode",
    "order_performeddtm",
    "order_createdwhen",
    "datetime",
]


def calculate_drug_features(
    order_name_df_dict: dict[str, pd.DataFrame],
    order_name_list: list[str],
    drugs_arg_dict: dict,
    batch_mode: bool = False,
) -> dict:
    """Calculates drug features for each order type based on config flags.

    Computes time-based and count features for medication orders including
    the number of orders, days since the last order, and the time span between
    first and last orders. The features calculated depend on the flags provided
    in `drugs_arg_dict`.

    Args:
        order_name_df_dict (Dict[str, pd.DataFrame]): A dictionary mapping drug order names
            to their corresponding filtered DataFrames containing only that medication type.
        order_name_list (List[str]): A list of unique order names (medication types) to process.
        drugs_arg_dict (Dict): A dictionary of boolean flags indicating which features to calculate.
            Expected keys include '_num-drug-order', '_days-since-last-drug-order', and
            '_days-between-first-last-drug'.
        batch_mode (bool): Whether the function is running in batch mode. In batch mode, uses
            UTC timezone for date calculations. Defaults to False.

    Returns:
        Dict: A dictionary where keys are feature names (e.g., 'aspirin_num-drug-order')
            and values are the calculated feature values.

    """
    today = datetime.now(timezone.utc) if batch_mode else datetime.today()

    features: dict[str, Any] = {}

    for col_name in order_name_list:
        filtered_df = order_name_df_dict.get(col_name)
        if filtered_df is None or len(filtered_df) == 0:
            continue

        df_len = len(filtered_df)

        if df_len >= 1:
            if drugs_arg_dict.get("_num-drug-order"):
                features[f"{col_name}_num-drug-order"] = df_len

            if drugs_arg_dict.get("_days-since-last-drug-order"):
                try:
                    sorted_df = filtered_df.sort_values(by="datetime")
                    date_object = sorted_df.iloc[-1]["datetime"]
                    delta = today - date_object
                    features[f"{col_name}_days-since-last-drug-order"] = delta.days
                except Exception:
                    features[f"{col_name}_days-since-last-drug-order"] = pd.NA

        if df_len >= 2 and drugs_arg_dict.get("_days-between-first-last-drug"):
            try:
                sorted_df = filtered_df.sort_values(by="datetime")
                oldest_date_object = sorted_df.iloc[0]["datetime"]
                latest_date_object = sorted_df.iloc[-1]["datetime"]
                delta = (latest_date_object - oldest_date_object).days
                features[f"{col_name}_days-between-first-last-drug"] = delta
            except Exception:
                features[f"{col_name}_days-between-first-last-drug"] = pd.NA

    return features


COLUMNS_TO_DROP = [
    "_index",
    "_id",
    "_score",
    "order_guid",
    "order_name",
    "order_summaryline",
    "order_holdreasontext",
    "order_entered",
    "clientvisit_visitidcode",
    "order_performeddtm",
    "order_createdwhen",
    "datetime",
    "index",
]


def search_drug_orders(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    drug_time_field: str = "order_createdwhen",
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
    config_obj: object | None = None,
) -> pd.DataFrame:
    """Searches for drug/medication orders within a specified date range.

     Uses a cohort searcher function to query Elasticsearch and retrieve medication
     orders for the specified patient(s). The search filters by order type 'medication'
     and the specified time window defined by start_year, start_month, end_year,
     and end_month parameters. Optionally saves results to CSV or loads existing data.

    Args:
    ----
         cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
             cohort searching. Defaults to None.
         client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
             the patient(s). Defaults to None.
         drug_time_field (str): The timestamp field for filtering drug orders.
             Defaults to 'order_createdwhen'.
         fields_override (Optional[List[str]]): A list of fields to override the
             default `DRUG_FIELDS`. Defaults to None.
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
             load from or save to. Defaults to None.
         overwrite (bool): If True, perform the search even if `output_filename`
             exists. Defaults to False.
         config_obj (Optional[object]): Configuration object containing root_path.
             Defaults to None.

    Returns:
    -------
         pd.DataFrame: A DataFrame containing the raw drug order data with columns
             from DRUG_FIELDS (client_idcode, order_guid, order_name, order_summaryline,
             order_holdreasontext, order_entered, clientvisit_visitidcode,
             order_performeddtm, order_createdwhen).

    Raises:
    ------
         ValueError: If cohort_searcher_with_terms_and_search is None, client_id_codes is None,
             or drug_time_field is None. These parameters are required for searching.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_current_pat_drugs",
            fallback="order",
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
        logger.debug("Loading existing drugs data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)

    if isinstance(client_id_codes, str):
        client_id_codes = [client_id_codes]

    start_year, start_month, start_day, end_yr, end_mon, end_dy = validate_input_dates(
        int(start_year),
        int(start_month),
        int(start_day),
        int(end_year),
        int(end_month),
        int(end_day),
    )

    search_string = build_search_string(
        time_field=drug_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term=None,
    )

    fields_to_use = DRUG_FIELDS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=drug_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def get_current_pat_drugs(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    config_obj: object | None = None,
) -> pd.DataFrame:
    """Retrieves drug/medication features for a patient within a date range.

    This function fetches drug order data, either from a pre-loaded batch dataset
    or by performing an Elasticsearch search. It then calculates time-based and
    count features for each medication type based on configuration flags.
    Supports integration with Epic orders if enabled in the configuration.

    Args:
    ----
        current_pat_client_id_code (str): The unique client ID code of the patient
            for whom to retrieve drug data.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): A tuple containing
            ((start_year, start_month), (end_year, end_month)) for the date range.
        pat_batch (pd.DataFrame): A DataFrame containing pre-loaded patient data
            for batch processing mode. Ignored in non-batch mode.
        cohort_searcher_with_terms_and_search (Optional[Callable]): A function for
            performing Elasticsearch queries against the pat2vec data store. Required
            when not in batch mode and pat_batch is empty.
        config_obj (Optional[object]): Configuration object containing critical settings:
            - batch_mode: Whether to use batch processing
            - drug_time_field: The timestamp field name in drug data
            - feature_engineering_arg_dict: Flags for which features to calculate
            - main_options: Whether Epic orders integration is enabled
            - verbosity: Controls output logging level
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A single-row DataFrame containing drug order features for the
            specified patient, including client ID code and calculated feature columns.
            Returns an empty DataFrame with just client_idcode if no drugs are found.

    Raises:
    ------
        ValueError: If config_obj is None or missing required attributes (batch_mode,
            drug_time_field, feature_engineering_arg_dict).

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    drug_time_field = getattr(config_obj, "drug_time_field", "order_createdwhen")
    drugs_arg_dict = (
        getattr(config_obj, "feature_engineering_arg_dict", {}) or {}
    ).get("drugs", {})

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching drug orders",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["drugs"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_drugs = pd.DataFrame()
        else:
            current_pat_drugs = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                drug_time_field,
            ).copy()
    else:
        current_pat_drugs = search_drug_orders(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            drug_time_field=drug_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            output_filename=None,
            config_obj=config_obj,
        )

    if verbosity >= 1:
        logger.info(
            "After drugs load: %d rows for %s",
            len(current_pat_drugs),
            current_pat_client_id_code,
        )

    required_columns = {
        "order_name": np.nan,
        drug_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_drugs.columns:
            current_pat_drugs[col] = fill

    main_options = getattr(config_obj, "main_options", None) or {}
    if main_options.get("epic_orders", False):
        if cohort_searcher_with_terms_and_search is not None:
            if verbosity >= 1:
                logger.info("Fetching Epic Orders for drugs.")

            epic_order_data = search_epic_orders(
                cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
                patient_durable_keys=current_pat_client_id_code,
                id_field_name="document_PatientDurableKey",
                time_field="document_UpdatedWhen",
                fields_override=[
                    "document_PatientDurableKey",
                    "document_UpdatedWhen",
                    "document_Name",
                    "document_Content",
                    "document_OrderClass",
                    "id",
                ],
                start_year=start_year,
                start_month=start_month,
                start_day=start_day,
                end_year=end_year,
                end_month=end_month,
                end_day=end_day,
                additional_custom_search_string='document_OrderClass:("Medication")',
                index_name=resolve_index_name(
                    "get_epic_orders",
                    fallback="epic_orders",
                ),
                output_filename=None,
                config_obj=config_obj,
            )

            if not epic_order_data.empty:
                epic_order_data = epic_order_data.rename(
                    columns={
                        "document_PatientDurableKey": "client_idcode",
                        "document_UpdatedWhen": drug_time_field,
                        "document_Name": "order_name",
                        "document_Content": "order_summaryline",
                        "id": "order_guid",
                    },
                )

                for col in [
                    "order_entered",
                    "order_performeddtm",
                    "order_holdreasontext",
                    "clientvisit_visitidcode",
                ]:
                    if col not in epic_order_data.columns:
                        epic_order_data[col] = np.nan

                epic_order_data["order_typecode"] = "medication"

                if current_pat_drugs.empty:
                    current_pat_drugs = epic_order_data.copy()
                else:
                    current_pat_drugs = pd.concat(
                        [current_pat_drugs, epic_order_data],
                        ignore_index=True,
                    )
        elif verbosity >= 1:
            logger.info(
                "Epic Orders option enabled but cohort_searcher_with_terms_and_search is None, skipping Epic data fetch.",
            )

    if "order_name" in current_pat_drugs.columns:
        # order_name should be a string describing the medication (e.g., "Amoxicillin")
        # Don't convert to numeric - that breaks the data
        pass

    if drug_time_field in current_pat_drugs.columns:
        current_pat_drugs["datetime"] = pd.to_datetime(
            current_pat_drugs[drug_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    order_name_list = list(current_pat_drugs["order_name"].dropna().unique())

    if not order_name_list:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    reference_date = pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    grouped_data = current_pat_drugs.groupby("order_name")

    for col_name, group_df in grouped_data:
        cleaned_df = group_df.dropna(
            subset=["order_name", "datetime"],
        ).copy()

        df_len = len(cleaned_df)

        if df_len >= 1:
            if drugs_arg_dict.get("_num-drug-order"):
                feature_dict[f"{col_name}_num-drug-order"] = [df_len]

            if drugs_arg_dict.get("_days-since-last-drug-order"):
                try:
                    sorted_df = cleaned_df.sort_values(by="datetime", kind="stable")
                    latest_date_object = sorted_df.iloc[-1]["datetime"]
                    delta_days_since_last = max(
                        0,
                        (reference_date - latest_date_object).days,
                    )
                    feature_dict[f"{col_name}_days-since-last-drug-order"] = [
                        delta_days_since_last,
                    ]
                except Exception:
                    feature_dict[f"{col_name}_days-since-last-drug-order"] = [pd.NA]

        if df_len >= 2 and drugs_arg_dict.get("_days-between-first-last-drug"):
            try:
                sorted_df = cleaned_df.sort_values(by="datetime", kind="stable")
                oldest_date_object = sorted_df.iloc[0]["datetime"]
                latest_date_object = sorted_df.iloc[-1]["datetime"]
                delta_days = (latest_date_object - oldest_date_object).days
                feature_dict[f"{col_name}_days-between-first-last-drug"] = [delta_days]
            except Exception:
                feature_dict[f"{col_name}_days-between-first-last-drug"] = [pd.NA]

    result_df = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(result_df)
        except ImportError:
            pass

    return result_df


def prepare_drug_datetime(drug_data: pd.DataFrame) -> pd.DataFrame:
    """Prepares datetime information for drug orders.

    Converts the order record dates to a standard datetime format in UTC timezone.

    Args:
        drug_data (pd.DataFrame): The raw drug order data from Elasticsearch.

    Returns:
        pd.DataFrame: The drug data with a standardized 'datetime' column.

    """
    drug_data = drug_data.copy()

    if "order_createdwhen" in drug_data.columns:
        drug_data["datetime"] = pd.to_datetime(
            drug_data["order_createdwhen"],
            errors="coerce",
            utc=True,
        )

    return drug_data


def create_drug_features_dataframe(
    current_pat_client_id_code: str,
    drug_features: dict,
    original_data: pd.DataFrame,
) -> pd.DataFrame:
    """Creates the final drug features DataFrame.

    Combines the patient's ID with the calculated drug features into a
    single-row DataFrame.

    Args:
        current_pat_client_id_code (str): The patient's client ID.
        drug_features (Dict): The dictionary of calculated features.
        original_data (pd.DataFrame): The original drug data, used for reference.

    Returns:
        pd.DataFrame: A single-row DataFrame containing the final features.

    """
    base_df = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if len(original_data) > 0:
        sample_row = original_data.iloc[0:1].copy()

        columns_to_keep = [
            col
            for col in sample_row.columns
            if col not in COLUMNS_TO_DROP and col not in drug_features
        ]

        for col in columns_to_keep:
            base_df[col] = sample_row[col].iloc[0]

    for key, value in drug_features.items():
        base_df[key] = value

    return base_df


def get_drug_features(
    current_pat_client_id_code: str,
    target_date_range: tuple[int, int, int, int, int, int],
    pat_batch: pd.DataFrame,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
) -> pd.DataFrame:
    """Retrieves drug-related features for a patient within a date range.

    This is a convenience wrapper function that calls get_current_pat_drugs
    with the appropriate parameter conversion.

    Args:
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[int, int, int, int, int, int]): A tuple
            representing the target date range as (start_year, start_month,
            end_year, end_month, start_day, end_day).
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj: Configuration object. Defaults to None.
        cohort_searcher_with_terms_and_search: The function for
            cohort searching. Defaults to None.

    Returns:
        pd.DataFrame: A single-row DataFrame containing drug-related features.

    """
    return get_current_pat_drugs(
        current_pat_client_id_code=current_pat_client_id_code,
        target_date_range=(
            (target_date_range[0], target_date_range[1]),
            (target_date_range[2], target_date_range[3]),
        ),
        pat_batch=pat_batch,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        config_obj=config_obj,
    )
