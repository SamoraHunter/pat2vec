import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_lab_results import (
    search_epic_lab_results,
)
from pat2vec.util.elasticsearch_index_config import BLOODS_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_bloods_data(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    bloods_time_field: str = "basicobs_entered",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string: str | None = None,
    index_name: str = "basic_observations",
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Searches for bloods data for patients within a date range.

    Uses a cohort searcher to find basic observation data that has a numeric value,
    within a specified time window.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        bloods_time_field (str): The timestamp field for filtering bloods data.
            Defaults to 'basicobs_entered'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `BLOODS_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "basic_observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None (no caching).
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the raw bloods data with columns from
            BLOODS_FIELDS (e.g., client_idcode, basicobs_itemname_analysed,
            basicobs_value_numeric, basicobs_entered, etc.).

    Raises:
        ValueError: If `cohort_searcher_with_terms_and_search` or `client_id_codes`
            is None.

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
        logger.debug("Loading existing bloods data from %s", output_filename)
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
        time_field=bloods_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term=None,
    )

    if "basicobs_value_numeric:*" not in search_string:
        search_string = f"basicobs_value_numeric:* AND ({search_string})"

    fields_to_use = BLOODS_FIELDS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=bloods_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def get_current_pat_bloods(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Retrieves and engineers features from blood test data for a patient.

    This function fetches blood test data for a patient within a specified date
    range, either from a pre-loaded batch or by searching. It then calculates
    a wide range of statistical features for each type of blood test found,
    such as mean, median, standard deviation, counts, and time-based features.

    Args:
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): A tuple containing
            ((start_year, start_month), (end_year, end_month)) for the date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        config_obj (Optional[Any]): Configuration object with settings like
            `batch_mode`, `bloods_time_field`, and `main_options`. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing calculated blood test features for the
            specified patient.

    Raises:
        ValueError: If `config_obj` is None or missing required attributes.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    bloods_time_field = getattr(config_obj, "bloods_time_field", "basicobs_entered")

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching bloods data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["bloods"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        # Guard against empty_pat_batch with no columns before filtering
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_bloods = pd.DataFrame()
        else:
            current_pat_bloods = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                bloods_time_field,
            ).copy()
    else:
        current_pat_bloods = search_bloods_data(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            bloods_time_field=bloods_time_field,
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
            "After bloods load: %d rows for %s",
            len(current_pat_bloods),
            current_pat_client_id_code,
        )

    # Add required columns as scalars to maintain empty frame or existing column count
    required_columns = {
        "basicobs_itemname_analysed": np.nan,
        "basicobs_value_numeric": np.nan,
        bloods_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_bloods.columns:
            current_pat_bloods[col] = fill

    # --- Integrate Epic Lab Results if enabled ---
    main_options = getattr(config_obj, "main_options", None) or {}
    if main_options.get("epic_lab_results", False):
        if verbosity >= 1:
            logger.info("Fetching Epic Lab Results for bloods.")

        epic_lab_data = search_epic_lab_results(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            patient_durable_keys=current_pat_client_id_code,
            id_field_name="document_PatientDurableKey",
            time_field="document_CollectedDate",
            fields_override=[
                "document_PatientDurableKey",
                "document_CollectedDate",
                "document_Name",
                "document_Fields.valueText",
                "id",
            ],
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            output_filename=None,
            config_obj=config_obj,
        )

        if not epic_lab_data.empty:
            epic_lab_data = epic_lab_data.rename(
                columns={
                    "document_PatientDurableKey": "client_idcode",
                    "document_CollectedDate": bloods_time_field,
                    "document_Name": "basicobs_itemname_analysed",
                    "document_Fields.valueText": "basicobs_value_numeric",
                    "id": "basicobs_guid",
                },
            )

            for col in ["clientvisit_serviceguid", "updatetime"]:
                if col not in epic_lab_data.columns:
                    epic_lab_data[col] = np.nan

            epic_lab_data["basicobs_value_numeric"] = pd.to_numeric(
                epic_lab_data["basicobs_value_numeric"],
                errors="coerce",
            )

            # Concatenate Epic lab data with existing bloods data
            if current_pat_bloods.empty:
                current_pat_bloods = epic_lab_data.copy()
            else:
                current_pat_bloods = pd.concat(
                    [current_pat_bloods, epic_lab_data],
                    ignore_index=True,
                )

    # Coerce numeric values - ensures all values are properly typed before groupby stats
    if "basicobs_value_numeric" in current_pat_bloods.columns:
        current_pat_bloods["basicobs_value_numeric"] = pd.to_numeric(
            current_pat_bloods["basicobs_value_numeric"],
            errors="coerce",
        )

    # Ensure 'datetime' column is always a proper datetime object
    if bloods_time_field in current_pat_bloods.columns:
        current_pat_bloods["datetime"] = pd.to_datetime(
            current_pat_bloods[bloods_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    basicobs_itemname_analysed_list = list(
        current_pat_bloods["basicobs_itemname_analysed"].dropna().unique(),
    )

    if not basicobs_itemname_analysed_list:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    # Use window end as reference date for reproducible features
    reference_date = pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    # Group by item name instead of manual filtering
    grouped_data = current_pat_bloods.groupby("basicobs_itemname_analysed")

    for col_name, group_df in grouped_data:
        cleaned_df = group_df.dropna(
            subset=["basicobs_value_numeric", "datetime"],
        ).copy()

        df_len = len(cleaned_df)

        if df_len >= 1:
            value_series = cleaned_df["basicobs_value_numeric"]

            mean_val = value_series.mean()
            min_val = value_series.min()
            max_val = value_series.max()
            std_val = value_series.std() if df_len >= 2 else np.nan

            feature_dict[col_name + "_mean"] = [mean_val]
            feature_dict[col_name + "_min"] = [min_val]
            feature_dict[col_name + "_max"] = [max_val]
            feature_dict[col_name + "_num-tests"] = [df_len]

            sorted_df = cleaned_df.sort_values(by="datetime", kind="stable")
            most_recent = sorted_df.iloc[-1]["basicobs_value_numeric"]
            earliest = sorted_df.iloc[0]["basicobs_value_numeric"]

            feature_dict[col_name + "_most-recent"] = [most_recent]
            feature_dict[col_name + "_earliest-test"] = [earliest]

            latest_date_object = sorted_df.iloc[-1]["datetime"]
            delta_days_since_last = max(0, (reference_date - latest_date_object).days)
            feature_dict[col_name + "_days-since-last-test"] = [delta_days_since_last]

            oldest_date_object: pd.Timestamp | None = None
            if df_len >= 2:
                oldest_date_object = sorted_df.iloc[0]["datetime"]
                delta_between_first_last = (
                    latest_date_object - oldest_date_object
                ).days

            feature_dict[col_name + "_median"] = [value_series.median()]

            mode_result = value_series.mode()
            if not mode_result.empty:
                feature_dict[col_name + "_mode"] = [mode_result.iloc[0]]
            else:
                feature_dict[col_name + "_mode"] = [np.nan]

        if df_len >= 2 and oldest_date_object is not None:
            feature_dict[col_name + "_std"] = [std_val]
            feature_dict[col_name + "_days-between-first-last"] = [
                delta_between_first_last,
            ]

            col_name_low = mean_val - (std_val * 3)
            col_name_high = mean_val + (std_val * 3)

            feature_dict[col_name + "_contains-extreme-low"] = [
                int(min_val < col_name_low),
            ]
            feature_dict[col_name + "_contains-extreme-high"] = [
                int(max_val > col_name_high),
            ]

    df_unique_filtered = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered


def calculate_blood_features(
    blood_sample: pd.DataFrame | None = None,
    negate_biochem: bool = False,
) -> dict[str, Any]:
    """Calculate statistical features from blood test data.

    Computes mean, median, standard deviation, and other statistics for each
    type of blood test found in the sample. Returns empty/NaN values when no
    data is available if `negate_biochem` is True.

    Args:
        blood_sample (Optional[pd.DataFrame]): DataFrame containing blood observation data with
            'basicobs_itemname_analysed' and 'basicobs_value_numeric' columns.
        negate_biochem (bool): If True, returns features with NaN values when no data is available.
            Defaults to False.

    Returns:
        Dict[str, Any]: A dictionary of calculated statistics including mean, median, std, min,
            max for each blood test type found in the sample.

    """
    if blood_sample is None:
        blood_sample = pd.DataFrame()

    features: dict[str, Any] = {}

    if len(blood_sample) > 0 and "basicobs_itemname_analysed" in blood_sample.columns:
        item_names = blood_sample["basicobs_itemname_analysed"].dropna().unique()
        for item_name in item_names:
            filtered = blood_sample[
                blood_sample["basicobs_itemname_analysed"] == item_name
            ]
            value_series = pd.to_numeric(
                filtered["basicobs_value_numeric"],
                errors="coerce",
            ).dropna()

            if len(value_series) >= 1:
                key_prefix = str(item_name)
                features[f"{key_prefix}_mean"] = float(value_series.mean())
                features[f"{key_prefix}_median"] = float(value_series.median())

                if len(value_series) >= 2:
                    features[f"{key_prefix}_std"] = float(value_series.std())
                else:
                    features[f"{key_prefix}_std"] = np.nan

                features[f"{key_prefix}_min"] = float(value_series.min())
                features[f"{key_prefix}_max"] = float(value_series.max())

    elif negate_biochem:
        base_features = ["_mean", "_median", "_std", "_min", "_max"]
        for suffix in base_features:
            features["blood" + suffix] = np.nan

    return features
