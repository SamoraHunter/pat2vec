import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_lab_results import (
    search_epic_lab_results,
)
from pat2vec.util.elasticsearch_index_config import BMI_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_weight_observations(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    observations_time_field: str = "observationdocument_recordeddtm",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string: str | None = None,
    index_name: str = "observations",
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Searches for Weight-related observation data within a date range.

    Uses a cohort searcher to find observations related to weight.
    Results can be saved to or loaded from a CSV file if specified.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Can be a single string or list of strings. Defaults to None.
        observations_time_field (str): The timestamp field for filtering
            observations. Defaults to 'observationdocument_recordeddtm'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `BMI_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None.
        overwrite (bool): If True, perform the search even if `output_filename`
            exists and skip loading from cache. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path
            and proj_name for output file path construction. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the raw weight observation data with
            columns defined in BMI_FIELDS.

    Raises:
        ValueError: If `cohort_searcher_with_terms_and_search` or `client_id_codes`
            is None.
        ValueError: If date components are inconsistent (some but not all None).

    """
    now = pd.Timestamp.now(tz="UTC").normalize()

    if end_year is None and end_month is None and end_day is None:
        end_year, end_month, end_day = now.year, now.month, now.day
    elif end_year is None or end_month is None or end_day is None:
        msg = "end_year, end_month, and end_day must all be None or all be provided."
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
        logger.debug("Loading existing weight data from %s", output_filename)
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
        time_field=observations_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term="OBS Weight",
    )

    fields_to_use = BMI_FIELDS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=observations_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=(
            getattr(config_obj, "client_idcode_term_name", None) if config_obj else None
        ),
    )


def get_current_pat_weight(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Retrieves weight-related features for a patient within a specified date range.

    Args:
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): A tuple containing
            ((start_year, start_month), (end_year, end_month)) for the date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        config_obj (Optional[Any]): Configuration object containing batch_mode,
            verbosity, and other settings. Defaults to None.

    Returns:
        pd.DataFrame: A single-row DataFrame containing weight-related features for the
            specified patient including client_idcode and statistical metrics.

    Raises:
        ValueError: If `config_obj` is None or missing required attributes.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    observations_time_field = getattr(
        config_obj,
        "observations_time_field",
        "observationdocument_recordeddtm",
    )

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching weight data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["weight"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        # Guard against empty_pat_batch with no columns before filtering
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_raw_weight = pd.DataFrame()
        else:
            current_pat_raw_weight = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                observations_time_field,
            ).copy()
    else:
        current_pat_raw_weight = search_weight_observations(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=observations_time_field,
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
            "After weight load: %d rows for %s",
            len(current_pat_raw_weight),
            current_pat_client_id_code,
        )

    # Add required columns as scalars to maintain empty frame or existing column count
    required_columns = {
        "obscatalogmasteritem_displayname": np.nan,
        "observation_valuetext_analysed": np.nan,
        observations_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_raw_weight.columns:
            current_pat_raw_weight[col] = fill

    # --- Integrate Epic Lab Results if enabled ---
    main_options = getattr(config_obj, "main_options", None) or {}
    if main_options.get("epic_lab_results", False):
        if verbosity >= 1:
            logger.info("Fetching Epic Lab Results for weight.")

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
                    "document_CollectedDate": observations_time_field,
                    "document_Name": "obscatalogmasteritem_displayname",
                    "document_Fields.valueText": "observation_valuetext_analysed",
                    "id": "basicobs_guid",
                },
            )

            for col in ["clientvisit_serviceguid", "updatetime"]:
                if col not in epic_lab_data.columns:
                    epic_lab_data[col] = np.nan

            epic_lab_data["observation_valuetext_analysed"] = pd.to_numeric(
                epic_lab_data["observation_valuetext_analysed"],
                errors="coerce",
            )

            # Concatenate Epic lab data with existing weight data
            if current_pat_raw_weight.empty:
                current_pat_raw_weight = epic_lab_data.copy()
            else:
                current_pat_raw_weight = pd.concat(
                    [current_pat_raw_weight, epic_lab_data],
                    ignore_index=True,
                )

    # Coerce numeric values - ensures all values are properly typed before filtering and stats
    if "observation_valuetext_analysed" in current_pat_raw_weight.columns:
        current_pat_raw_weight["observation_valuetext_analysed"] = pd.to_numeric(
            current_pat_raw_weight["observation_valuetext_analysed"],
            errors="coerce",
        )

    # Ensure 'datetime' column is always a proper datetime object
    if observations_time_field in current_pat_raw_weight.columns:
        current_pat_raw_weight["datetime"] = pd.to_datetime(
            current_pat_raw_weight[observations_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    # Filter for OBS Weight entries only (using groupby pattern like bloods)
    weight_entries = current_pat_raw_weight[
        current_pat_raw_weight["obscatalogmasteritem_displayname"] == "OBS Weight"
    ]

    if verbosity >= 1:
        logger.info(
            "After weight filtering: %d rows for %s",
            len(weight_entries),
            current_pat_client_id_code,
        )

    if weight_entries.empty:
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
    grouped_data = weight_entries.groupby("obscatalogmasteritem_displayname")

    for col_name, group_df in grouped_data:
        cleaned_df = group_df.dropna(
            subset=["observation_valuetext_analysed", "datetime"],
        ).copy()

        df_len = len(cleaned_df)
        oldest_date_object: pd.Timestamp | None = None
        delta_between_first_last = 0

        if df_len >= 1:
            value_series = pd.to_numeric(
                cleaned_df["observation_valuetext_analysed"],
                errors="coerce",
            )

            mean_val = value_series.mean()
            std_val = value_series.std() if df_len >= 2 else np.nan
            min_val = value_series.min()
            max_val = value_series.max()

            feature_dict[col_name + "_mean"] = [mean_val]
            feature_dict[col_name + "_min"] = [min_val]
            feature_dict[col_name + "_max"] = [max_val]
            feature_dict[col_name + "_num-tests"] = [df_len]

            sorted_df = cleaned_df.sort_values(by="datetime", kind="stable")
            most_recent = sorted_df.iloc[-1]["observation_valuetext_analysed"]
            earliest = sorted_df.iloc[0]["observation_valuetext_analysed"]

            feature_dict[col_name + "_most-recent"] = [most_recent]
            feature_dict[col_name + "_earliest-test"] = [earliest]

            latest_date_object = sorted_df.iloc[-1]["datetime"]
            delta_days_since_last = max(0, (reference_date - latest_date_object).days)
            feature_dict[col_name + "_days-since-last-test"] = [delta_days_since_last]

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


def calculate_weight_features(
    weight_sample: pd.DataFrame | None = None,
    term_prefix: str = "weight",
    negate_biochem: bool = False,
) -> dict[str, Any]:
    """Calculate statistical features from weight observations.

    Computes mean, median, standard deviation, and other specific features
    based on the term prefix. For BMI-specific data, includes high/low/extreme flags.

    Args:
        weight_sample (Optional[pd.DataFrame]): DataFrame containing the observation data with
            'observation_valuetext_analysed' column.
        term_prefix (str): Prefix for feature column names (e.g., 'weight', 'height').
            Defaults to "weight".
        negate_biochem (bool): If True, returns features with NaN values when no data is available.
            Defaults to False.

    Returns:
        Dict[str, Union[float, int, float64]]: A dictionary of calculated features including
            mean, median, std, and prefix-specific metrics like max/min for weight.

    """
    if weight_sample is None:
        weight_sample = pd.DataFrame()

    features: dict[str, Any] = {}

    if (
        len(weight_sample) > 0
        and "observation_valuetext_analysed" in weight_sample.columns
    ):
        value_array = pd.to_numeric(
            weight_sample["observation_valuetext_analysed"],
            errors="coerce",
        ).dropna()

        if len(value_array) >= 1:
            features[f"{term_prefix}_mean"] = float(value_array.mean())
            features[f"{term_prefix}_median"] = float(value_array.median())
            features[f"{term_prefix}_std"] = (
                float(value_array.std()) if len(value_array) >= 2 else np.nan
            )
            features[f"{term_prefix}_max"] = float(value_array.max())
            features[f"{term_prefix}_min"] = float(value_array.min())

    elif negate_biochem:
        base_features = [
            f"{term_prefix}_mean",
            f"{term_prefix}_median",
            f"{term_prefix}_std",
            f"{term_prefix}_max",
            f"{term_prefix}_min",
        ]
        for feature in base_features:
            features[feature] = np.nan

    return features


def get_weight_features(
    current_pat_client_id_code: str,
    target_date_range: tuple[int, int, int, int, int, int],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves weight-related features for a patient within a specified date range.

    Args:
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[int, int, int, int, int, int]): A tuple
            representing the target date range as (start_year, start_month,
            end_year, end_month, start_day, end_day).
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[Any]): Configuration object containing batch_mode,
            observations_time_field, and other settings. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
        pd.DataFrame: A single-row DataFrame containing weight-related features for the
            specified patient including client_idcode and statistical metrics.

    Raises:
        ValueError: If config_obj is None.

    """
    return get_current_pat_weight(
        current_pat_client_id_code=current_pat_client_id_code,
        target_date_range=(
            (target_date_range[0], target_date_range[1]),
            (target_date_range[2], target_date_range[3]),
        ),
        pat_batch=pat_batch,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        config_obj=config_obj,
    )
