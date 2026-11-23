import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_lab_results import (
    search_epic_lab_results,
)
from pat2vec.util.elasticsearch_index_config import CORE_O2_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_core_o2_observations(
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
    search_term: str = "CORE_SpO2",
    additional_custom_search_string: str | None = None,
    index_name: str = "observations",
    output_filename: str | None = "core_o2_search_results.csv",
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Searches for CORE_SpO2 observation data within a date range.

    Uses a cohort searcher to find CORE_SpO2 observation data for specified
    patients within a given date range.

    Args:
    ----
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        observations_time_field (str): The timestamp field for filtering
            observations. Defaults to 'observationdocument_recordeddtm'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `CORE_O2_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        search_term (str): The observation type to search for.
            Defaults to "CORE_SpO2".
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to "core_o2_search_results.csv".
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the raw CORE_SpO2 observation data.

    Raises:
    ------
        ValueError: If essential arguments are None.
        ValueError: If end_year, end_month, end_day are partially provided.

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
        logger.debug("Loading existing core O2 data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)
    if observations_time_field is None:
        msg = "observations_time_field cannot be None."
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
        search_filter_term=search_term,
    )

    fields_to_use = CORE_O2_FIELDS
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
    )


def clean_observation_value(value: Any) -> str | None:
    """Cleans an observation value to be used as a feature name.

    Replaces characters that are invalid in column names.

    Args:
    ----
        value (Any): The original observation value.

    Returns:
    -------
        Optional[str]: The cleaned value suitable for use as a column name,
            or None if the input is NaN.

    """
    if pd.isna(value):
        return None
    return str(value).replace("-", "_").replace("%", "pct")


def calculate_core_o2_features(
    group_df: pd.DataFrame,
    reference_date: pd.Timestamp,
) -> dict[str, Any]:
    """Calculates O2 saturation features from CORE_SpO2 observations.

    Creates binary flag features for each unique observation value found.

    Args:
    ----
        group_df (pd.DataFrame): DataFrame containing CORE_SpO2 observations for one item.
        reference_date (pd.Timestamp): The reference date (window end) for computing
            time-based features.

    Returns:
    -------
        Dict[str, Any]: A dictionary of binary feature flags (one per unique value).

    """
    feature_dict: dict[str, Any] = {}

    if len(group_df) >= 1:
        value_series = group_df["observation_valuetext_analysed"]

        unique_values = value_series.dropna().unique()

        for value in unique_values:
            cleaned_term = clean_observation_value(value)
            if cleaned_term is not None:
                feature_dict[cleaned_term] = 1

    return feature_dict


def get_core_02(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves CORE_SpO2 features for a patient within a date range.

    This function fetches CORE_SpO2 (oxygen saturation) data, either from a
    pre-loaded batch or by searching, and then creates binary feature flags
    for each unique observation value found.

    Args:
    ----
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple): A tuple representing the target date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object containing batch_mode
            and other settings. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing CORE_SpO2 features for the
            specified patient. If no data is found, a DataFrame with only the
            'client_idcode' is returned.

    Raises:
    ------
        ValueError: If `config_obj` is None, or if
            `cohort_searcher_with_terms_and_search` is None when not in batch mode.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(
        config_obj,
        "core_o2_time_field",
        "observationdocument_recordeddtm",
    )

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching core O2 data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["core_o2"],
    )

    if not batch_mode and cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None when not in batch mode."
        raise ValueError(msg)

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    search_term = "CORE_SpO2"

    main_options = getattr(config_obj, "main_options", None) or {}

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_raw = pd.DataFrame()
        else:
            current_pat_raw = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                time_field,
            ).copy()
    else:
        current_pat_raw = search_core_o2_observations(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            search_term=search_term,
            output_filename=None,
            config_obj=config_obj,
        )

    if verbosity >= 1:
        logger.info(
            "After core O2 load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    required_columns = {
        "obscatalogmasteritem_displayname": np.nan,
        "observation_valuetext_analysed": np.nan,
        time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_raw.columns:
            current_pat_raw[col] = fill

    if main_options.get("epic_lab_results", False):
        if verbosity >= 1:
            logger.info("Fetching Epic Lab Results for core O2.")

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
                    "document_CollectedDate": time_field,
                    "document_Name": "obscatalogmasteritem_displayname",
                    "document_Fields.valueText": "observation_valuetext_analysed",
                },
            )

            epic_lab_data["core_spO2"] = search_term

            if current_pat_raw.empty:
                current_pat_raw = epic_lab_data.copy()
            else:
                current_pat_raw = pd.concat(
                    [current_pat_raw, epic_lab_data],
                    ignore_index=True,
                )

    if "observation_valuetext_analysed" in current_pat_raw.columns:
        current_pat_raw["value_numeric"] = pd.to_numeric(
            current_pat_raw["observation_valuetext_analysed"],
            errors="coerce",
        )

    if time_field in current_pat_raw.columns:
        current_pat_raw["datetime"] = pd.to_datetime(
            current_pat_raw[time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    obscatalogmasteritem_displayname_list = list(
        current_pat_raw["obscatalogmasteritem_displayname"].dropna().unique(),
    )

    if not obscatalogmasteritem_displayname_list:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    reference_date = pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    grouped_data = current_pat_raw.groupby("obscatalogmasteritem_displayname")

    for obs_name, group_df in grouped_data:
        cleaned_df = group_df.dropna(
            subset=["observation_valuetext_analysed", "datetime"],
        ).copy()

        if len(cleaned_df) == 0:
            continue

        features = calculate_core_o2_features(cleaned_df, reference_date)

        cleaned_obs_name = clean_observation_value(obs_name)
        if not cleaned_obs_name:
            continue

        for feature_name, feature_value in features.items():
            feature_dict[feature_name] = [feature_value]

    df_features = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_features)
        except ImportError:
            pass

    return df_features
