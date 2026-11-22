import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_lab_results import (
    search_epic_lab_results,
)
from pat2vec.util.elasticsearch_index_config import COVID_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)
SEARCH_TERM_ES = r"SARS CoV-2 \(COVID-19\) RNA"
SEARCH_TERM_PLAIN = "SARS CoV-2 (COVID-19) RNA"


def calculate_covid_features(
    features_data: pd.DataFrame,
    current_pat_client_id_code: str,
    negate_biochem: bool = False,
) -> dict[str, Any]:
    """Generates a binary feature for COVID-19 test results.

    Creates a binary flag `covid_positive` which is 1 if any 'positive'
    result is found, 0 if only 'negative' results are found, and NaN
    if no results are found (or 0 if negate_biochem is True).

    Args:
        features_data (pd.DataFrame): The prepared COVID-19 test data.
        current_pat_client_id_code (str): The patient's client ID.
        negate_biochem (bool): If True, returns 0 when no data is available.
            Defaults to False.

    Returns:
        dict[str, Any]: A dictionary with the `covid_positive` feature.

    """
    features: dict[str, Any] = {"client_idcode": current_pat_client_id_code}

    if not features_data.empty and len(features_data.columns) > 0:
        if (
            "basicobs_value_analysed" in features_data.columns
            and features_data["basicobs_value_analysed"] is not None
        ):
            value_array = (
                features_data["basicobs_value_analysed"]
                .dropna()
                .astype(str)
                .str.lower()
            )

            is_positive = value_array.str.contains("positive", regex=False).any()
            is_negative = value_array.str.contains("negative", regex=False).any()

            if is_positive:
                features["covid_positive"] = 1
            elif is_negative:
                features["covid_positive"] = 0
            else:
                features["covid_positive"] = np.nan
        elif negate_biochem:
            features["covid_positive"] = 0
        else:
            features["covid_positive"] = np.nan
    elif negate_biochem:
        features["covid_positive"] = 0
    else:
        features["covid_positive"] = np.nan

    return features


def search_covid(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    observations_time_field: str = "basicobs_entered",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string: str | None = None,
    client_idcode_term_name: str = "client_idcode.keyword",
    index_name: str = "basic_observations",
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Searches for COVID-19 test observations.

    Args:
    ----
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        observations_time_field (str): The timestamp field for filtering
            observations. Defaults to 'basicobs_entered'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `COVID_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        client_idcode_term_name (str): The name of the client ID code field in
            the index. Defaults to "client_idcode.keyword".
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "basic_observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None (no caching).
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the raw COVID-19 test observation data.

    Raises:
    ------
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
        logger.debug("Loading existing covid data from %s", output_filename)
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
        search_filter_term=None,
    )

    fields_to_use = COVID_FIELDS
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
        id_field_name=client_idcode_term_name,
    )


def get_covid(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Retrieves COVID-19 test features for a patient within a date range.

    Args:
    ----
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): A tuple containing
            ((start_year, start_month), (end_year, end_month)) for the date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        config_obj (Optional[object]): Configuration object. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the COVID-19 test feature for the patient.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    covid_time_field = getattr(config_obj, "covid_time_field", "basicobs_entered")
    negate_biochem = bool(getattr(config_obj, "negate_biochem", False))

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching covid data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["covid"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_covid = pd.DataFrame()
        else:
            current_pat_covid = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                covid_time_field,
            ).copy()
    else:
        current_pat_covid = search_covid(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=covid_time_field,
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
            "After covid load: %d rows for %s",
            len(current_pat_covid),
            current_pat_client_id_code,
        )

    required_columns = {
        "basicobs_itemname_analysed": np.nan,
        "basicobs_value_analysed": np.nan,
        covid_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_covid.columns:
            current_pat_covid[col] = fill

    main_options = getattr(config_obj, "main_options", None) or {}
    if main_options.get("epic_lab_results", False):
        if verbosity >= 1:
            logger.info("Fetching Epic Lab Results for covid.")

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
                    "document_CollectedDate": covid_time_field,
                    "document_Name": "basicobs_itemname_analysed",
                    "document_Fields.valueText": "basicobs_value_analysed",
                    "id": "basicobs_guid",
                },
            )

            for col in ["clientvisit_serviceguid", "updatetime"]:
                if col not in epic_lab_data.columns:
                    epic_lab_data[col] = np.nan

            if current_pat_covid.empty:
                current_pat_covid = epic_lab_data.copy()
            else:
                current_pat_covid = pd.concat(
                    [current_pat_covid, epic_lab_data],
                    ignore_index=True,
                )

    if covid_time_field in current_pat_covid.columns:
        current_pat_covid["datetime"] = pd.to_datetime(
            current_pat_covid[covid_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    filtered_data = current_pat_covid[
        current_pat_covid["basicobs_itemname_analysed"] == SEARCH_TERM_PLAIN
    ].copy()

    if not filtered_data.empty and len(filtered_data.columns) > 0:
        value_array = (
            filtered_data["basicobs_value_analysed"].dropna().astype(str).str.lower()
        )

        is_positive = value_array.str.contains("positive", regex=False).any()
        is_negative = value_array.str.contains("negative", regex=False).any()

        if is_positive:
            covid_positive: float | int = 1
        elif is_negative:
            covid_positive = 0
        else:
            covid_positive = np.nan
    elif negate_biochem:
        covid_positive = 0
    else:
        covid_positive = np.nan

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    if not pd.isna(covid_positive):
        feature_dict["covid_positive"] = [covid_positive]

    df_result = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_result)
        except ImportError:
            pass

    return df_result
