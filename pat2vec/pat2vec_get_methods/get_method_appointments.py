"""
Appointment scheduling data extraction methods.

This module provides methods to extract and process pims_apps appointment data from patient records,
generating one-hot encoded features for consultant, clinic, and appointment type.

Key Functions:
    - search_appointments(): Search for appointment records within a date range
    - get_appointments(): Retrieve appointment features with one-hot encoding

Notes:
    - Uses index: pims_apps* (PIMS appointments system)
    - Filters to attended appointments when Attended field is available
    - Default time window starts from 1995, ends at current date if not specified

"""

import logging
import os
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import APPOINTMENT_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_appointments(
    cohort_searcher_with_terms_and_search=None,
    client_id_codes=None,
    appointments_time_field="AppointmentDateTime",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string=None,
    index_name: str | None = None,
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: object | None = None,
):
    """Searches for appointment data for a specific patient within a date range.

    Uses a cohort searcher to find appointment data. If `output_filename` is
    provided, the function will attempt to load existing data from disk or
    save the search results to disk.

    Args:
    ----
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        appointments_time_field (str): The timestamp field for filtering
            appointments. Defaults to 'AppointmentDateTime'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `APPOINTMENT_FIELDS`. Defaults to None.
        start_year (str): Start year for the search. Defaults to '1995'.
        start_month (int | str): Start month for the search. Defaults to '01'.
        start_day (str): Start day for the search. Defaults to 1.
        end_year (Optional[str]): End year for the search. Defaults to None (today).
        end_month (Optional[int | str]): End month for the search. Defaults to None (today).
        end_day (Optional[int | str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[int | str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "pims_apps*".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None.
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the raw appointment data.

    Raises:
    ------
        ValueError: When `cohort_searcher_with_terms_and_search`, `client_id_codes`,
            `appointments_time_field`, or date components are None.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_appointments",
            fallback="pims_apps*",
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

    if output_filename and config_obj:
        if hasattr(config_obj, "root_path") and hasattr(
            config_obj,
            "proj_name",
        ):
            output_filename = os.path.join(
                config_obj.root_path,
                config_obj.proj_name,
                output_filename,
            )

    if output_filename and os.path.exists(output_filename) and not overwrite:
        logger.debug("Loading existing appointment data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)
    if appointments_time_field is None:
        msg = "appointments_time_field cannot be None."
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
        time_field=appointments_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
    )

    fields_to_use = APPOINTMENT_FIELDS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=appointments_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def get_appointments(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
) -> pd.DataFrame:
    """Retrieves pims_apps features for a given patient within a date range.

    This function retrieves appointment data, either from a pre-loaded batch
    DataFrame or by searching, and then processes it to create one-hot encoded
    features for consultant, clinic, and appointment type.

    Args:
    ----
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (tuple): A tuple representing the target date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing pims_apps features for the
            specified patient. If no data is found, a DataFrame with only the
            client_idcode column.

    Raises:
    ------
        ValueError: If config_obj is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    appointments_time_field = getattr(
        config_obj,
        "appointments_time_field",
        "AppointmentDateTime",
    )

    if verbosity >= 1:
        logger.info(
            "get_appointments CALLED: client=%s, date_range=%s",
            current_pat_client_id_code,
            target_date_range,
        )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )
    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        (start_year, start_month, end_year, end_month, start_day, end_day),
    )

    if verbosity >= 2:
        logger.info(
            "get_appointments: batch_mode=%s, pat_batch.empty=%s",
            batch_mode,
            getattr(pat_batch, "empty", False),
        )

    if batch_mode:
        pat_batch_empty = pat_batch is None or (
            hasattr(pat_batch, "empty")
            and pat_batch.empty
            and len(getattr(pat_batch, "columns", [])) == 0
        )
        if pat_batch_empty:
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
                timestamp_string=appointments_time_field,
            ).copy()
            if "client_idcode" in current_pat_raw.columns:
                current_pat_raw = current_pat_raw[
                    current_pat_raw["client_idcode"] == current_pat_client_id_code
                ]
    else:
        current_pat_raw = search_appointments(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            appointments_time_field=appointments_time_field,
            start_year=str(start_year),
            start_month=str(start_month),
            start_day=str(start_day),
            end_year=str(end_year),
            end_month=str(end_month),
            end_day=str(end_day),
            output_filename=None,
            config_obj=config_obj,
        )

    if "HospitalID" in current_pat_raw.columns:
        current_pat_raw = current_pat_raw.rename(
            columns={"HospitalID": "client_idcode"},
        )

    if "client_idcode" in current_pat_raw.columns:
        current_pat_raw = current_pat_raw.loc[:, ~current_pat_raw.columns.duplicated()]

    if "client_idcode" not in current_pat_raw.columns:
        current_pat_raw["client_idcode"] = current_pat_client_id_code

    if verbosity >= 1:
        logger.info(
            "After appointments load: %d rows for %s, columns=%s",
            len(current_pat_raw),
            current_pat_client_id_code,
            list(current_pat_raw.columns),
        )
    for col in ("ConsultantCode", "ClinicCode", "AppointmentType"):
        if col not in current_pat_raw.columns:
            current_pat_raw[col] = np.nan

    if "Attended" in current_pat_raw.columns:
        original_len = len(current_pat_raw)
        current_pat_raw["Attended"] = pd.to_numeric(
            current_pat_raw["Attended"],
            errors="coerce",
        )
        invalid_count = current_pat_raw["Attended"].isna().sum()
        if invalid_count > 0:
            logger.info("Dropped %d rows with invalid Attended values", invalid_count)
        current_pat_raw = current_pat_raw[current_pat_raw["Attended"] == 1]
        filtered_count = original_len - len(current_pat_raw) - invalid_count
        if filtered_count > 0:
            logger.info("Filtered out %d non-attended appointments", filtered_count)

    if current_pat_raw.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    for consultant_code in (
        current_pat_raw["ConsultantCode"].dropna().astype(str).unique()
    ):
        feature_dict[f"ConsultantCode_{consultant_code}"] = [1]

    for clinic_code in current_pat_raw["ClinicCode"].dropna().astype(str).unique():
        feature_dict[f"ClinicCode_{clinic_code}"] = [1]

    for appointment_type in (
        current_pat_raw["AppointmentType"].dropna().astype(str).unique()
    ):
        feature_dict[f"AppointmentType_{appointment_type}"] = [1]

    features = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(features)
        except ImportError:
            pass

    return features


def get_appointments_features(
    current_pat_client_id_code,
    target_date_range,
    pat_batch,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
):
    """Wrapper function for get_appointments."""
    return get_appointments(
        current_pat_client_id_code,
        target_date_range,
        pat_batch,
        config_obj=config_obj,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
    )
