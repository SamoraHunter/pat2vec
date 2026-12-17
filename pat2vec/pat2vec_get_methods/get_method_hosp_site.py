"""
Hospital site observation extraction methods.

This module provides methods to extract and process CORE_HospitalSite observations from patient
records, generating binary indicators for specific hospital sites (DH and PRUH).

Key Functions:
    - search_hospital_site(): Search for hospital site observations within a date range
    - get_hosp_site(): Retrieve hospital site features as binary DH/PRUH indicators

Notes:
    - Uses index: observations (HOSP_SITE_FIELDS configuration)
    - Searches specifically for CORE_HospitalSite observation type
    - Default time window starts from 1995, ends at current date if not specified

"""

import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import HOSP_SITE_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)
SEARCH_TERM = "CORE_HospitalSite"


def search_hospital_site(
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
    client_idcode_term_name: str = "client_idcode.keyword",
    index_name: str | None = None,
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Search hospital site observations via cohort search API.

    Searches for CORE_HospitalSite observations within a specified date range.
    Results can be cached to or loaded from a CSV file if specified.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Union[str, List[str]]): The client ID code(s) of the patient(s). Can be a single
            string or list of strings. Defaults to None.
        observations_time_field (str): The timestamp field for filtering
            observations. Defaults to 'observationdocument_recordeddtm'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `HOSP_SITE_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int,str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        client_idcode_term_name (str): The Elasticsearch term name for client ID code.
            Defaults to "client_idcode.keyword".
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None (no caching).
        overwrite (bool): If True, perform the search even if `output_filename`
            exists and skip loading from cache. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path
            and proj_name for output file path construction. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing hospital site observation data with
            columns defined in HOSP_SITE_FIELDS.

    Raises:
        ValueError: If `cohort_searcher_with_terms_and_search` or `client_id_codes` is None,
            or if end_year, end_month, and end_day are partially specified.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_hosp_site",
            fallback="observations",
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
        logger.debug("Loading existing hosp site data from %s", output_filename)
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
        search_filter_term=SEARCH_TERM,
    )

    fields_to_use = HOSP_SITE_FIELDS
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


def prepare_hospital_site_data(raw_data: pd.DataFrame) -> pd.DataFrame:
    """Filter to valid CORE_HospitalSite records and drop rows with missing values.

    Args:
        raw_data (pd.DataFrame): Raw hospital site observation data.

    Returns:
        pd.DataFrame: Filtered DataFrame containing only valid CORE_HospitalSite
            records with no missing values in any column.

    """
    if raw_data.empty or "obscatalogmasteritem_displayname" not in raw_data.columns:
        return pd.DataFrame()
    data = raw_data[raw_data["obscatalogmasteritem_displayname"] == SEARCH_TERM].copy()
    return data.dropna(subset=["observation_valuetext_analysed"])


def calculate_hospital_site_features(
    features_data: pd.DataFrame,
    current_pat_client_id_code: str,
    negate_biochem: bool = False,
) -> pd.DataFrame:
    """Generate binary hospital site features from observation values.

    Creates binary indicators for hospital sites (DH and PRUH) based on whether
    the observation_valuetext_analysed contains the respective site codes.

    Args:
        features_data (pd.DataFrame): DataFrame containing filtered hospital site
            observation data with 'observation_valuetext_analysed' column.
        current_pat_client_id_code (str): The client ID code of the patient.
        negate_biochem (bool): If True, sets hospital site features to NaN when
            no data is available. Defaults to False.

    Returns:
        pd.DataFrame: A single-row DataFrame with binary indicators for hospital
            sites including 'client_idcode', '{term}_dh', and '{term}_ph'.

    """
    term = "hosp_site".lower()
    features = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if len(features_data) > 0:
        value_array = (
            features_data["observation_valuetext_analysed"].dropna().astype(str)
        )
        features[f"{term}_dh"] = (
            value_array.str.contains("DH", regex=False).astype(int).max()
            if not value_array.empty
            else np.nan
        )
        features[f"{term}_ph"] = (
            value_array.str.contains("PRUH", regex=False).astype(int).max()
            if not value_array.empty
            else np.nan
        )

    elif negate_biochem:
        features[f"{term}_dh"] = np.nan
        features[f"{term}_ph"] = np.nan

    return features


def get_hosp_site(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves CORE_HospitalSite features for a patient within a date range.

    This function fetches hospital site observation data, either from a pre-loaded
    batch or by searching, and then creates binary features indicating the presence
    of records from specific hospital sites (DH and PRUH).

    Args:
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): A tuple containing
            ((start_year, start_month), (end_year, end_month)) for the date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object with settings like
            `batch_mode`, `negate_biochem`, and `client_idcode_term_name`.
            Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
        pd.DataFrame: A single-row DataFrame containing hospital site features for the
            patient including 'client_idcode', 'hosp_site_dh', and 'hosp_site_ph'.

    Raises:
        ValueError: If config_obj is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    negate_biochem = bool(getattr(config_obj, "negate_biochem", False))
    observations_time_field = getattr(
        config_obj,
        "observations_time_field",
        "observationdocument_recordeddtm",
    )

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching hosp site data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["hosp_site"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            raw_data = pd.DataFrame()
        else:
            raw_data = filter_dataframe_by_timestamp(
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
        raw_data = search_hospital_site(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=observations_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            client_idcode_term_name=getattr(
                config_obj,
                "client_idcode_term_name",
                "client_idcode.keyword",
            ),
            output_filename=None,
            config_obj=config_obj,
        )

    if verbosity >= 1:
        logger.info(
            "After hosp site load: %d rows for %s",
            len(raw_data),
            current_pat_client_id_code,
        )

    required_columns = {
        "obscatalogmasteritem_displayname": np.nan,
        "observation_valuetext_analysed": np.nan,
        observations_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in raw_data.columns:
            raw_data[col] = fill

    if observations_time_field in raw_data.columns:
        raw_data["datetime"] = pd.to_datetime(
            raw_data[observations_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    features_data = prepare_hospital_site_data(raw_data)

    if len(features_data) == 0:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    features = calculate_hospital_site_features(
        features_data,
        current_pat_client_id_code,
        negate_biochem=negate_biochem,
    )

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(features)
        except ImportError:
            pass

    return features
