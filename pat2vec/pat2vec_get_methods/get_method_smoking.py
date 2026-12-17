"""
Smoking status observation extraction methods.

This module provides methods to extract and process CORE_SmokingStatus observations from
patient records, generating binary flags for current smoker versus non-smoker (never/ex).

Key Functions:
    - search_smoking(): Search for smoking status observations within a date range
    - get_current_pat_smoking(): Retrieve smoking status features for a patient
    - calculate_smoking_features(): Generate binary smoking status flags from observations

Notes:
    - Uses index: observations
    - Searches specifically for CORE_SmokingStatus observation type
    - Default time window starts from 1995, ends at current date if not specified

"""

import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import SMOKING_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)

SEARCH_TERM = "CORE_SmokingStatus"

_NAME_COL = "obscatalogmasteritem_displayname"
_VALUE_COL = "observation_valuetext_analysed"

_SMOKING_TERM = "smoking_status"
# Regex patterns, matched case-sensitively as substrings of the status text.
# "non" covers never-smokers and ex-smokers.
SMOKING_CATEGORIES = {
    "current": "Current smoker|Smoker",
    "non": "Never smoked|Ex-smoker",
}


def prepare_smoking_data(raw_data: pd.DataFrame) -> pd.DataFrame:
    """Keeps only CORE_SmokingStatus rows that have a status value.

    Args:
        raw_data: The raw observation data.

    Returns:
        A copy containing only rows whose display name is `SEARCH_TERM` and
        whose status value is not null. An empty DataFrame if `raw_data` is
        empty or lacks the display-name or value column.

    """
    if raw_data.empty or _NAME_COL not in raw_data.columns:
        return pd.DataFrame()
    if _VALUE_COL not in raw_data.columns:
        return pd.DataFrame()

    data = raw_data[raw_data[_NAME_COL] == SEARCH_TERM].copy()
    return data.dropna(subset=[_VALUE_COL])


def calculate_smoking_features(
    features_data: pd.DataFrame,
    current_pat_client_id_code: str,
    negate_biochem: bool = False,
) -> dict[str, Any]:
    """Generates binary smoking status flags from observation values.

    Each flag is 1 if any of the patient's records matches that category's
    pattern in `SMOKING_CATEGORIES`, else 0. The flags are not time-aware: a
    patient with both an ex-smoker and a current-smoker record gets both.

    Args:
        features_data: The prepared smoking status data (see
            `prepare_smoking_data`).
        current_pat_client_id_code: The patient's client ID.
        negate_biochem: If True and there is no usable data, return the flags
            as NaN instead of only `client_idcode`.

    Returns:
        A dict with `client_idcode` and, if there is usable data (or
        `negate_biochem` is set), a `smoking_status_<category>` entry per
        category.

    """
    features: dict[str, Any] = {"client_idcode": current_pat_client_id_code}

    if features_data.empty or _VALUE_COL not in features_data.columns:
        if negate_biochem:
            for suffix in SMOKING_CATEGORIES:
                features[f"{_SMOKING_TERM}_{suffix}"] = np.nan
        return features

    values = features_data[_VALUE_COL].dropna().astype(str)

    matched_any = pd.Series(False, index=values.index)
    for suffix, pattern in SMOKING_CATEGORIES.items():
        matches = values.str.contains(pattern, na=False)
        matched_any |= matches
        features[f"{_SMOKING_TERM}_{suffix}"] = int(matches.any())

    n_unmatched = int((~matched_any).sum())
    if n_unmatched:
        logger.info(
            "%d smoking status value(s) matched no category for %s",
            n_unmatched,
            current_pat_client_id_code,
        )

    return features


def search_smoking(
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
    config_obj: Any = None,
) -> pd.DataFrame:
    """Searches for CORE_SmokingStatus observations.

    Args:
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        client_id_codes: One client ID code or a list of them.
        observations_time_field: The timestamp field used for the date window.
        fields_override: Fields to use instead of the default `SMOKING_FIELDS`.
        start_year: Start year. Defaults to 1995.
        start_month: Start month. Defaults to 1.
        start_day: Start day. Defaults to 1.
        end_year: End year. Defaults to None (today).
        end_month: End month. Defaults to None (today).
        end_day: End day. Defaults to None (today).
        additional_custom_search_string: An extra query clause.
        client_idcode_term_name: The name of the client ID code field in the
            index.
        index_name: The Elasticsearch index to search.
        output_filename: Optional CSV file to load from or save to. Defaults to
            None (no caching). A cached file is returned as-is and is not keyed
            on patients, dates or fields, so only use it for a fixed query.
        overwrite: If True, search even if `output_filename` exists.
        config_obj: Configuration object containing root_path and proj_name.

    Returns:
        A DataFrame containing the raw smoking status observation data.

    Raises:
        ValueError: If the searcher or `client_id_codes` is None, or if the end
            date components are only partially provided.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_smoking",
            fallback="observations",
        )

    end_parts = (end_year, end_month, end_day)
    if all(part is None for part in end_parts):
        today = pd.Timestamp.now(tz="UTC")
        end_year, end_month, end_day = today.year, today.month, today.day
    elif any(part is None for part in end_parts):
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
        logger.debug("Loading existing smoking data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)

    if isinstance(client_id_codes, str):
        client_id_codes = [client_id_codes]

    start_year, start_month, start_day, end_year, end_month, end_day = (
        validate_input_dates(
            int(start_year),
            int(start_month),
            int(start_day),
            int(end_year),
            int(end_month),
            int(end_day),
        )
    )

    search_string = build_search_string(
        time_field=observations_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term=SEARCH_TERM,
    )

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=observations_time_field,
        fields_list=fields_override or SMOKING_FIELDS,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=client_idcode_term_name,
    )


def get_current_pat_smoking(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves CORE_SmokingStatus features for a patient within a date range.

    Fetches smoking status observations from a pre-loaded batch or by searching,
    then creates binary flags for whether the patient has a record of being a
    current smoker or a non-smoker (see `calculate_smoking_features`).

    Args:
        current_pat_client_id_code: The client ID code of the patient.
        target_date_range: The date range, in whatever form
            `get_start_end_year_month` accepts.
        pat_batch: The DataFrame containing patient data for batch mode.
        config_obj: Configuration object (`batch_mode`, `verbosity`,
            `observations_time_field`, `client_idcode_term_name`,
            `negate_biochem`).
        cohort_searcher_with_terms_and_search: The function for cohort searching.

    Returns:
        A single-row DataFrame of smoking status features. With no usable data,
        only `client_idcode` is returned, or NaN-filled flags if
        `config_obj.negate_biochem` is set.

    Raises:
        ValueError: If `config_obj` is None.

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
        description="Fetching smoking data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["smoking"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_smoking = pd.DataFrame()
        else:
            current_pat_smoking = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                observations_time_field,
            ).copy()
            # A batch may hold several patients; keep only this one.
            if "client_idcode" in current_pat_smoking.columns:
                current_pat_smoking = current_pat_smoking[
                    current_pat_smoking["client_idcode"].astype(str)
                    == str(current_pat_client_id_code)
                ]
    else:
        current_pat_smoking = search_smoking(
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
            "After smoking load: %d rows for %s",
            len(current_pat_smoking),
            current_pat_client_id_code,
        )

    features = calculate_smoking_features(
        prepare_smoking_data(current_pat_smoking),
        current_pat_client_id_code,
        negate_biochem=bool(getattr(config_obj, "negate_biochem", False)),
    )
    df_unique_filtered = pd.DataFrame({key: [val] for key, val in features.items()})

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered


get_smoking_features = get_current_pat_smoking
get_smoking = get_current_pat_smoking
