"""
Venous thromboembolism (VTE) status observation extraction methods.

This module provides methods to extract and process CORE_VTE_STATUS observations from patient
records, mapping high/low bleeding risk categories to numeric values for analysis.

Key Functions:
    - search_vte(): Search for VTE status observations within a date range
    - get_vte_status(): Retrieve VTE status features for a patient
    - calculate_vte_features(): Generate numeric summary statistics from VTE observations

Notes:
    - Uses index: observations
    - Searches specifically for CORE_VTE_STATUS observation type
    - Default time window starts from 1995, ends at current date if not specified

"""

import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import VTE_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)

SEARCH_TERM = "CORE_VTE_STATUS"
VTE_TIME_FIELD = "observationdocument_recordeddtm"

_NAME_COL = "obscatalogmasteritem_displayname"
_VALUE_COL = "observation_valuetext_analysed"

# Only these two statuses are mapped; any other value is ignored (and logged).
# The mapped value is 1 for a high bleeding risk and 0 for a low one.
VTE_STATUS_MAP = {
    "High risk of VTE High risk of bleeding": 1,
    "High risk of VTE Low risk of bleeding": 0,
}
_VTE_TERM = "vte_status"
_VTE_STATS = ("mean", "median", "std", "max", "min", "n")


def search_vte(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    observations_time_field: str = VTE_TIME_FIELD,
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
    """Searches for CORE_VTE_STATUS observations.

    Args:
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        client_id_codes: One client ID code or a list of them.
        observations_time_field: The timestamp field used for the date window.
        fields_override: Fields to use instead of the default `VTE_FIELDS`.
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
        A DataFrame containing the raw VTE status observation data.

    Raises:
        ValueError: If the searcher or `client_id_codes` is None, or if the end
            date components are only partially provided.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_vte_status",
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
        logger.debug("Loading existing VTE data from %s", output_filename)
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
        fields_list=fields_override or VTE_FIELDS,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=client_idcode_term_name,
    )


def prepare_vte_data(raw_data: pd.DataFrame) -> pd.DataFrame:
    """Keeps only the CORE_VTE_STATUS rows.

    Args:
        raw_data: The raw observation data.

    Returns:
        A copy containing only rows whose display name is `SEARCH_TERM`.

    Raises:
        KeyError: If the display-name column is missing.
        ValueError: If `raw_data` is None or empty.

    """
    if raw_data is None or raw_data.empty:
        msg = "raw_data cannot be None or empty."
        raise ValueError(msg)
    if _NAME_COL not in raw_data.columns:
        msg = f"Missing required column: {_NAME_COL}"
        raise KeyError(msg)

    return raw_data[raw_data[_NAME_COL] == SEARCH_TERM].copy()


def calculate_vte_features(
    features_data: pd.DataFrame,
    current_pat_client_id_code: str,
    negate_biochem: bool = False,
) -> pd.DataFrame:
    """Generates numeric summary features from VTE observations.

    Maps the status strings in `VTE_STATUS_MAP` to 1 or 0 and summarises them
    (mean, median, std, max, min and count). Statuses not in the map are ignored,
    and the number ignored is logged.

    Args:
        features_data: The prepared VTE status data.
        current_pat_client_id_code: The patient's client ID.
        negate_biochem: If True and there are no usable values, return the
            feature columns filled with NaN instead of only `client_idcode`.

    Returns:
        A single-row DataFrame with `client_idcode` and, if there are usable
        values, the `vte_status_*` summary columns. `vte_status_std` is NaN for
        a single value.

    """
    features = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    values = pd.Series(dtype=float)
    if not features_data.empty and _VALUE_COL in features_data.columns:
        raw_values = features_data[_VALUE_COL]
        mapped = raw_values.map(VTE_STATUS_MAP)
        n_unmapped = int((mapped.isna() & raw_values.notna()).sum())
        if n_unmapped:
            logger.info(
                "Ignoring %d VTE status value(s) not in VTE_STATUS_MAP for %s",
                n_unmapped,
                current_pat_client_id_code,
            )
        values = mapped.dropna()

    if len(values) == 0:
        if negate_biochem:
            features = features.assign(
                **{f"{_VTE_TERM}_{stat}": np.nan for stat in _VTE_STATS},
            )
        return features

    return features.assign(
        **{
            f"{_VTE_TERM}_mean": values.mean(),
            f"{_VTE_TERM}_median": values.median(),
            f"{_VTE_TERM}_std": values.std() if len(values) >= 2 else np.nan,
            f"{_VTE_TERM}_max": values.max(),
            f"{_VTE_TERM}_min": values.min(),
            f"{_VTE_TERM}_n": len(values),
        },
    )


def get_vte_status(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves CORE_VTE_STATUS features for a patient within a date range.

    Fetches VTE status observations from a pre-loaded batch or by searching,
    maps the statuses to numeric values and computes summary statistics.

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
        A single-row DataFrame of VTE status features. With no usable data, only
        `client_idcode` is returned, or NaN-filled feature columns if
        `config_obj.negate_biochem` is set.

    Raises:
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None. Provide a valid configuration."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    observations_time_field = getattr(
        config_obj,
        "observations_time_field",
        VTE_TIME_FIELD,
    )

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching VTE data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["vte"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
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
            # A batch may hold several patients; keep only this one.
            if "client_idcode" in raw_data.columns:
                raw_data = raw_data[
                    raw_data["client_idcode"].astype(str)
                    == str(current_pat_client_id_code)
                ]
    else:
        raw_data = search_vte(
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
            "After VTE load: %d rows for %s",
            len(raw_data),
            current_pat_client_id_code,
        )

    if raw_data.empty:
        features_data = pd.DataFrame()
    else:
        raw_data = raw_data.copy()
        for col in (_NAME_COL, _VALUE_COL):
            if col not in raw_data.columns:
                raw_data[col] = np.nan
        features_data = prepare_vte_data(raw_data)

    features = calculate_vte_features(
        features_data,
        current_pat_client_id_code,
        negate_biochem=bool(getattr(config_obj, "negate_biochem", False)),
    )

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(features)
        except ImportError:
            pass

    return features


def get_vte_status_features(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Wrapper around `get_vte_status`, kept for callers that use this name.

    Args:
        current_pat_client_id_code: The patient's client ID.
        target_date_range: Passed unchanged to `get_vte_status`.
        pat_batch: The DataFrame containing patient data for batch mode.
        config_obj: Configuration object. Cannot be None.
        cohort_searcher_with_terms_and_search: The function for cohort searching.

    Returns:
        The patient's VTE status features, as returned by `get_vte_status`.

    Raises:
        ValueError: If `config_obj` is None.

    """
    return get_vte_status(
        current_pat_client_id_code,
        target_date_range,
        pat_batch,
        config_obj=config_obj,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
    )
