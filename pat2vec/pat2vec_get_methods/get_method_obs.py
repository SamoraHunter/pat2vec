import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_lab_results import (
    search_epic_lab_results,
)
from pat2vec.util.elasticsearch_index_config import OBS_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)

_NAME_COL = "obscatalogmasteritem_displayname"
_VALUE_COL = "observation_valuetext_analysed"
_DEFAULT_TIME_FIELD = "observationdocument_recordeddtm"

# Forms passed through to `get_start_end_year_month`: nested (year, month)
# pairs, a flat 6-tuple, or a (year, month, day) 3-tuple.
DateRange = (
    tuple[tuple[int, int], tuple[int, int]]
    | tuple[int, int, int, int, int, int]
    | tuple[int, int, int]
)


def search_obs_data(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    observations_time_field: str = _DEFAULT_TIME_FIELD,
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
    config_obj: Any = None,
    search_term: str | None = None,
) -> pd.DataFrame:
    """Searches for observation data within a date range.

    Args:
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        client_id_codes: One client ID code or a list of them.
        observations_time_field: The timestamp field used for the date window.
        fields_override: Fields to use instead of the default `OBS_FIELDS`.
        start_year: Start year. Defaults to 1995.
        start_month: Start month. Defaults to 1.
        start_day: Start day. Defaults to 1.
        end_year: End year. Defaults to None (today).
        end_month: End month. Defaults to None (today).
        end_day: End day. Defaults to None (today).
        additional_custom_search_string: An extra query clause, combined with
            the other clauses using AND.
        index_name: The Elasticsearch index to search.
        output_filename: Optional CSV file to load from or save to. Defaults to
            None (no caching). A cached file is returned as-is and is not keyed
            on patients, dates, fields or search term, so only use it for a
            fixed query.
        overwrite: If True, search even if `output_filename` exists.
        config_obj: Configuration object containing root_path and proj_name.
        search_term: If given, only request observations whose display name
            matches this term. Defaults to None (all observations).

    Returns:
        A DataFrame containing the raw observation data.

    Raises:
        ValueError: If the searcher or `client_id_codes` is None, or if the end
            date components are only partially provided.

    """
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
        logger.debug("Loading existing observation data from %s", output_filename)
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

    clauses = []
    if search_term:
        escaped_term = search_term.replace('"', '\\"')
        clauses.append(f'({_NAME_COL}:("{escaped_term}"))')
    if additional_custom_search_string:
        clauses.append(f"({additional_custom_search_string})")

    search_string = build_search_string(
        time_field=observations_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=" AND ".join(clauses) or None,
        search_filter_term=None,
    )

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=observations_time_field,
        fields_list=fields_override or OBS_FIELDS,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def _summarise_observation(
    df: pd.DataFrame,
    prefix: str,
    reference_date: pd.Timestamp,
) -> dict[str, list[Any]]:
    """Build the feature columns for one observation type.

    Expects `_VALUE_COL` to be numeric and a tz-aware `datetime` column. Rows
    missing either are ignored. Returns an empty dict if no valid rows remain.
    The std, span and extreme-value features are only present for two or more
    readings.
    """
    cleaned = df.dropna(subset=[_VALUE_COL, "datetime"])
    n_obs = len(cleaned)
    if n_obs == 0:
        return {}

    values = cleaned[_VALUE_COL]
    mean_val = values.mean()
    min_val = values.min()
    max_val = values.max()

    ordered = cleaned.sort_values(by="datetime", kind="stable")
    latest_date = ordered["datetime"].iloc[-1]
    earliest_date = ordered["datetime"].iloc[0]

    mode_result = values.mode()

    features: dict[str, list[Any]] = {
        f"{prefix}_mean": [mean_val],
        f"{prefix}_min": [min_val],
        f"{prefix}_max": [max_val],
        f"{prefix}_num-tests": [n_obs],
        f"{prefix}_most-recent": [ordered[_VALUE_COL].iloc[-1]],
        f"{prefix}_earliest-test": [ordered[_VALUE_COL].iloc[0]],
        f"{prefix}_days-since-last-test": [
            max(0, (reference_date - latest_date).days),
        ],
        f"{prefix}_median": [values.median()],
        f"{prefix}_mode": [mode_result.iloc[0] if not mode_result.empty else np.nan],
    }

    if n_obs >= 2:
        std_val = values.std()
        features[f"{prefix}_std"] = [std_val]
        features[f"{prefix}_days-between-first-last"] = [
            (latest_date - earliest_date).days,
        ]
        # In-sample flags: only meaningful for patients with many readings.
        features[f"{prefix}_contains-extreme-low"] = [
            int(min_val < mean_val - 3 * std_val),
        ]
        features[f"{prefix}_contains-extreme-high"] = [
            int(max_val > mean_val + 3 * std_val),
        ]

    return features


def get_current_pat_obs(
    current_pat_client_id_code: str,
    target_date_range: DateRange,
    pat_batch: pd.DataFrame,
    search_term: str,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    config_obj: Any = None,
) -> pd.DataFrame:
    """Extracts features for one observation type from a patient's observations.

    Selects the patient's observations whose display name equals `search_term`
    within the date window, then computes numeric summaries. Days-since-last
    values are measured from the end of the window, not the wall clock.

    Args:
        current_pat_client_id_code: The patient's client ID code.
        target_date_range: Passed unchanged to `get_start_end_year_month`. See
            `DateRange` for the accepted forms; that function defines the exact
            element order and how days are resolved.
        pat_batch: DataFrame of observation records, used in batch mode.
        search_term: The observation display name to extract features for.
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        config_obj: Configuration object (`batch_mode`, `verbosity`,
            `obs_time_field`, `main_options`).

    Returns:
        A single-row DataFrame with `client_idcode` and feature columns prefixed
        with `search_term`. If no matching data is found, only `client_idcode`
        is returned.

    Raises:
        ValueError: If `config_obj` is None or `search_term` is empty.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)
    if not search_term:
        msg = "search_term cannot be empty."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    obs_time_field = getattr(config_obj, "obs_time_field", _DEFAULT_TIME_FIELD)

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching observation data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["obs"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_obs = pd.DataFrame()
        else:
            current_pat_obs = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                obs_time_field,
            ).copy()
            # A batch may hold several patients; keep only this one.
            if "client_idcode" in current_pat_obs.columns:
                current_pat_obs = current_pat_obs[
                    current_pat_obs["client_idcode"].astype(str)
                    == str(current_pat_client_id_code)
                ]
    else:
        current_pat_obs = search_obs_data(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=obs_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            output_filename=None,
            config_obj=config_obj,
            search_term=search_term,
        )

    if verbosity >= 1:
        logger.info(
            "After observation load: %d rows for %s",
            len(current_pat_obs),
            current_pat_client_id_code,
        )

    main_options = getattr(config_obj, "main_options", None) or {}
    if main_options.get("epic_lab_results", False):
        if verbosity >= 1:
            logger.info("Fetching Epic Lab Results for observations.")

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
                    "document_CollectedDate": obs_time_field,
                    "document_Name": _NAME_COL,
                    "document_Fields.valueText": _VALUE_COL,
                },
            ).reindex(columns=[_NAME_COL, _VALUE_COL, obs_time_field])
            epic_lab_data = epic_lab_data[epic_lab_data[_NAME_COL] == search_term]

            if not epic_lab_data.empty:
                if current_pat_obs.empty:
                    current_pat_obs = epic_lab_data.copy()
                else:
                    current_pat_obs = pd.concat(
                        [current_pat_obs, epic_lab_data],
                        ignore_index=True,
                    )

    id_only = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    current_pat_obs = current_pat_obs.copy()
    for col, fill in (
        (_NAME_COL, np.nan),
        (_VALUE_COL, np.nan),
        (obs_time_field, pd.NaT),
    ):
        if col not in current_pat_obs.columns:
            current_pat_obs[col] = fill

    term_obs = current_pat_obs[current_pat_obs[_NAME_COL] == search_term].copy()
    if term_obs.empty:
        return id_only

    term_obs[_VALUE_COL] = pd.to_numeric(term_obs[_VALUE_COL], errors="coerce")
    term_obs["datetime"] = pd.to_datetime(
        term_obs[obs_time_field],
        errors="coerce",
        utc=True,
        format="mixed",
    )
    n_bad_dates = int(
        (term_obs["datetime"].isna() & term_obs[_VALUE_COL].notna()).sum(),
    )
    if n_bad_dates:
        logger.warning(
            "Ignoring %d '%s' rows with unparseable %s for %s",
            n_bad_dates,
            search_term,
            obs_time_field,
            current_pat_client_id_code,
        )

    # Use the window end as reference date so features are reproducible.
    reference_date = pd.Timestamp(
        year=end_year,
        month=end_month,
        day=end_day,
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {
        "client_idcode": [current_pat_client_id_code],
    }
    feature_dict.update(_summarise_observation(term_obs, search_term, reference_date))

    df_unique_filtered = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered


def get_obs_features(
    current_pat_client_id_code: str,
    target_date_range: DateRange,
    pat_batch: pd.DataFrame,
    search_term: str,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves observation features for a patient within a date range.

    Thin wrapper around `get_current_pat_obs`; it differs only in argument
    order (`config_obj` comes before the searcher).

    Args:
        current_pat_client_id_code: The client ID code of the patient.
        target_date_range: Passed unchanged to `get_current_pat_obs`. See
            `DateRange` for the accepted forms.
        pat_batch: DataFrame of observation records, used in batch mode.
        search_term: The observation display name to extract features for.
        config_obj: Configuration object.
        cohort_searcher_with_terms_and_search: The function for cohort searching.

    Returns:
        A single-row DataFrame of observation features for the patient.

    Raises:
        ValueError: If `config_obj` is None or `search_term` is empty.

    """
    return get_current_pat_obs(
        current_pat_client_id_code=current_pat_client_id_code,
        target_date_range=target_date_range,
        pat_batch=pat_batch,
        search_term=search_term,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        config_obj=config_obj,
    )
