"""
Body Mass Index (BMI) extraction methods.

This module provides methods to extract and process BMI, height, and weight observations from
patient records, including clinical threshold flags for healthy/overweight/obese categories.

Key Functions:
    - search_bmi_observations(): Search for BMI/height/weight observations within date range
    - get_bmi_features(): Retrieve BMI features with clinical threshold flags
    - calculate_bmi_features(): Calculate statistical and clinical features from measurements

Notes:
    - Uses index: observations (BMI_FIELDS configuration)
    - Searches for OBS BMI Calculation, OBS Height, and OBS Weight observation types
    - Clinical thresholds: normal 18.5-24.9, overweight >24.9, obese >30

"""

import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import BMI_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)

BMI_OBS_NAME = "OBS BMI Calculation"
HEIGHT_OBS_NAME = "OBS Height"
WEIGHT_OBS_NAME = "OBS Weight"
_BMI_OBS_NAMES = (BMI_OBS_NAME, HEIGHT_OBS_NAME, WEIGHT_OBS_NAME)

BMI_HIGH_THRESHOLD = 24.9
BMI_LOW_THRESHOLD = 18.5
BMI_EXTREME_THRESHOLD = 30

_NAME_COL = "obscatalogmasteritem_displayname"
_VALUE_COL = "observation_valuetext_analysed"
_DEFAULT_TIME_FIELD = "observationdocument_recordeddtm"


def search_bmi_observations(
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
    index_name: str | None = None,
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any = None,
) -> pd.DataFrame:
    """Searches for BMI, weight and height observations within a date range.

    Only observations whose display name is one of `OBS BMI Calculation`,
    `OBS Height` or `OBS Weight` are requested from the index.

    Args:
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        client_id_codes: One client ID code or a list of them.
        observations_time_field: The timestamp field used for the date window.
        fields_override: Fields to use instead of the default `BMI_FIELDS`.
        start_year: Start year. Defaults to 1995.
        start_month: Start month. Defaults to 1.
        start_day: Start day. Defaults to 1.
        end_year: End year. Defaults to None (today).
        end_month: End month. Defaults to None (today).
        end_day: End day. Defaults to None (today).
        additional_custom_search_string: An extra query clause, combined with
            the display-name filter using AND.
        index_name: The Elasticsearch index to search.
        output_filename: Optional CSV file to load from or save to. Defaults to
            None (no caching). A cached file is returned as-is and is not keyed
            on patients, dates or fields, so only use it for a fixed query.
        overwrite: If True, search even if `output_filename` exists.
        config_obj: Configuration object containing root_path and proj_name.

    Returns:
        A DataFrame containing the raw observations with the requested fields.

    Raises:
        ValueError: If the searcher or `client_id_codes` is None, or if the end
            date components are only partially provided.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_bmi_features",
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
        logger.debug("Loading existing BMI data from %s", output_filename)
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

    names = " OR ".join(f'"{name}"' for name in _BMI_OBS_NAMES)
    clauses = [f"({_NAME_COL}:({names}))"]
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
        additional_custom_search_string=" AND ".join(clauses),
        search_filter_term=None,
    )

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=observations_time_field,
        fields_list=fields_override or BMI_FIELDS,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def _summarise_observations(
    df: pd.DataFrame,
    prefix: str,
    reference_date: pd.Timestamp,
    *,
    bmi_flags: bool = False,
) -> dict[str, list[Any]]:
    """Build the feature columns for one observation type.

    Expects `_VALUE_COL` to be numeric and a tz-aware `datetime` column. Rows
    missing either are ignored. Returns an empty dict if no valid rows remain.
    """
    cleaned = df.dropna(subset=[_VALUE_COL, "datetime"])
    n_obs = len(cleaned)
    if n_obs == 0:
        return {}

    values = cleaned[_VALUE_COL]
    mean_val = values.mean()
    median_val = values.median()
    min_val = values.min()
    max_val = values.max()
    std_val = values.std() if n_obs >= 2 else np.nan

    ordered = cleaned.sort_values(by="datetime", kind="stable")
    latest_date = ordered["datetime"].iloc[-1]
    earliest_date = ordered["datetime"].iloc[0]

    features: dict[str, list[Any]] = {
        f"{prefix}_mean": [mean_val],
        f"{prefix}_median": [median_val],
        f"{prefix}_std": [std_val],
        f"{prefix}_max": [max_val],
        f"{prefix}_min": [min_val],
        f"{prefix}_most-recent": [ordered[_VALUE_COL].iloc[-1]],
        f"{prefix}_earliest-test": [ordered[_VALUE_COL].iloc[0]],
        f"{prefix}_days-since-last-test": [
            max(0, (reference_date - latest_date).days),
        ],
    }

    days_between = (latest_date - earliest_date).days

    if bmi_flags:
        features[f"{prefix}_high"] = [int(median_val > BMI_HIGH_THRESHOLD)]
        features[f"{prefix}_low"] = [int(median_val < BMI_LOW_THRESHOLD)]
        features[f"{prefix}_extreme"] = [int(median_val > BMI_EXTREME_THRESHOLD)]
        if n_obs >= 2:
            # In-sample flags: only meaningful for patients with many readings.
            features[f"{prefix}_contains-extreme-low"] = [
                int(min_val < mean_val - 3 * std_val),
            ]
            features[f"{prefix}_contains-extreme-high"] = [
                int(max_val > mean_val + 3 * std_val),
            ]
            features[f"{prefix}_days-between-first-last"] = [days_between]
    elif n_obs >= 2:
        features[f"{prefix}_days-between-first-last"] = [days_between]

    return features


def get_bmi_features(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    config_obj: Any = None,
) -> pd.DataFrame:
    """Retrieves BMI, height and weight features for a patient in a date range.

    Fetches the observations from a pre-loaded batch or by searching, then
    computes summary statistics, recency and span features for each of BMI,
    height and weight. BMI also gets clinical threshold flags. Days-since-last
    values are measured from the end of the window, not the wall clock.

    Args:
        current_pat_client_id_code: The client ID code of the patient.
        target_date_range: ((start_year, start_month), (end_year, end_month)).
        pat_batch: The DataFrame containing patient data for batch mode.
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        config_obj: Configuration object (`batch_mode`, `verbosity`,
            `observations_time_field`).

    Returns:
        A single-row DataFrame with `client_idcode` and the feature columns. If
        no usable observations are found, only `client_idcode` is returned.

    Raises:
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(config_obj, "observations_time_field", _DEFAULT_TIME_FIELD)

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_bmi = pd.DataFrame()
        else:
            current_pat_bmi = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                time_field,
            ).copy()
            # A batch may hold several patients; keep only this one.
            if "client_idcode" in current_pat_bmi.columns:
                current_pat_bmi = current_pat_bmi[
                    current_pat_bmi["client_idcode"].astype(str)
                    == str(current_pat_client_id_code)
                ]
    else:
        current_pat_bmi = search_bmi_observations(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=time_field,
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
            "After BMI load: %d rows for %s",
            len(current_pat_bmi),
            current_pat_client_id_code,
        )

    id_only = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if current_pat_bmi.empty:
        return id_only

    current_pat_bmi = current_pat_bmi.copy()
    for col, fill in (
        (_NAME_COL, np.nan),
        (_VALUE_COL, np.nan),
        (time_field, pd.NaT),
    ):
        if col not in current_pat_bmi.columns:
            current_pat_bmi[col] = fill

    current_pat_bmi = current_pat_bmi[
        current_pat_bmi[_NAME_COL].isin(_BMI_OBS_NAMES)
    ].copy()
    if current_pat_bmi.empty:
        return id_only

    current_pat_bmi[_VALUE_COL] = pd.to_numeric(
        current_pat_bmi[_VALUE_COL],
        errors="coerce",
    )
    current_pat_bmi["datetime"] = pd.to_datetime(
        current_pat_bmi[time_field],
        errors="coerce",
        utc=True,
        format="mixed",
    )
    n_bad_dates = int(
        (
            current_pat_bmi["datetime"].isna() & current_pat_bmi[_VALUE_COL].notna()
        ).sum(),
    )
    if n_bad_dates:
        logger.warning(
            "Ignoring %d BMI-related rows with unparseable %s for %s",
            n_bad_dates,
            time_field,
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
    for obs_name, prefix, bmi_flags in (
        (BMI_OBS_NAME, "bmi", True),
        (HEIGHT_OBS_NAME, "height", False),
        (WEIGHT_OBS_NAME, "weight", False),
    ):
        feature_dict.update(
            _summarise_observations(
                current_pat_bmi[current_pat_bmi[_NAME_COL] == obs_name],
                prefix,
                reference_date,
                bmi_flags=bmi_flags,
            ),
        )

    df_unique_filtered = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered


def calculate_bmi_features(
    bmi_sample: pd.DataFrame,
    term_prefix: str = "bmi",
    negate_biochem: bool = False,
) -> dict[str, float]:
    """Calculate simple summary features from BMI, weight or height values.

    This is a standalone helper and is not used by `get_bmi_features`. Its
    output is a subset of that function's: no recency or span features, and
    max/min only for BMI and weight.

    Args:
        bmi_sample: DataFrame with an `observation_valuetext_analysed` column.
            Non-numeric values are ignored.
        term_prefix: Prefix for the feature names (`bmi`, `weight`, `height`).
        negate_biochem: If True and no numeric values are available, return the
            expected feature names with NaN values instead of an empty dict.

    Returns:
        A dict of features: mean, median and std, plus high/low/extreme flags
        and max/min for BMI, or max/min for weight.

    """
    features: dict[str, float] = {}

    values = pd.Series(dtype=float)
    if _VALUE_COL in bmi_sample.columns:
        values = pd.to_numeric(bmi_sample[_VALUE_COL], errors="coerce").dropna()

    if len(values) > 0:
        features[f"{term_prefix}_mean"] = values.mean()
        features[f"{term_prefix}_median"] = values.median()
        features[f"{term_prefix}_std"] = values.std()

        if term_prefix == "bmi":
            median_val = values.median()
            features[f"{term_prefix}_high"] = int(median_val > BMI_HIGH_THRESHOLD)
            features[f"{term_prefix}_low"] = int(median_val < BMI_LOW_THRESHOLD)
            features[f"{term_prefix}_extreme"] = int(median_val > BMI_EXTREME_THRESHOLD)
            features[f"{term_prefix}_max"] = values.max()
            features[f"{term_prefix}_min"] = values.min()
        elif term_prefix == "weight":
            features[f"{term_prefix}_max"] = values.max()
            features[f"{term_prefix}_min"] = values.min()

    elif negate_biochem:
        names = [
            f"{term_prefix}_mean",
            f"{term_prefix}_median",
            f"{term_prefix}_std",
        ]
        if term_prefix == "bmi":
            names.extend(
                [
                    f"{term_prefix}_high",
                    f"{term_prefix}_low",
                    f"{term_prefix}_extreme",
                    f"{term_prefix}_max",
                    f"{term_prefix}_min",
                ],
            )
        elif term_prefix == "weight":
            names.extend([f"{term_prefix}_max", f"{term_prefix}_min"])

        for name in names:
            features[name] = np.nan

    return features
