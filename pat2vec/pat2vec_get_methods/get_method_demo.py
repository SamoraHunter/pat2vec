"""
Patient demographics extraction methods.

This module provides methods to extract patient demographic information including
age, gender, ethnicity, and other baseline characteristics from electronic health
record systems.

Key Functions:
    - search_demographics(): Search for demographic data within a date range
    - get_demo_data(): Retrieve and process demographics data for multiple patients
    - process_demographics_data(): Reduce demographics to most recent record per patient
    - get_current_pat_demographics(): Get latest demographic record with temporal filtering
    - get_demographics3(): Batch retrieve demographics for multiple patients

Notes:
    - Uses index: epr_documents (Epic demographics)
    - Demographic data is typically static but may be updated across encounters
    - Default time window starts from 1995, ends at current date if not specified

"""

import logging
import os
from collections.abc import Callable
from typing import Any

import pandas as pd

from pat2vec.pat2vec_search.cogstack_search_methods import (
    cohort_searcher_with_terms_and_search as _default_cohort_searcher,
)
from pat2vec.util.elasticsearch_index_config import DEMOGRAPHICS_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.ethnicity_abstractor import EthnicityAbstractor
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.pre_processing import calculate_age_append, demo_to_latest
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)

_DEFAULT_TIME_FIELD = "updatetime"
_DEFAULT_ETHNICITY_COL = "Ethnicity"


def _maybe_display(df: pd.DataFrame) -> None:
    """Display a frame if IPython is available; otherwise do nothing."""
    try:
        from IPython.display import display
    except ImportError:
        return
    display(df)


def _filter_to_patient(df: pd.DataFrame, patient_id: str) -> pd.DataFrame:
    """Keep only one patient's rows, if the frame has a `client_idcode` column."""
    if "client_idcode" not in df.columns:
        return df
    return df[df["client_idcode"].astype(str) == str(patient_id)]


def _config_date_window(config: Any) -> tuple[int, int, int, int, int, int]:
    """Read the global date window from config, defaulting the end to today.

    Returns (start_year, start_month, start_day, end_year, end_month, end_day).
    """
    start = (
        getattr(config, "global_start_year", 1995),
        getattr(config, "global_start_month", 1),
        getattr(config, "global_start_day", 1),
    )
    end = (
        getattr(config, "global_end_year", None),
        getattr(config, "global_end_month", None),
        getattr(config, "global_end_day", None),
    )
    if any(part is None for part in end):
        today = pd.Timestamp.now(tz="UTC")
        end = (today.year, today.month, today.day)
    return tuple(int(part) for part in (*start, *end))  # type: ignore[return-value]


def search_demographics(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    demographics_time_field: str = _DEFAULT_TIME_FIELD,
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
    """Searches for demographics data for patients within a date range.

    Args:
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        client_id_codes: One client ID code or a list of them.
        demographics_time_field: The timestamp field used for the date window.
        fields_override: Fields to use instead of the default
            `DEMOGRAPHICS_FIELDS`.
        start_year: Start year. Defaults to 1995.
        start_month: Start month. Defaults to 1.
        start_day: Start day. Defaults to 1.
        end_year: End year. Defaults to None (today).
        end_month: End month. Defaults to None (today).
        end_day: End day. Defaults to None (today).
        additional_custom_search_string: An extra query clause.
        index_name: The Elasticsearch index to search.
        output_filename: Optional CSV file to load from or save to. Defaults to
            None (no caching). A cached file is returned as-is and is not keyed
            on patients, dates or fields, so only use it for a fixed query.
        overwrite: If True, search even if `output_filename` exists.
        config_obj: Configuration object containing root_path and proj_name.

    Returns:
        A DataFrame containing the raw demographics data.

    Raises:
        ValueError: If the searcher or `client_id_codes` is None, or if the end
            date components are only partially provided.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_demo",
            fallback="epr_documents",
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
        logger.debug("Loading existing demographics data from %s", output_filename)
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
        time_field=demographics_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=additional_custom_search_string,
    )

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=demographics_time_field,
        fields_list=fields_override or DEMOGRAPHICS_FIELDS,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def get_demographics_data(
    pat2vec_obj: Any,
    pat_list: list[str],
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves and processes demographics data for a list of patients.

    The date window comes from the config's `global_*` attributes, with a start
    of 1995-01-01 and an end of today when they are absent.

    Args:
        pat2vec_obj: The pat2vec object holding `config_obj`.
        pat_list: List of patient IDs.
        cohort_searcher_with_terms_and_search: The search function. Defaults to
            the package's CogStack searcher.

    Returns:
        Processed demographics data, reduced to each patient's latest record
        with age appended. If nothing is found, a frame with an empty
        `client_idcode` column.

    Raises:
        ValueError: If `pat2vec_obj` is None.
        AttributeError: If `pat2vec_obj` has no `config_obj`.

    """
    if pat2vec_obj is None:
        msg = "pat2vec_obj cannot be None."
        raise ValueError(msg)
    if not hasattr(pat2vec_obj, "config_obj"):
        msg = "pat2vec_obj must have a config_obj attribute."
        raise AttributeError(msg)

    config = pat2vec_obj.config_obj
    searcher = cohort_searcher_with_terms_and_search or _default_cohort_searcher

    start_year, start_month, start_day, end_year, end_month, end_day = (
        validate_input_dates(*_config_date_window(config))
    )
    search_string = build_search_string(
        time_field=_DEFAULT_TIME_FIELD,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=None,
    )

    results = searcher(
        index_name=resolve_index_name(
            "get_demographics_data",
            fallback="epr_documents",
        ),
        fields_list=DEMOGRAPHICS_FIELDS,
        term_name=getattr(config, "client_idcode_term_name", "client_idcode"),
        entered_list=pat_list,
        search_string=search_string,
    )

    if results.empty:
        return pd.DataFrame({"client_idcode": []})

    results = demo_to_latest(results)
    results = calculate_age_append(results)

    if getattr(config, "ethnicity_abstractor_enabled", False):
        results = EthnicityAbstractor.abstractEthnicity(
            results,
            getattr(config, "ethnicity_column", _DEFAULT_ETHNICITY_COL),
        )

    return results


def process_demographics_data(
    demo_dataframe: pd.DataFrame,
    patlist: list[str],
    time_field: str = _DEFAULT_TIME_FIELD,
) -> pd.DataFrame:
    """Reduce demographics data to the most recent record per patient.

    Args:
        demo_dataframe: The raw demographics dataframe.
        patlist: List of patient IDs to process.
        time_field: Column used to decide which record is most recent. If it is
            missing, the first record per patient in input order is kept.

    Returns:
        One row per patient in `patlist` (in `patlist` order, duplicates
        removed). Patients with no data get a row containing only
        `client_idcode`.

    """
    patients = list(dict.fromkeys(patlist))
    id_only = pd.DataFrame({"client_idcode": patients})

    if (
        demo_dataframe.empty
        or not patients
        or "client_idcode" not in demo_dataframe.columns
    ):
        return id_only

    filtered = demo_dataframe[demo_dataframe["client_idcode"].isin(patients)]
    if filtered.empty:
        return id_only

    if time_field in filtered.columns:
        recorded = pd.to_datetime(
            filtered[time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )
        filtered = filtered.assign(_recorded=recorded).sort_values(
            by="_recorded",
            ascending=False,
            kind="stable",
            na_position="last",
        )
        filtered = filtered.drop(columns="_recorded")

    latest = filtered.drop_duplicates(subset="client_idcode", keep="first")
    return id_only.merge(latest, on="client_idcode", how="left")


def _demographic_features(
    demo_df: pd.DataFrame,
    patient_id: str,
    time_field: str,
    ethnicity_col: str,
    reference_date: pd.Timestamp,
) -> pd.DataFrame:
    """Build one patient's features: days since each ethnicity value was recorded."""
    id_only = pd.DataFrame({"client_idcode": [patient_id]})

    if demo_df.empty or ethnicity_col not in demo_df.columns:
        return id_only
    if time_field not in demo_df.columns:
        return id_only

    recorded = pd.to_datetime(
        demo_df[time_field],
        errors="coerce",
        utc=True,
        format="mixed",
    )
    valid = pd.DataFrame({"value": demo_df[ethnicity_col], "datetime": recorded})
    valid = valid.dropna(subset=["value"])

    n_bad_dates = int(valid["datetime"].isna().sum())
    if n_bad_dates:
        logger.warning(
            "Ignoring %d demographics rows with unparseable %s for %s",
            n_bad_dates,
            time_field,
            patient_id,
        )

    latest_by_value = (
        valid.dropna(subset=["datetime"]).groupby("value")["datetime"].max()
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [patient_id]}
    for value, latest in latest_by_value.items():
        feature_dict[f"{value}_days-since-last"] = [
            max(0, (reference_date - latest).days),
        ]

    return pd.DataFrame(feature_dict)


def get_current_pat_demographics(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    config_obj: Any = None,
) -> pd.DataFrame:
    """Retrieves demographics features for a patient.

    Fetches the patient's demographics records from a pre-loaded batch or by
    searching, then returns, for each distinct ethnicity value recorded, the
    number of days from that value's latest record to the end of the window.

    Args:
        current_pat_client_id_code: The client ID code of the patient.
        target_date_range: ((start_year, start_month), (end_year, end_month)).
        pat_batch: The DataFrame containing patient data for batch mode.
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        config_obj: Configuration object (`batch_mode`, `verbosity`,
            `demographics_time_field`, `ethnicity_column`).

    Returns:
        A single-row DataFrame with `client_idcode` and one
        `<value>_days-since-last` column per ethnicity value found. If there is
        no usable data, only `client_idcode` is returned.

    Raises:
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(config_obj, "demographics_time_field", _DEFAULT_TIME_FIELD)
    ethnicity_col = getattr(config_obj, "ethnicity_column", _DEFAULT_ETHNICITY_COL)

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_demo = pd.DataFrame()
        else:
            current_pat_demo = _filter_to_patient(
                filter_dataframe_by_timestamp(
                    pat_batch,
                    start_year,
                    start_month,
                    end_year,
                    end_month,
                    start_day,
                    end_day,
                    time_field,
                ),
                current_pat_client_id_code,
            ).copy()
    else:
        current_pat_demo = search_demographics(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            demographics_time_field=time_field,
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
            "After demographics load: %d rows for %s",
            len(current_pat_demo),
            current_pat_client_id_code,
        )

    # Use the window end as reference date so features are reproducible.
    reference_date = pd.Timestamp(
        year=end_year,
        month=end_month,
        day=end_day,
        tz="UTC",
    )

    features = _demographic_features(
        current_pat_demo,
        current_pat_client_id_code,
        time_field,
        ethnicity_col,
        reference_date,
    )

    if verbosity >= 6:
        _maybe_display(features)

    return features


def get_demographics3(
    patlist: list[str],
    target_date_range: tuple,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None,
    config_obj: Any = None,
) -> pd.DataFrame:
    """Gets demographics features for a list of patients in one search.

    Runs a single search for all patients, then builds each patient's features
    from their own rows. Unlike `get_current_pat_demographics`, it never
    searches per patient, whatever `config_obj.batch_mode` is.

    Args:
        patlist: List of patient IDs.
        target_date_range: The date range, in whatever form
            `get_start_end_year_month` accepts.
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        config_obj: Configuration object (`verbosity`,
            `demographics_time_field`, `ethnicity_column`, and so on).

    Returns:
        One row per patient, in `patlist` order, as produced by
        `get_current_pat_demographics`.

    Raises:
        ValueError: If `config_obj` or the searcher is None, or if `patlist` is
            empty.

    """
    if config_obj is None:
        msg = "config_obj cannot be None. Please provide a valid configuration."
        raise ValueError(msg)
    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if len(patlist) == 0:
        msg = "patlist cannot be empty."
        raise ValueError(msg)

    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(config_obj, "demographics_time_field", _DEFAULT_TIME_FIELD)
    ethnicity_col = getattr(config_obj, "ethnicity_column", _DEFAULT_ETHNICITY_COL)

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    demo_data = search_demographics(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=patlist,
        demographics_time_field=time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        output_filename=None,
        config_obj=config_obj,
    )

    if not demo_data.empty and time_field in demo_data.columns:
        demo_data = filter_dataframe_by_timestamp(
            demo_data,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            time_field,
        ).copy()

    demo_by_patient: dict[str, pd.DataFrame] = {}
    if not demo_data.empty and "client_idcode" in demo_data.columns:
        demo_by_patient = {
            str(pid): group for pid, group in demo_data.groupby("client_idcode")
        }

    reference_date = pd.Timestamp(
        year=end_year,
        month=end_month,
        day=end_day,
        tz="UTC",
    )

    all_features = [
        _demographic_features(
            demo_by_patient.get(str(pat_id), pd.DataFrame()),
            pat_id,
            time_field,
            ethnicity_col,
            reference_date,
        )
        for pat_id in patlist
    ]
    processed_demo = pd.concat(all_features, ignore_index=True)

    if verbosity >= 6:
        _maybe_display(processed_demo)

    return processed_demo
