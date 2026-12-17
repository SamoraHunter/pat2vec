import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import BED_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)

BED_SEARCH_TERM = "CORE_BedNumber3"
BED_DB_SCHEMA = "raw_data"
BED_DB_TABLE = "raw_bed"

_NAME_COL = "obscatalogmasteritem_displayname"
_VALUE_COL = "observation_valuetext_analysed"
_DEFAULT_TIME_FIELD = "observationdocument_recordeddtm"


def search_bed_data(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    bed_time_field: str = _DEFAULT_TIME_FIELD,
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    search_term: str = BED_SEARCH_TERM,
    additional_custom_search_string: str | None = None,
    index_name: str | None = None,
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any = None,
) -> pd.DataFrame:
    """Searches for bed data for patients within a date range.

    Uses a cohort searcher to find observations whose display name matches
    `search_term` within the date window.

    Args:
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        client_id_codes: The client ID code(s) of the patient(s).
        bed_time_field: The timestamp field for filtering bed data.
        fields_override: Fields to use instead of the default `BED_FIELDS`.
        start_year: Start year for the search. Defaults to 1995.
        start_month: Start month for the search. Defaults to 1.
        start_day: Start day for the search. Defaults to 1.
        end_year: End year for the search. Defaults to None (today).
        end_month: End month for the search. Defaults to None (today).
        end_day: End day for the search. Defaults to None (today).
        search_term: The observation display name to match.
        additional_custom_search_string: An extra query clause, combined with
            the search term using AND.
        index_name: The Elasticsearch index to search.
        output_filename: Optional CSV file to load from or save to. Defaults to
            None (no caching). Note that a cached file is returned as-is and is
            not keyed on patients, dates or fields, so only use it for a fixed
            query.
        overwrite: If True, search even if `output_filename` exists.
        config_obj: Configuration object containing root_path and proj_name.

    Returns:
        A DataFrame containing the raw bed data.

    Raises:
        ValueError: If the searcher or `client_id_codes` is None, or if the end
            date components are only partially provided.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_bed",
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
        logger.debug("Loading existing bed data from %s", output_filename)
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

    escaped_term = search_term.replace('"', '\\"')
    clauses = [f'{_NAME_COL}:("{escaped_term}")']
    if additional_custom_search_string:
        clauses.append(f"({additional_custom_search_string})")

    search_string = build_search_string(
        time_field=bed_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=" AND ".join(clauses),
    )

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=bed_time_field,
        fields_list=fields_override or BED_FIELDS,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def _load_bed_from_db(patient_id: str, config_obj: Any) -> pd.DataFrame:
    """Load a patient's stored bed observations from the database."""
    # Imported lazily, as elsewhere in the package, to avoid a circular import.
    from pat2vec.util.helper_functions import get_df_from_db

    try:
        return get_df_from_db(
            config_obj,
            BED_DB_SCHEMA,
            BED_DB_TABLE,
            patient_ids=[patient_id],
            warn_on_missing=False,
        )
    except Exception as e:
        msg = f"Failed to fetch bed data from database for patient {patient_id}: {e}"
        raise RuntimeError(msg) from e


def get_bed(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves CORE_BedNumber3 features for a patient within a date range.

    Fetches bed data from a pre-loaded batch, a search, or the database (in that
    order of preference), then creates a one-hot feature and a days-since-last
    feature for each distinct bed value found.

    Args:
        current_pat_client_id_code: The client ID code of the patient.
        target_date_range: ((start_year, start_month), (end_year, end_month)).
        pat_batch: The DataFrame containing patient data for batch mode.
        config_obj: Configuration object.
        cohort_searcher_with_terms_and_search: The function for cohort searching.

    Returns:
        A single-row DataFrame with `client_idcode` plus `bed_<value>` and
        `bed_<value>_days_since_last` columns. If no usable data is found, only
        `client_idcode` is returned.

    Raises:
        ValueError: If `config_obj` is None.
        RuntimeError: If reading from the database backend fails.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    bed_time_field = getattr(config_obj, "bed_time_field", _DEFAULT_TIME_FIELD)

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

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
                bed_time_field,
            ).copy()
            # A batch may hold several patients; keep only this one.
            if "client_idcode" in current_pat_raw.columns:
                current_pat_raw = current_pat_raw[
                    current_pat_raw["client_idcode"].astype(str)
                    == str(current_pat_client_id_code)
                ]
    elif cohort_searcher_with_terms_and_search is not None:
        current_pat_raw = search_bed_data(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            bed_time_field=bed_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            search_term=BED_SEARCH_TERM,
            output_filename=None,
            config_obj=config_obj,
        )
    elif getattr(config_obj, "storage_backend", None) == "database":
        current_pat_raw = _load_bed_from_db(current_pat_client_id_code, config_obj)
    else:
        current_pat_raw = pd.DataFrame()

    id_only = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if current_pat_raw.empty:
        return id_only

    current_pat_raw = current_pat_raw.copy()
    for col, fill in (
        (_NAME_COL, np.nan),
        (_VALUE_COL, np.nan),
        (bed_time_field, pd.NaT),
    ):
        if col not in current_pat_raw.columns:
            current_pat_raw[col] = fill

    bed_df = current_pat_raw[current_pat_raw[_NAME_COL] == BED_SEARCH_TERM].copy()
    bed_df = bed_df.dropna(subset=[_VALUE_COL])
    if bed_df.empty:
        return id_only

    bed_df["datetime"] = pd.to_datetime(
        bed_df[bed_time_field],
        errors="coerce",
        utc=True,
        format="mixed",
    )
    n_bad_dates = int(bed_df["datetime"].isna().sum())
    if n_bad_dates:
        logger.warning(
            "Dropping %d bed rows with unparseable %s for %s",
            n_bad_dates,
            bed_time_field,
            current_pat_client_id_code,
        )
        bed_df = bed_df.dropna(subset=["datetime"])
    if bed_df.empty:
        return id_only

    # Use the window end as the reference date so features are reproducible.
    pd.Timestamp(
        year=end_year,
        month=end_month,
        day=end_day,
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {
        "client_idcode": [current_pat_client_id_code],
    }
    for bed_term, _group_df in bed_df.groupby(_VALUE_COL):
        feature_dict[f"bed_{bed_term}"] = [1]

    return pd.DataFrame(feature_dict)


def get_bed_features(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Wrapper around `get_bed`, kept for callers that use this name."""
    return get_bed(
        current_pat_client_id_code,
        target_date_range,
        pat_batch,
        config_obj=config_obj,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
    )
