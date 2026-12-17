import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd
from tqdm import tqdm

from pat2vec.util.elasticsearch_index_config import (
    EPIC_CLINICAL_NOTES_APPOINTMENTS_FIELDS,
)
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)

_ID_FIELD = "document_PatientDurableKey"
_TIME_FIELD_ES = "document_UpdatedWhen"
_TIME_FIELD_DB = "updatetime"

_COLUMN_RENAMES = {
    "id": "document_guid",
    "document_Name": "document_description",
    "document_Content": "body_analysed",
    _ID_FIELD: "client_idcode",
}
# Epic timestamp fields that become `updatetime`.
_EPIC_TIME_COLUMNS = ("document_UpdatedWhen", "document_CreatedWhen")


def _standardise_columns(results: pd.DataFrame, time_field: str) -> pd.DataFrame:
    """Rename Epic column names to the names used elsewhere in the pipeline.

    Exactly one Epic timestamp column becomes `updatetime`: `time_field` if it
    is one of the Epic timestamp fields and present, otherwise the first of
    `document_UpdatedWhen` and `document_CreatedWhen` that is present. Other
    timestamp columns are left alone. A column is never renamed onto a name that
    already exists, so no duplicate column names are created.
    """
    rename = {
        old: new
        for old, new in _COLUMN_RENAMES.items()
        if old in results.columns and new not in results.columns
    }

    if _TIME_FIELD_DB not in results.columns:
        candidates = [
            c for c in (time_field, *_EPIC_TIME_COLUMNS) if c in _EPIC_TIME_COLUMNS
        ]
        time_source = next((c for c in candidates if c in results.columns), None)
        if time_source is not None:
            rename[time_source] = _TIME_FIELD_DB

    return results.rename(columns=rename)


def search_epic_clinical_notes_appointments(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    patient_durable_keys: str | list[str] | None = None,
    id_field_name: str = _ID_FIELD,
    time_field: str = _TIME_FIELD_ES,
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
    t: tqdm | None = None,
) -> pd.DataFrame:
    """Searches for Epic clinical notes related to appointments within a date range.

    The result's columns are standardised: the Epic timestamp becomes
    `updatetime`, and `id`, `document_Name`, `document_Content` and
    `document_PatientDurableKey` become `document_guid`, `document_description`,
    `body_analysed` and `client_idcode`. This also applies to a cached file.

    Args:
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        patient_durable_keys: One patient identifier or a list of them.
        id_field_name: The index field holding patient identifiers.
        time_field: The index timestamp field used for the date window.
        fields_override: Fields to use instead of the default
            `EPIC_CLINICAL_NOTES_APPOINTMENTS_FIELDS`.
        start_year: Start year. Defaults to 1995.
        start_month: Start month. Defaults to 1.
        start_day: Start day. Defaults to 1.
        end_year: End year. Defaults to None (today).
        end_month: End month. Defaults to None (today).
        end_day: End day. Defaults to None (today).
        additional_custom_search_string: An extra query clause.
        index_name: The Elasticsearch index to search.
        output_filename: Optional CSV file to load from or save to. Defaults to
            None (no caching). A cached file is returned as-is (apart from the
            column standardisation) and is not keyed on patients, dates or
            fields, so only use it for a fixed query.
        overwrite: If True, search even if `output_filename` exists.
        config_obj: Configuration object with root_path and proj_name for file
            paths and `start_time` for the progress bar. Optional.
        t: Optional tqdm progress bar updated while searching.

    Returns:
        A DataFrame of search results with standardised column names.

    Raises:
        ValueError: If the searcher or `patient_durable_keys` is None, or if the
            end date components are only partially provided.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_epic_clinical_notes_appointments",
            fallback="epic_clinical_notes_appointments",
        )

    end_parts = (end_year, end_month, end_day)
    if all(part is None for part in end_parts):
        today = pd.Timestamp.now(tz="UTC")
        end_year, end_month, end_day = today.year, today.month, today.day
    elif any(part is None for part in end_parts):
        msg = "end_year, end_month, and end_day must all be None or all be provided."
        raise ValueError(msg)

    if config_obj is not None:
        update_pbar(
            current_pat_client_id_code=(
                patient_durable_keys if isinstance(patient_durable_keys, str) else ""
            ),
            start_time=getattr(config_obj, "start_time", None),
            phase=ProgressBarPhase.BATCH_FETCH,
            description="Fetching Epic clinical notes appointments data",
            t=t,
            config_obj=config_obj,
        )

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
        logger.debug("Loading existing data from %s", output_filename)
        return _standardise_columns(pd.read_csv(output_filename), time_field)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if patient_durable_keys is None:
        msg = "patient_durable_keys cannot be None."
        raise ValueError(msg)

    if isinstance(patient_durable_keys, str):
        patient_durable_keys = [patient_durable_keys]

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
        time_field=time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=additional_custom_search_string,
    )

    results = execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=patient_durable_keys,
        time_field=time_field,
        fields_list=fields_override or EPIC_CLINICAL_NOTES_APPOINTMENTS_FIELDS,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=id_field_name,
    )

    return _standardise_columns(results, time_field)


def get_epic_clinical_notes_appointments(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    t: tqdm | None = None,
) -> pd.DataFrame:
    """Retrieves Epic clinical notes appointments features for a patient.

    Fetches the patient's notes from a pre-loaded batch or by searching, then
    creates one binary feature per distinct note description.

    Args:
        current_pat_client_id_code: The patient's client ID code.
        target_date_range: The date range, in whatever form
            `get_start_end_year_month` accepts.
        pat_batch: The DataFrame containing patient data for batch mode. Its
            time column is `updatetime`.
        config_obj: Configuration object (`batch_mode`, `verbosity`, ...).
        cohort_searcher_with_terms_and_search: The function for cohort searching,
            used when `batch_mode` is off.
        t: Optional progress bar passed to the search.

    Returns:
        A single-row DataFrame with `client_idcode` and one
        `epic_note_appt_name_<description>` column (value 1) per distinct
        description, with non-alphanumeric characters replaced by `_`. If there
        are no notes, only `client_idcode` is returned.

    Raises:
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)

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
                _TIME_FIELD_DB,
            ).copy()
    else:
        current_pat_raw = search_epic_clinical_notes_appointments(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            patient_durable_keys=current_pat_client_id_code,
            id_field_name=_ID_FIELD,
            time_field=_TIME_FIELD_ES,
            output_filename=None,
            config_obj=config_obj,
            t=t,
        )

    current_pat_raw = current_pat_raw.copy()

    if _ID_FIELD in current_pat_raw.columns and "client_idcode" not in current_pat_raw:
        current_pat_raw = current_pat_raw.rename(columns={_ID_FIELD: "client_idcode"})

    # A batch may hold several patients; keep only this one.
    if batch_mode and "client_idcode" in current_pat_raw.columns:
        current_pat_raw = current_pat_raw[
            current_pat_raw["client_idcode"].astype(str)
            == str(current_pat_client_id_code)
        ]

    if verbosity >= 1:
        logger.info(
            "After appointments load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    if "document_description" not in current_pat_raw.columns:
        current_pat_raw["document_description"] = np.nan

    feature_dict: dict[str, list[Any]] = {
        "client_idcode": [current_pat_client_id_code],
    }

    for name_val in current_pat_raw["document_description"].dropna().unique():
        sanitized_name = "".join(c if c.isalnum() else "_" for c in str(name_val))
        feature_dict[f"epic_note_appt_name_{sanitized_name}"] = [1]

    df_unique_filtered = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered
