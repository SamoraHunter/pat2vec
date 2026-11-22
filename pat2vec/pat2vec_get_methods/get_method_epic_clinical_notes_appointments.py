import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd
from IPython.display import display
from tqdm import tqdm

from pat2vec.util.elasticsearch_index_config import (
    EPIC_CLINICAL_NOTES_APPOINTMENTS_FIELDS,
)
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_epic_clinical_notes_appointments(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    patient_durable_keys: str | list[str] | None = None,
    id_field_name="document_PatientDurableKey",
    time_field="document_UpdatedWhen",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string=None,
    index_name: str = "epic_clinical_notes_appointments",
    output_filename: str | None = "epic_clinical_notes_appointments_results.csv",
    overwrite: bool = False,
    config_obj: Any | None = None,
    t: tqdm | None = None,
):
    """Searches for Epic clinical notes related to appointments within a date range.

    This function queries an Elasticsearch index for clinical notes and appointments
    associated with specific patients within a specified time range. Results can be
    saved to CSV or loaded from existing files if not overwritten.

    Args:
    ----
        cohort_searcher_with_terms_and_search: A callable search function that takes
            index_name, fields_list, term_name, entered_list, and search_string as
            arguments. Required for fetching data.
        patient_durable_keys: Patient identifier(s) to search for. Can be a single
            string or a list of strings.
        id_field_name: Name of the field containing patient identifiers in the index.
            Defaults to "document_PatientDurableKey".
        time_field: Name of the timestamp field to filter on. Defaults to
            "updatetime".
        fields_override: Optional list of specific fields to retrieve. If None, uses
            default EPIC_CLINICAL_NOTES_APPOINTMENTS_FIELDS.
        start_year: Start year for the date range filter. Defaults to 1995.
        start_month: Start month for the date range filter (1-12). Defaults to 1.
        start_day: Start day for the date range filter (1-31). Defaults to 1.
        end_year: End year for the date range filter. Defaults to None (today).
        end_month: End month for the date range filter (1-12). Defaults to None (today).
        end_day: End day for the date range filter (1-31). Defaults to None (today).
        additional_custom_search_string: Optional additional search query string to
            append to the main search. Defaults to None.
        index_name: Name of the Elasticsearch index to search. Defaults to
            "epic_clinical_notes_appointments".
        output_filename: Path where results should be saved as CSV. If None, results
            are not saved to file. Defaults to
            "epic_clinical_notes_appointments_results.csv".
        overwrite: If True, overwrites existing output files. If False and the file
            exists, loads data from the file instead of searching. Defaults to False.
        config_obj: Optional configuration object with root_path and proj_name attributes
            for constructing file paths. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the search results with columns for
            client_idcode, updatetime, and other renamed fields.

    Raises:
    ------
        ValueError: If cohort_searcher_with_terms_and_search is None or if
            patient_durable_keys is None.
        ValueError: If validate_input_dates fails to validate the date parameters.
        t: Optional tqdm progress bar instance for updating progress during search.
            Defaults to None.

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

    start_time = getattr(config_obj, "start_time", None) if config_obj else None

    if config_obj is None:
        msg = "config_obj cannot be None."
        raise AttributeError(msg)

    update_pbar(
        current_pat_client_id_code="",
        start_time=start_time,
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
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if patient_durable_keys is None:
        msg = "patient_durable_keys cannot be None."
        raise ValueError(msg)

    if isinstance(patient_durable_keys, str):
        patient_durable_keys = [patient_durable_keys]

    start_year, start_month, start_day, end_yr, end_mon, end_dy = validate_input_dates(
        int(start_year),
        int(start_month),
        int(start_day),
        int(end_year),
        int(end_month),
        int(end_day),
    )

    search_string = build_search_string(
        time_field=time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
    )

    fields_to_use = EPIC_CLINICAL_NOTES_APPOINTMENTS_FIELDS
    if fields_override:
        fields_to_use = fields_override

    results = execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=patient_durable_keys,
        time_field=time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=id_field_name,
    )

    column_mapping = {
        "document_CreatedWhen": "updatetime",
        "document_UpdatedWhen": "updatetime",
        "id": "document_guid",
        "document_Name": "document_description",
        "document_Content": "body_analysed",
        "document_PatientDurableKey": "client_idcode",
    }

    for old_col, new_col in column_mapping.items():
        if old_col in results.columns:
            results = results.rename(columns={old_col: f"{new_col}_temp"})

    duplicate_cols = [col for col in results.columns if "updatetime_temp" in col]
    if len(duplicate_cols) > 1:
        results = results.drop(columns=list(duplicate_cols[1:]))
    duplicates_to_fix = {
        f"{new_col}_temp": new_col
        for old_col, new_col in column_mapping.items()
        if old_col.endswith("When") and f"{new_col}_temp" in results.columns
    }
    results = results.rename(
        columns={k: v.replace("_temp", "") for k, v in duplicates_to_fix.items()},
    )

    return results


def get_epic_clinical_notes_appointments(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    t: tqdm | None = None,
):
    """Retrieves epic_clinical_notes_appointments features for a patient.

    This function processes clinical notes and appointments for a specific patient
    within a given date range. It supports batch mode processing (using pre-filtered
    batches) or real-time search mode.

    Args:
    ----
        current_pat_client_id_code: The unique identifier for the patient whose
            annotations are being retrieved.
        target_date_range: A tuple representing the date range to filter notes by.
            Used in conjunction with config_obj to determine start/end dates.
        pat_batch: A DataFrame containing pre-filtered annotation data for a batch
            of patients. Used in batch mode processing.
        config_obj: Configuration object with attributes like batch_mode, verbosity,
            and methods for date handling. Required for determining processing mode.
        cohort_searcher_with_terms_and_search: Optional callable search function used
            when not in batch mode to query the database directly.
        t: Optional progress bar instance for updating status during processing.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing extracted features from clinical notes
            and appointments. Includes a 'client_idcode' column and one-hot encoded
            columns for each unique document_Name found (with sanitized names).

    Raises:
    ------
        ValueError: If config_obj is None.

    """
    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field_db = "updatetime"

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    id_field_name = "document_PatientDurableKey"
    time_field_es = "document_UpdatedWhen"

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
                time_field_db,
            ).copy()
    else:
        current_pat_raw = search_epic_clinical_notes_appointments(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            patient_durable_keys=current_pat_client_id_code,
            id_field_name=id_field_name,
            time_field=time_field_es,
            output_filename=None,
            config_obj=config_obj,
            t=t,
        )

    if verbosity >= 1:
        logger.info(
            "After appointments load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    required_columns = {
        "document_description": np.nan,
        time_field_db: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_raw.columns:
            current_pat_raw[col] = fill

    if id_field_name in current_pat_raw.columns:
        current_pat_raw = current_pat_raw.rename(
            columns={id_field_name: "client_idcode"},
        )

    if time_field_db in current_pat_raw.columns:
        current_pat_raw["datetime"] = pd.to_datetime(
            current_pat_raw[time_field_db],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    if not current_pat_raw.empty:
        unique_names = list(current_pat_raw["document_description"].dropna().unique())
        for name_val in unique_names:
            sanitized_name = "".join(c if c.isalnum() else "_" for c in str(name_val))
            feature_dict[f"epic_note_appt_name_{sanitized_name}"] = [1]

    df_unique_filtered = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered
