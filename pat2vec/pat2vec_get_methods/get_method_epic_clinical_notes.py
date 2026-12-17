from __future__ import annotations

import logging
from typing import Any

import pandas as pd

from pat2vec.util.elasticsearch_index_config import EPIC_CLINICAL_NOTES_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_epic_clinical_notes(
    cohort_searcher_with_terms_and_search=None,
    patient_durable_keys=None,
    id_field_name="document_PatientDurableKey",
    time_field="document_CreatedWhen",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str = 2025,
    end_month: int | str = 12,
    end_day: int | str = 12,
    additional_custom_search_string=None,
    index_name: str | None = None,
    output_filename: str | None = "epic_clinical_notes_results.csv",
    overwrite: bool = False,
    config_obj: object | None = None,
    t: Any | None = None,
):
    """Searches for Epic clinical notes data for patients within a date range.

    Args:
    ----
        cohort_searcher_with_terms_and_search: A callable function that performs
            the cohort search with terms and search string. Cannot be None.
        patient_durable_keys: Patient durable keys (DurableKey) to search for.
            Can be a single string or list of strings. Cannot be None.
        id_field_name: Name of the field containing the patient identifier.
            Defaults to "document_PatientDurableKey".
        time_field: Name of the field containing the timestamp for date filtering.
            Defaults to "document_CreatedWhen".
        fields_override: Optional list of field names to include in the search
            results. If None, uses EPIC_CLINICAL_NOTES_FIELDS defaults.
        start_year: Starting year for date range filtering. Defaults to 1995.
        start_month: Starting month for date range filtering. Defaults to 1.
        start_day: Starting day for date range filtering. Defaults to 1.
        end_year: Ending year for date range filtering. Defaults to 2025.
        end_month: Ending month for date range filtering. Defaults to 12.
        end_day: Ending day for date range filtering. Defaults to 12.
        additional_custom_search_string: Optional custom search string to append
            to the main search query.
        index_name: Name of the Elasticsearch index to search. Defaults to
            "epic_clinical_notes".
        output_filename: Optional filename to save results as CSV. If provided
            and file exists, will load existing data unless overwrite=True.
            Defaults to "epic_clinical_notes_results.csv".
        overwrite: If True, overwrites existing output file. Defaults to False.
        config_obj: Configuration object with `root_path` and `proj_name`
            attributes for constructing output path. Can be None.
        t: Optional tqdm progress bar instance for updating progress during search.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: DataFrame containing the search results matching the
            specified criteria. Columns depend on the fields searched.

    Raises:
    ------
        ValueError: If `cohort_searcher_with_terms_and_search` is None.
        ValueError: If `patient_durable_keys` is None.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_epic_clinical_notes",
            fallback="epic_clinical_notes",
        )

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

    fields_to_use = EPIC_CLINICAL_NOTES_FIELDS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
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


def get_epic_clinical_notes(
    current_pat_client_id_code,
    target_date_range,
    pat_batch,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
    t=None,
):
    """Retrieves epic_clinical_notes features for a patient within a date range.

    Args:
    ----
        current_pat_client_id_code: The unique identifier code for the patient
            to retrieve clinical notes data for.
        target_date_range: The date range tuple specifying the time period to
            search for clinical notes.
        pat_batch: DataFrame containing batched patient records. Used in batch
            mode to filter data by timestamp.
        config_obj: Configuration object with attributes like `batch_mode`,
            `verbosity`, and methods like `get_start_end_year_month`. Cannot
            be None.
        cohort_searcher_with_terms_and_search: Optional callable function for
            searching clinical notes when not in batch mode. Required when
            batch_mode=False.
        t: Optional progress bar instance for updating status during processing.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: DataFrame containing extracted features from clinical notes
            including binary flags for unique document names observed.
            Always includes 'client_idcode' column.

    Raises:
    ------
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    id_field_name = "document_PatientDurableKey"
    time_field = "document_CreatedWhen"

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
                time_field,
            )
    else:
        current_pat_raw = search_epic_clinical_notes(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            patient_durable_keys=current_pat_client_id_code,
            id_field_name=id_field_name,
            time_field=time_field,
            output_filename=None,
            config_obj=config_obj,
            t=t,
        )

    if verbosity >= 1:
        logger.info(
            "After clinical notes load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    if id_field_name in current_pat_raw.columns:
        current_pat_raw = current_pat_raw.rename(
            columns={id_field_name: "client_idcode"},
        )

    if "document_CreatedWhen" in current_pat_raw.columns:
        current_pat_raw["datetime"] = pd.to_datetime(
            current_pat_raw["document_CreatedWhen"],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    if len(current_pat_raw) == 0:
        return pd.DataFrame(feature_dict)

    for col_name, group_df in current_pat_raw.groupby("document_Name"):
        nan_count = group_df["client_idcode"].isna().sum()
        total_count = len(group_df)
        feature_dict[f"epic_note_{col_name}"] = [int(total_count - nan_count > 0)]

    df_unique_filtered = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered
