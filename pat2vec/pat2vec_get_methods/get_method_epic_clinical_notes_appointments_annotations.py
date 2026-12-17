import logging
import os
from collections.abc import Callable

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_annotation import calculate_pretty_name_count_features
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar

logger = logging.getLogger(__name__)


def search_epic_clinical_notes_appointments_annotations_data(
    cohort_searcher_with_terms_and_search: Callable | None = None,
    client_id_codes: str | list[str] | None = None,
    epic_clinical_notes_appointments_time_field: str = "updatetime",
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
    config_obj: object | None = None,
) -> pd.DataFrame:
    """Searches for Epic clinical notes appointments annotations data.

    This function fetches pre-annotated clinical notes data from Elasticsearch
    that has been annotated using MedCAT for named entities and concepts.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        epic_clinical_notes_appointments_time_field (str): The timestamp field for
            filtering annotations. Defaults to "updatetime".
        fields_override (Optional[List[str]]): A list of fields to override the
            default fields. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "epic_clinical_notes_appointments".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None (no caching).
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the raw annotation data with relevant
            fields from the Elasticsearch index.

    Raises:
        ValueError: If `cohort_searcher_with_terms_and_search` or `client_id_codes`
            is None.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_current_pat_epic_clinical_notes_appointments_annotations",
            fallback="epic_clinical_notes_appointments",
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
        logger.debug(
            "Loading existing epic_clinical_notes_appointments_annotations data from %s",
            output_filename,
        )
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)

    if isinstance(client_id_codes, str):
        client_id_codes = [client_id_codes]

    from pat2vec.util.parse_date import validate_input_dates

    start_year, start_month, start_day, end_yr, end_mon, end_dy = validate_input_dates(
        int(start_year),
        int(start_month),
        int(start_day),
        int(end_year),
        int(end_month),
        int(end_day),
    )

    from pat2vec.util.shared_search_impl import build_search_string, execute_search

    search_string = build_search_string(
        time_field=epic_clinical_notes_appointments_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term=None,
    )

    fields_to_use = [
        "client_idcode",
        epic_clinical_notes_appointments_time_field,
        "pretty_name",
        "cui",
        "document_Name",
        "id",
    ]
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=epic_clinical_notes_appointments_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def get_current_pat_epic_clinical_notes_appointments_annotations(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    epic_clinical_notes_appointments_annotations: pd.DataFrame | None = None,
    config_obj: object | None = None,
    t: object | None = None,
    cohort_searcher_with_terms_and_search: Callable | None = None,
    cat: object | None = None,
    pat_batch: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Retrieves and processes Epic clinical notes appointments annotations for a patient.

    This function filters a batch of pre-existing Epic clinical notes appointments annotations
    (produced using MedCAT text annotation) for a specific patient within a given
    date range. It then calculates count-based features from the 'pretty_name' of
    the annotations, producing an annotation vector suitable for downstream analysis.

    These annotations are generated by applying MedCAT to extract named entities and
    concepts from clinical notes appointments text, resulting in standardized annotations
    with pretty_name, cui (Concept Unique Identifier), and other metadata.

    Args:
        current_pat_client_id_code: The unique identifier for the patient.
        target_date_range: A tuple containing (start_date, end_date) defining
            the time period to filter annotations by.
        epic_clinical_notes_appointments_annotations: DataFrame containing Epic clinical notes appointments
            annotations for a batch of patients. Must be pre-annotated using MedCAT
            and contain 'document_UpdatedWhen' column for timestamp filtering,
            'pretty_name', 'cui' for feature extraction.
        config_obj: Configuration object with settings such as `verbosity` and
            `start_time`. Cannot be None.
        t: Optional progress bar object for updating status during processing.
            Defaults to None.
        cohort_searcher_with_terms_and_search: Placeholder for a cohort searcher
            function, unused in this implementation. Defaults to None.
        cat: The MedCAT object used for text annotation. This parameter is included
            for API consistency but may not be directly used if annotations are
            pre-computed. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the calculated annotation features
            for the specified patient. If no annotations are found, returns a
            DataFrame with only the 'client_idcode' column.

    Raises:
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    getattr(
        config_obj,
        "epic_clinical_notes_appointments_time_field",
        "updatetime",
    )

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.ANNOTATING_DOCS,
        description="annotations_epic_clinical_notes_appointments",
        t=t,
        config_obj=config_obj,
        n_docs_to_annotate=None,
        skip_if_disabled=["epic_clinical_notes_appointments_annotations"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        # Only use pat_batch if it's provided and non-empty with data
        # Otherwise keep the annotations that were passed in (from DB in testing mode)
        if pat_batch is not None and not pat_batch.empty:
            epic_clinical_notes_appointments_annotations = pat_batch

    if (
        epic_clinical_notes_appointments_annotations is None
        or epic_clinical_notes_appointments_annotations.empty
    ):
        current_pat_annotations = pd.DataFrame()
    else:
        time_column = getattr(
            config_obj,
            "epic_clinical_notes_appointments_time_field",
            "updatetime",
        )

        found_col = None
        if time_column not in epic_clinical_notes_appointments_annotations.columns:
            alternative_columns = [
                "updatetime",
                "basicobs_entered",
                "observationdocument_recordeddtm",
                "document_UpdatedWhen",
                "document_CreatedWhen",
            ]
            for alt_col in alternative_columns:
                if alt_col in epic_clinical_notes_appointments_annotations.columns:
                    found_col = alt_col
                    break

            if found_col and found_col != time_column:
                epic_clinical_notes_appointments_annotations = (
                    epic_clinical_notes_appointments_annotations.rename(
                        columns={found_col: time_column},
                    )
                )

        current_pat_annotations = filter_dataframe_by_timestamp(
            epic_clinical_notes_appointments_annotations,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            time_column,
            dropna=True,
        ).copy()

    if verbosity >= 1:
        logger.info(
            "After epic_clinical_notes_appointments_annotations load: %d rows for %s",
            len(current_pat_annotations),
            current_pat_client_id_code,
        )

    # Add required columns as scalars to maintain empty frame or existing column count
    required_columns = {
        "pretty_name": np.nan,
        "cui": np.nan,
        "document_Name": np.nan,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_annotations.columns:
            current_pat_annotations[col] = fill

    # Get all unique pretty names from the full batch for expected_names
    # This ensures even when filtered results are empty, we have consistent feature structure
    unique_pretty_names = None
    if (
        epic_clinical_notes_appointments_annotations is not None
        and not epic_clinical_notes_appointments_annotations.empty
        and "pretty_name" in epic_clinical_notes_appointments_annotations.columns
    ):
        unique_pretty_names = (
            epic_clinical_notes_appointments_annotations["pretty_name"]
            .dropna()
            .unique()
        )

    if not current_pat_annotations.empty:
        processed_annotations = calculate_pretty_name_count_features(
            current_pat_annotations,
            suffix="epic_clinical_notes_appointments",
            patient_id=current_pat_client_id_code,
            expected_names=unique_pretty_names,
        )
    else:
        # When filtered annotations are empty, return just client_idcode (no features)
        processed_annotations = pd.DataFrame(
            data=[current_pat_client_id_code],
            columns=["client_idcode"],
        )

    if verbosity >= 6:
        from IPython.display import display

        display(processed_annotations)

    return processed_annotations


get_epic_clinical_notes_appointments_annotations = (
    get_current_pat_epic_clinical_notes_appointments_annotations
)
