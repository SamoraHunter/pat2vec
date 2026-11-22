import logging
from collections.abc import Callable

import numpy as np
import pandas as pd

from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_annotation import calculate_pretty_name_count_features
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar

logger = logging.getLogger(__name__)


def get_current_pat_annotations(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    batch_epr_docs_annotations: pd.DataFrame | None,
    config_obj: object | None = None,
    t: object | None = None,
    cohort_searcher_with_terms_and_search: Callable | None = None,
    cat: object | None = None,
) -> pd.DataFrame:
    """Retrieves and processes EPR document annotations for a patient.

    This function filters a batch of pre-existing EPR document annotations for a
    specific patient within a given date range. It then calculates count-based
    features from the 'pretty_name' of the annotations.

    Args:
        current_pat_client_id_code (str): The unique identifier for the patient.
        target_date_range (Tuple): A tuple containing the start and end dates for
            filtering annotations as (start_year, start_month, end_year, end_month).
            Used with config_obj to determine date range.
        batch_epr_docs_annotations (Optional[pd.DataFrame]): DataFrame containing
            EPR document annotations for a batch of patients. Can be None if no
            batch data is available.
        config_obj (Optional[object]): Configuration object with settings such as
            `batch_mode`, `verbosity`, `start_time`, and optionally
            `filter_arguments`. Required for determining processing behavior.
        t (Optional[object]): A progress bar object for updating status during
            processing. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): Optional callable
            search function for direct database queries. Currently unused but included
            for API consistency. Defaults to None.
        cat (Optional[object]): Optional MedCAT object for annotation processing.
            Currently unused but included for API consistency. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the calculated annotation features for
            the specified patient. Includes 'client_idcode' column and count-based
            features derived from 'pretty_name' values (e.g., epr_pretty_name_X).

    Raises:
        ValueError: If `config_obj` is None.
        TypeError: If `batch_epr_docs_annotations` is provided and is not a
            pandas DataFrame.

    Examples:
        >>> config = ConfigObject(batch_mode=True, verbosity=0)
        >>> result = get_current_pat_annotations(
        ...     current_pat_client_id_code="12345",
        ...     target_date_range=(2020, 1, 2021, 12),
        ...     batch_epr_docs_annotations=batch_df,
        ...     config_obj=config
        ... )

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    time_column = getattr(
        config_obj,
        "annotations_time_field",
        "updatetime",
    )

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.ANNOTATING_DOCS,
        description="annotations_epr",
        t=t,
        config_obj=config_obj,
        n_docs_to_annotate=None,
        skip_if_disabled=["annotations"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        if (
            batch_epr_docs_annotations is not None
            and not batch_epr_docs_annotations.empty
        ):
            current_pat_annotations = batch_epr_docs_annotations.copy()
        else:
            current_pat_annotations = pd.DataFrame()
    else:
        current_pat_annotations = pd.DataFrame()

    # Apply annotation filters if provided in config_obj
    if hasattr(config_obj, "filter_arguments") and config_obj.filter_arguments:
        from pat2vec.util.post_processing_annotations import filter_annot_dataframe2

        current_pat_annotations = filter_annot_dataframe2(
            current_pat_annotations,
            config_obj.filter_arguments,
        )

    # Add required columns as scalars to maintain empty frame or existing column count
    required_columns = {
        "pretty_name": np.nan,
        "cui": np.nan,
        time_column: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_annotations.columns:
            current_pat_annotations[col] = fill

    # Ensure 'datetime' column is always a proper datetime object
    if time_column in current_pat_annotations.columns:
        current_pat_annotations["datetime"] = pd.to_datetime(
            current_pat_annotations[time_column],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    # Get all unique pretty names from the full batch for expected_names
    # This ensures even when filtered results are empty, we have consistent feature structure
    unique_pretty_names = None
    if (
        batch_epr_docs_annotations is not None
        and not batch_epr_docs_annotations.empty
        and "pretty_name" in batch_epr_docs_annotations.columns
    ):
        unique_pretty_names = (
            batch_epr_docs_annotations["pretty_name"].dropna().unique()
        )

    # Filter the batch_epr_docs_annotations DataFrame based on the target_date_range
    if not current_pat_annotations.empty:
        # Standardize time column names to 'updatetime' for EPR document annotations
        if time_column not in current_pat_annotations.columns:
            time_columns_to_check = [
                ("basicobs_entered", time_column),
                ("observationdocument_recordeddtm", time_column),
                ("document_CreatedWhen", time_column),
                ("document_CollectedDate", time_column),
            ]
            for old_col, new_col in time_columns_to_check:
                if old_col in current_pat_annotations.columns:
                    current_pat_annotations = current_pat_annotations.rename(
                        columns={old_col: new_col},
                    )

        # Filter the dataframe based on the target date range
        filtered_batch_epr_docs_annotations = filter_dataframe_by_timestamp(
            current_pat_annotations,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            time_column,
            dropna=True,
        ).copy()
    else:
        filtered_batch_epr_docs_annotations = pd.DataFrame()

    if verbosity >= 1:
        logger.info(
            "After annotations load: %d rows for %s",
            len(filtered_batch_epr_docs_annotations),
            current_pat_client_id_code,
        )

    if not filtered_batch_epr_docs_annotations.empty:
        # Calculate pretty name count features for the filtered dataframe
        df_pat_target = calculate_pretty_name_count_features(
            filtered_batch_epr_docs_annotations,
            suffix="epr",
            patient_id=current_pat_client_id_code,
            expected_names=unique_pretty_names,
        )
    else:
        # When filtered annotations are empty, return just client_idcode (no features)
        df_pat_target = pd.DataFrame(
            data=[current_pat_client_id_code],
            columns=["client_idcode"],
        )

    if verbosity >= 6:
        from IPython.display import display

        display(df_pat_target)

    return df_pat_target


def get_current_pat_annotations_features(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: object | None = None,
    cohort_searcher_with_terms_and_search: Callable | None = None,
) -> pd.DataFrame:
    """Retrieves and processes EPR document annotations for a patient.

    This function is a wrapper around get_current_pat_annotations() that provides
    feature extraction capabilities. It filters pre-existing EPR document annotations
    for a specific patient within a given date range, and calculates count-based
    features from the 'pretty_name' of the annotations.

    Args:
        current_pat_client_id_code (str): The unique identifier for the patient.
        target_date_range (Tuple[int, int, int, int, int, int]): A tuple representing
            the target date range as (start_year, start_month, end_year, end_month,
            start_day, end_day).
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object containing batch_mode,
            verbosity, and other settings. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): Optional callable
            search function for direct database queries. Currently unused but included
            for API consistency. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the calculated annotation features for
            the specified patient. Includes 'client_idcode' column and count-based
            features derived from 'pretty_name' values (e.g., epr_pretty_name_X).

    Raises:
        ValueError: If `config_obj` is None.

    """
    return get_current_pat_annotations(
        current_pat_client_id_code=current_pat_client_id_code,
        target_date_range=target_date_range,
        batch_epr_docs_annotations=pat_batch,
        config_obj=config_obj,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
    )
