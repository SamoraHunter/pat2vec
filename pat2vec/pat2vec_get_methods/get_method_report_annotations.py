import logging
from collections.abc import Callable

import pandas as pd

from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_annotation import calculate_pretty_name_count_features
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar

logger = logging.getLogger(__name__)


def get_current_pat_report_annotations(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    report_annotations: pd.DataFrame | None,
    config_obj: object | None = None,
    t: object | None = None,
    cohort_searcher_with_terms_and_search: Callable | None = None,
    cat: object | None = None,
) -> pd.DataFrame:
    """Retrieves and processes report annotations for a patient.

    This function filters a batch of pre-existing report annotations for a
    specific patient within a given date range. It then calculates count-based
    features from the 'pretty_name' of the annotations.

    Args:
        current_pat_client_id_code (str): The unique identifier for the patient.
        target_date_range (Tuple): The date range to filter annotations by.
        report_annotations (Optional[pd.DataFrame]): DataFrame containing
            report annotations for a batch of patients.
        config_obj (Optional[object]): Configuration object with settings such as
            `verbosity` and `start_time`. Defaults to None.
        t (Optional[object]): A progress bar object for updating status. Defaults
            to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): Placeholder
            for a cohort searcher function, unused in this implementation.
            Defaults to None.
        cat (Optional[object]): Placeholder for a MedCAT object, unused in this
            implementation. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the calculated annotation features
            for the specified patient. If no annotations are found, a DataFrame
            with only the 'client_idcode' is returned.

    Raises:
        ValueError: If `config_obj` is None or missing required attributes.
        AttributeError: If config_obj attributes cannot be retrieved.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    verbosity = getattr(config_obj, "verbosity", 0)
    reports_time_field = getattr(config_obj, "reports_time_field", "updatetime")
    start_time = getattr(config_obj, "start_time", None)

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.ANNOTATING_DOCS,
        description="annotations_report",
        t=t,
        config_obj=config_obj,
        skip_if_disabled=["annotations_reports"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if report_annotations is not None:
        time_column = reports_time_field

        if time_column not in report_annotations.columns:
            alternative_columns = [
                "basicobs_entered",
                "observationdocument_recordeddtm",
                "document_CreatedWhen",
                "updatetime",
            ]
            found_col = None
            for alt_col in alternative_columns:
                if alt_col in report_annotations.columns:
                    found_col = alt_col
                    break

            if found_col and found_col != time_column:
                report_annotations = report_annotations.rename(
                    columns={found_col: time_column},
                )

        filtered_report_annotations = filter_dataframe_by_timestamp(
            report_annotations,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            time_column,
            dropna=True,
        )
    else:
        filtered_report_annotations = pd.DataFrame()

    if verbosity >= 1 and report_annotations is not None:
        logger.info(
            "After report_annotations load: %d rows for %s",
            len(filtered_report_annotations),
            current_pat_client_id_code,
        )

    unique_pretty_names = None
    if (
        report_annotations is not None
        and not report_annotations.empty
        and "pretty_name" in report_annotations.columns
    ):
        all_values = report_annotations["pretty_name"].unique()
        unique_pretty_names = [
            v for v in all_values if pd.notna(v) and str(v).strip() != ""
        ]

    feature_df = calculate_pretty_name_count_features(
        filtered_report_annotations,
        suffix="reports",
        patient_id=current_pat_client_id_code,
        expected_names=unique_pretty_names,
    )

    if config_obj.verbosity >= 6:
        from IPython.display import display

        display(feature_df)

    return feature_df
