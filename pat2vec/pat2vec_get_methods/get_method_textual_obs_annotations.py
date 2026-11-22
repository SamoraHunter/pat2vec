import logging
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_annotation import calculate_pretty_name_count_features
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar

logger = logging.getLogger(__name__)

_NAME_COL = "pretty_name"
_DEFAULT_TIME_FIELD = "basicobs_entered"
# Used, in this order, if the configured time field is missing from the data.
_TIME_FIELD_FALLBACKS = (
    "updatetime",
    "observationdocument_recordeddtm",
    "document_CreatedWhen",
    _DEFAULT_TIME_FIELD,
)


def get_current_pat_textual_obs_annotations(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    textual_obs_annotations: pd.DataFrame | None = None,
    config_obj: Any = None,
    t: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    cat: Any = None,
    pat_batch: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Retrieves count features from a patient's textual observation annotations.

    Selects the patient's rows from a pre-existing annotations DataFrame, keeps
    those inside the target date window, and computes count features from their
    `pretty_name` values.

    Args:
        current_pat_client_id_code: The unique identifier for the patient.
        target_date_range: The date range, in whatever form
            `get_start_end_year_month` accepts.
        textual_obs_annotations: Annotations for a batch of patients. Needs a
            `pretty_name` column and a time column (see `config_obj`). If a
            `client_idcode` column is present, only this patient's rows are
            used.
        config_obj: Configuration object (`verbosity`, `start_time`,
            `textual_obs_time_field`). Cannot be None.
        t: Optional progress bar object.
        cohort_searcher_with_terms_and_search: Unused. Kept for signature
            compatibility.
        cat: Unused. Kept for signature compatibility.
        pat_batch: Used as the annotations when `textual_obs_annotations` is
            None.

    Returns:
        A single-row DataFrame of annotation count features. If there are no
        annotations for the patient in the window, only `client_idcode` is
        returned.

    Raises:
        ValueError: If `config_obj` is None, or if both
            `textual_obs_annotations` and `pat_batch` are None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None. Please provide a valid configuration."
        raise ValueError(msg)

    source = (
        textual_obs_annotations if textual_obs_annotations is not None else pat_batch
    )
    if source is None:
        msg = (
            "textual_obs_annotations cannot be None. Please provide a valid DataFrame."
        )
        raise ValueError(msg)

    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(config_obj, "textual_obs_time_field", _DEFAULT_TIME_FIELD)

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.ANNOTATING_DOCS,
        description="annotations_textual_obs",
        t=t,
        config_obj=config_obj,
        n_docs_to_annotate=None,
    )

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    # Work on a copy so the caller's DataFrame is never modified.
    annotations = source.copy()

    # If the configured time field is missing, use the first fallback present.
    if time_field not in annotations.columns:
        for alt_col in _TIME_FIELD_FALLBACKS:
            if alt_col in annotations.columns:
                annotations = annotations.rename(columns={alt_col: time_field})
                break

    for col, fill in ((_NAME_COL, np.nan), (time_field, pd.NaT)):
        if col not in annotations.columns:
            annotations[col] = fill

    if verbosity >= 1:
        logger.info(
            "After textual_obs_annotations load: %d rows for %s",
            len(annotations),
            current_pat_client_id_code,
        )

    id_only = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    # Taken from the whole frame, before filtering to this patient and window, so
    # the helper is given the same expected names as before this fix.
    expected_names = list(annotations[_NAME_COL].dropna().unique())
    if not expected_names:
        return id_only

    if "client_idcode" in annotations.columns:
        annotations = annotations[
            annotations["client_idcode"].astype(str) == str(current_pat_client_id_code)
        ]

    if not annotations.empty:
        annotations = filter_dataframe_by_timestamp(
            annotations,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            time_field,
        ).copy()

    if annotations.empty:
        return id_only

    annotations["datetime"] = pd.to_datetime(
        annotations[time_field],
        errors="coerce",
        utc=True,
        format="mixed",
    )

    processed_annotations = calculate_pretty_name_count_features(
        annotations,
        suffix="textual_obs",
        patient_id=current_pat_client_id_code,
        expected_names=expected_names,
    )

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(processed_annotations)
        except ImportError:
            pass

    return processed_annotations


get_textual_obs_annotations = get_current_pat_textual_obs_annotations
