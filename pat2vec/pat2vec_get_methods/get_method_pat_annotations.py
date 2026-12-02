"""
EPR document annotation extraction methods.

This module provides methods to extract and process EPR (Electronic Patient Record) document
annotations, generating count features from annotation pretty_name values within a date window.

Key Functions:
    - get_current_pat_annotations(): Retrieve count features from patient's EPR annotations
    - get_current_pat_annotations_features(): Wrapper for get_current_pat_annotations

Notes:
    - Processes pre-loaded batch annotation data (not direct Elasticsearch search)
    - Uses updatetime as default time field with fallback to other timestamp fields
    - Supports optional filtering via config's filter_arguments parameter

"""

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
_DEFAULT_TIME_FIELD = "updatetime"
# Used, in this order, if the configured time column is missing from the data.
_TIME_FIELD_FALLBACKS = (
    "basicobs_entered",
    "observationdocument_recordeddtm",
    "document_CreatedWhen",
    "document_CollectedDate",
)


def _epr_annotation_features(
    patient_id: str,
    batch: pd.DataFrame | None,
    window: tuple[int, int, int, int, int, int],
    time_column: str,
    filter_arguments: Any,
) -> pd.DataFrame:
    """Count features for one patient's EPR annotations inside the date window."""
    id_only = pd.DataFrame({"client_idcode": [patient_id]})

    if batch is None or batch.empty:
        return id_only

    # Taken from the whole batch, before any filtering, so the helper always
    # sees the same expected names.
    expected_names = None
    if _NAME_COL in batch.columns:
        expected_names = batch[_NAME_COL].dropna().unique()

    # A batch may hold several patients; keep only this one.
    if "client_idcode" in batch.columns:
        annotations = batch[
            batch["client_idcode"].astype(str) == str(patient_id)
        ].copy()
    else:
        annotations = batch.copy()
    if annotations.empty:
        return id_only

    if filter_arguments:
        from pat2vec.util.post_processing_annotations import filter_annot_dataframe2

        annotations = filter_annot_dataframe2(annotations, filter_arguments)
        if annotations.empty:
            return id_only

    # If the configured time column is missing, use the first fallback present.
    # (Renaming only when it is missing avoids creating duplicate columns.)
    if time_column not in annotations.columns:
        for alt_col in _TIME_FIELD_FALLBACKS:
            if alt_col in annotations.columns:
                annotations = annotations.rename(columns={alt_col: time_column})
                break

    if time_column not in annotations.columns:
        logger.warning(
            "EPR annotations have no '%s' column or fallback; no features for %s",
            time_column,
            patient_id,
        )
        return id_only

    for col in (_NAME_COL, "cui"):
        if col not in annotations.columns:
            annotations[col] = np.nan

    start_year, start_month, end_year, end_month, start_day, end_day = window
    filtered = filter_dataframe_by_timestamp(
        annotations,
        start_year,
        start_month,
        end_year,
        end_month,
        start_day,
        end_day,
        time_column,
        dropna=True,
    ).copy()

    if filtered.empty:
        return id_only

    return calculate_pretty_name_count_features(
        filtered,
        suffix="epr",
        patient_id=patient_id,
        expected_names=expected_names,
    )


def get_current_pat_annotations(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    batch_epr_docs_annotations: pd.DataFrame | None,
    config_obj: Any = None,
    t: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    cat: Any = None,
) -> pd.DataFrame:
    """Retrieves count features from a patient's EPR document annotations.

    Selects the patient's rows from a pre-existing batch of annotations, applies
    the optional annotation filters from the config, keeps rows inside the
    target date window, and computes count features from their `pretty_name`
    values. The batch is used whatever `batch_mode` is set to.

    Args:
        current_pat_client_id_code: The unique identifier for the patient.
        target_date_range: The date range, in whatever form
            `get_start_end_year_month` accepts.
        batch_epr_docs_annotations: Annotations for a batch of patients, or None.
            If a `client_idcode` column is present, only this patient's rows are
            used.
        config_obj: Configuration object (`verbosity`, `start_time`,
            `annotations_time_field`, and optionally `filter_arguments`).
            Cannot be None.
        t: Optional progress bar object.
        cohort_searcher_with_terms_and_search: Unused. Kept for signature
            compatibility.
        cat: Unused. Kept for signature compatibility.

    Returns:
        A single-row DataFrame with `client_idcode` and count features derived
        from `pretty_name`. If the patient has no annotations in the window,
        only `client_idcode` is returned.

    Raises:
        ValueError: If `config_obj` is None.
        TypeError: If `batch_epr_docs_annotations` is neither None nor a
            DataFrame.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)
    if batch_epr_docs_annotations is not None and not isinstance(
        batch_epr_docs_annotations,
        pd.DataFrame,
    ):
        msg = "batch_epr_docs_annotations must be a pandas DataFrame or None."
        raise TypeError(msg)

    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    time_column = getattr(config_obj, "annotations_time_field", _DEFAULT_TIME_FIELD)
    filter_arguments = getattr(config_obj, "filter_arguments", None)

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

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    df_pat_target = _epr_annotation_features(
        current_pat_client_id_code,
        batch_epr_docs_annotations,
        (start_year, start_month, end_year, end_month, start_day, end_day),
        time_column,
        filter_arguments,
    )

    if verbosity >= 1:
        logger.info(
            "After annotations: %d feature column(s) for %s",
            len(df_pat_target.columns),
            current_pat_client_id_code,
        )

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_pat_target)
        except ImportError:
            pass

    return df_pat_target


def get_current_pat_annotations_features(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Wrapper around `get_current_pat_annotations` that takes the batch as `pat_batch`.

    Args:
        current_pat_client_id_code: The unique identifier for the patient.
        target_date_range: Passed unchanged to `get_current_pat_annotations`.
        pat_batch: The annotations DataFrame for batch mode.
        config_obj: Configuration object. Cannot be None.
        cohort_searcher_with_terms_and_search: Unused. Kept for signature
            compatibility.

    Returns:
        The patient's annotation features, as returned by
        `get_current_pat_annotations`.

    Raises:
        ValueError: If `config_obj` is None.
        TypeError: If `pat_batch` is neither None nor a DataFrame.

    """
    return get_current_pat_annotations(
        current_pat_client_id_code=current_pat_client_id_code,
        target_date_range=target_date_range,
        batch_epr_docs_annotations=pat_batch,
        config_obj=config_obj,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
    )
