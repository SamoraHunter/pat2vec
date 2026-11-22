import logging
from collections.abc import Callable
from typing import Any

import pandas as pd

from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_annotation import calculate_pretty_name_count_features
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar

logger = logging.getLogger(__name__)

_NAME_COL = "pretty_name"
_DEFAULT_TIME_FIELD = "observationdocument_recordeddtm"


def _annotation_features(
    patient_id: str,
    annotations: pd.DataFrame | None,
    window: tuple[int, int, int, int, int, int],
    time_field: str,
) -> pd.DataFrame:
    """Count features for one patient's annotations inside the date window."""
    id_only = pd.DataFrame({"client_idcode": [patient_id]})

    if annotations is None or annotations.empty:
        return id_only

    # Taken from the whole batch, before filtering to this patient and window,
    # so the helper always sees the same expected names.
    expected_names = None
    if _NAME_COL in annotations.columns:
        expected_names = annotations[_NAME_COL].dropna().unique()

    # A batch may hold several patients; keep only this one.
    if "client_idcode" in annotations.columns:
        annotations = annotations[
            annotations["client_idcode"].astype(str) == str(patient_id)
        ]
        if annotations.empty:
            return id_only

    if time_field not in annotations.columns:
        msg = (
            f"Annotations have no '{time_field}' column to filter by "
            f"(columns: {list(annotations.columns)})."
        )
        raise ValueError(msg)

    start_year, start_month, end_year, end_month, start_day, end_day = window
    filtered = filter_dataframe_by_timestamp(
        annotations,
        start_year,
        start_month,
        end_year,
        end_month,
        start_day,
        end_day,
        time_field,
        dropna=True,
    ).copy()

    if filtered.empty:
        return id_only

    return calculate_pretty_name_count_features(
        filtered,
        suffix="mct",
        patient_id=patient_id,
        expected_names=expected_names,
    )


def get_current_pat_annotations_mrc_cs(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    batch_mct_docs_annotations: pd.DataFrame | None,
    config_obj: Any = None,
    t: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    cat: Any = None,
) -> pd.DataFrame:
    """Retrieves count features from a patient's MRC document annotations.

    Selects the patient's rows from a pre-existing batch of annotations, keeps
    those inside the target date window, and computes count features from their
    `pretty_name` values.

    Args:
        current_pat_client_id_code: The unique identifier for the patient.
        target_date_range: The date range, in whatever form
            `get_start_end_year_month` accepts.
        batch_mct_docs_annotations: Annotations for a batch of patients. Needs a
            `pretty_name` column and the configured time column. If a
            `client_idcode` column is present, only this patient's rows are used.
        config_obj: Configuration object (`verbosity`, `start_time`,
            `annotations_time_field`). Cannot be None.
        t: Optional progress bar object.
        cohort_searcher_with_terms_and_search: Unused. Kept for signature
            compatibility.
        cat: Unused. Kept for signature compatibility.

    Returns:
        A single-row DataFrame of annotation count features. If the patient has
        no annotations in the window, only `client_idcode` is returned.

    Raises:
        ValueError: If `config_obj` is None, or if the annotations lack the
            configured time column.

    """
    if config_obj is None:
        msg = (
            "config_obj cannot be None. Please provide a valid configuration. "
            "(get_current_pat_annotations_mrc_cs)"
        )
        raise ValueError(msg)

    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(config_obj, "annotations_time_field", _DEFAULT_TIME_FIELD)

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.ANNOTATING_DOCS,
        description="annotations_mrc_cs",
        t=t,
        config_obj=config_obj,
        n_docs_to_annotate=None,
    )

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    df_pat_target = _annotation_features(
        current_pat_client_id_code,
        batch_mct_docs_annotations,
        (start_year, start_month, end_year, end_month, start_day, end_day),
        time_field,
    )

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_pat_target)
        except ImportError:
            pass

    return df_pat_target
