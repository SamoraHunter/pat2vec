import logging
import os
from typing import Any

_logger = logging.getLogger(__name__)


import pandas as pd

from pat2vec.util.helper_functions import get_df_from_db, save_annotations_to_db
from pat2vec.util.methods_annotation_get_pat_document_annotation_batch import (
    get_pat_document_annotation_batch_reports,
)
from pat2vec.util.methods_get import exist_check


def get_pat_batch_reports_docs_annotations(
    current_pat_client_id_code: str,
    config_obj: Any,
    cat: Any,
    t: Any,
    cohort_searcher_with_terms_and_search: Any | None = None,
) -> pd.DataFrame | None:
    """Retrieves or creates annotations for a patient's reports batch.

    This function checks if an annotation file for the patient's reports
    already exists. If so, it reads it. If not, it reads the raw reports
    batch, generates annotations using the provided MedCAT model, and saves
    the result.

    Args:
    ----
        current_pat_client_id_code: The patient's unique identifier.
        config_obj: The main configuration object.
        cat: The loaded MedCAT `CAT` object.
        t: The tqdm progress bar instance.

    Returns:
    -------
        A DataFrame containing the annotations for the patient's reports.

    """
    if config_obj.storage_backend == "database":
        table_name = "ann_reports"
        schema_name = "annotations"

        if not config_obj.overwrite_stored_pat_docs:
            df = get_df_from_db(
                config_obj,
                schema_name,
                table_name,
                patient_ids=[current_pat_client_id_code],
                warn_on_missing=False,
            )
            if not df.empty:
                return df

    batch_reports_target_path_report = os.path.join(
        config_obj.pre_document_batch_path_reports,
        str(current_pat_client_id_code) + ".csv",
    )

    pre_document_annotation_batch_path_reports = (
        config_obj.pre_document_annotation_batch_path_reports
    )

    current_pat_document_annotation_batch_path = os.path.join(
        pre_document_annotation_batch_path_reports,
        current_pat_client_id_code + ".csv",
    )

    if exist_check(current_pat_document_annotation_batch_path, config_obj=config_obj):
        batch_target = pd.read_csv(current_pat_document_annotation_batch_path)
    else:
        if config_obj.storage_backend == "database":
            # Use the helper function which handles table existence checks
            pat_batch = get_df_from_db(
                config_obj,
                "raw_data",
                "raw_reports",
                patient_ids=[current_pat_client_id_code],
            )
        else:
            pat_batch = pd.read_csv(batch_reports_target_path_report)

        if pat_batch.empty:
            return None

        # Use anonymized text column if available (original text may have been dropped after anonymization)
        text_columns = ["body_analysed", "textualObs", "basicobs_value_analysed"]
        for col in text_columns:
            if (
                f"{col}_anonymized" in pat_batch.columns
                and col not in pat_batch.columns
            ):
                pat_batch = pat_batch.rename(
                    columns={f"{col}_anonymized": col},
                )

        # Standardize column names: check for original ES columns and rename to standardized names
        # If data came from DB or file, it may still have original ES column names (document_Content instead of body_analysed)
        column_aliases = {
            "body_analysed": ["document_Content"],
            "updatetime": ["document_CreatedWhen"],
            "document_guid": ["id"],
        }
        for std_col, es_cols in column_aliases.items():
            # If standardized col doesn't exist but one of the original ES cols does, rename it
            if std_col not in pat_batch.columns:
                for es_col in es_cols:
                    if es_col in pat_batch.columns:
                        pat_batch = pat_batch.rename(columns={es_col: std_col})
                        break

        # composite of textual obs and value analysed concat
        valid_columns = [
            c for c in ["body_analysed", "updatetime"] if c in pat_batch.columns
        ]
        if valid_columns:
            pat_batch = pat_batch.dropna(subset=valid_columns, axis=0)
        batch_target = get_pat_document_annotation_batch_reports(
            current_pat_client_id_code=current_pat_client_id_code,
            pat_batch=pat_batch,
            cat=cat,
            config_obj=config_obj,
            t=t,
        )

    should_store = (
        config_obj.store_pat_batch_docs or config_obj.overwrite_stored_pat_docs
    )
    if (
        should_store
        and config_obj.storage_backend == "database"
        and isinstance(batch_target, pd.DataFrame)
        and not batch_target.empty
    ):
        try:
            save_annotations_to_db(
                batch_target,
                current_pat_client_id_code,
                "ann_reports",
                config_obj,
            )
        except Exception as e:
            _logger.critical(
                f"CRITICAL: Could not write annotations to DB for patient {current_pat_client_id_code}: {e}",
            )
            raise

    return batch_target
