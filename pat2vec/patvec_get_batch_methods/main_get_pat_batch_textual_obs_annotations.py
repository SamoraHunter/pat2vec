import logging
import os
from typing import Any

_logger = logging.getLogger(__name__)


import pandas as pd

from pat2vec.util.helper_functions import get_df_from_db, save_annotations_to_db
from pat2vec.util.methods_annotation_get_pat_document_annotation_batch import (
    get_pat_batch_textual_obs_annotation_batch,
)
from pat2vec.util.methods_get import exist_check


def get_pat_batch_textual_obs_annotations(
    current_pat_client_id_code: str,
    config_obj: Any,
    cat: Any,
    t: Any,
    cohort_searcher_with_terms_and_search: Any | None = None,
) -> pd.DataFrame | None:
    """Retrieves or creates annotations for a patient's textual observation batch.

    This function checks if an annotation file for the patient's textual
    observations already exists. If so, it reads it. If not, it reads the raw
    observation batch, generates annotations using the provided MedCAT model,
    and saves the result.

    Args:
    ----
        current_pat_client_id_code: The patient's unique identifier.
        config_obj: The main configuration object.
        cat: The loaded MedCAT `CAT` object.
        t: The tqdm progress bar instance.

    Returns:
    -------
        A DataFrame containing the annotations for the patient's textual
        observations.

    """
    if config_obj.storage_backend == "database":
        table_name = "ann_textual_obs"
        schema_name = "annotations"

        if not config_obj.overwrite_stored_pat_observations:
            df = get_df_from_db(
                config_obj,
                schema_name,
                table_name,
                patient_ids=[current_pat_client_id_code],
                warn_on_missing=False,
            )
            if not df.empty:
                return df

    batch_textual_obs_document_path = os.path.join(
        config_obj.pre_textual_obs_document_batch_path,
        str(current_pat_client_id_code) + ".csv",
    )

    pre_textual_obs_annotation_batch_path = (
        config_obj.pre_textual_obs_annotation_batch_path
    )

    current_pat_document_annotation_batch_path = os.path.join(
        pre_textual_obs_annotation_batch_path,
        current_pat_client_id_code + ".csv",
    )

    if exist_check(current_pat_document_annotation_batch_path, config_obj=config_obj):
        # if annotation batch already created, read it

        batch_target = pd.read_csv(current_pat_document_annotation_batch_path)

    else:
        if config_obj.storage_backend == "database":
            # Use the helper function which handles table existence checks
            pat_batch = get_df_from_db(
                config_obj,
                "raw_data",
                "raw_textual_obs",
                patient_ids=[current_pat_client_id_code],
            )
        else:
            pat_batch = pd.read_csv(batch_textual_obs_document_path)

        if pat_batch.empty:
            return None

        # Use anonymized text column if available (original text may have been dropped after anonymization)
        text_columns = [
            "textualObs",
            "body_analysed",
            "free_text",
            "basicobs_value_analysed",
        ]
        for col in text_columns:
            if (
                f"{col}_anonymized" in pat_batch.columns
                and col not in pat_batch.columns
            ):
                _logger.info(
                    "Textual obs annotations - Renaming %s → %s",
                    f"{col}_anonymized",
                    col,
                )
                pat_batch = pat_batch.rename(
                    columns={f"{col}_anonymized": col},
                )

        pat_batch = pat_batch.dropna(subset=["textualObs"], axis=0)

        pat_batch = pat_batch[pat_batch["textualObs"] != ""]

        batch_target = get_pat_batch_textual_obs_annotation_batch(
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
                "ann_textual_obs",
                config_obj,
            )
        except Exception as e:
            _logger.critical(
                f"CRITICAL: Could not write annotations to DB for patient {current_pat_client_id_code}: {e}",
            )
            raise

    return batch_target
