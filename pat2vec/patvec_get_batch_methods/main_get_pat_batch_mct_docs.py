import logging
import os
from typing import Any

_logger = logging.getLogger(__name__)

import pandas as pd

from pat2vec.util.clinical_note_splitter import split_and_append_chunks
from pat2vec.util.elasticsearch_index_config import OBS_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_methods import apply_data_type_mct_docs_filters
from pat2vec.util.helper_functions import (
    get_df_from_db,
    save_raw_patient_batch,
)
from pat2vec.util.methods_get import exist_check


def get_pat_batch_mct_docs(
    current_pat_client_id_code: str,
    search_term: str,
    config_obj: Any,
    cohort_searcher_with_terms_and_search: Any,
) -> pd.DataFrame:
    """Retrieves a batch of MCT (MRC clinical notes) documents for a patient.

    Args:
    ----
        current_pat_client_id_code: The patient's unique identifier.
        search_term: The term to search for (currently unused).
        config_obj: The main configuration object.
        cohort_searcher_with_terms_and_search: The search function to use.

    Returns:
    -------
        A DataFrame containing the batch of MCT documents.

    """
    if config_obj is None or not all(
        hasattr(config_obj, attr)
        for attr in [
            "global_start_year",
            "global_start_month",
            "global_end_year",
            "global_end_month",
        ]
    ):
        msg = "Invalid or missing configuration object."
        raise ValueError(msg)

    global_start_year = config_obj.global_start_year
    global_start_month = config_obj.global_start_month
    global_end_year = config_obj.global_end_year
    global_end_month = config_obj.global_end_month
    global_start_day = config_obj.global_start_day
    global_end_day = config_obj.global_end_day

    overwrite_stored_pat_docs = config_obj.overwrite_stored_pat_docs

    split_clinical_notes_bool = config_obj.split_clinical_notes

    batch_epr_target_path_mct = os.path.join(
        config_obj.pre_document_batch_path_mct,
        str(current_pat_client_id_code) + ".csv",
    )

    batch_target = pd.DataFrame()

    try:
        if config_obj.storage_backend == "database":
            table_name = "raw_mct_docs"
            schema_name = "raw_data"

            if not overwrite_stored_pat_docs:
                df = get_df_from_db(
                    config_obj,
                    schema_name,
                    table_name,
                    patient_ids=[current_pat_client_id_code],
                    warn_on_missing=False,
                )
                if not df.empty:
                    text_columns_map = {
                        "raw_epr_docs": ["body_analysed"],
                        "raw_mct_docs": [
                            "body_analysed",
                            "observation_valuetext_analysed",
                        ],
                        "raw_textual_obs": [
                            "body_analysed",
                            "textualObs",
                            "free_text",
                            "basicobs_value_analysed",
                            "basicobs_itemname_analysed",
                        ],
                        "raw_reports": [
                            "body_analysed",
                            "textualObs",
                            "basicobs_value_analysed",
                            "obscatalogmasteritem_displayname",
                        ],
                    }
                    if table_name in text_columns_map:
                        anonymized_cols_before = [
                            col for col in df.columns if col.endswith("_anonymized")
                        ]
                        _logger.debug(
                            "MCT docs - Columns before renaming _anonymized → original: %s",
                            list(df.columns),
                        )
                        for col in text_columns_map[table_name]:
                            if (
                                f"{col}_anonymized" in df.columns
                                and col not in df.columns
                            ):
                                df = df.rename(
                                    columns={f"{col}_anonymized": col},
                                )
                        anonymized_cols_after = [
                            col for col in df.columns if col.endswith("_anonymized")
                        ]
                        _logger.debug(
                            "MCT docs - Columns after renaming _anonymized → original: %s",
                            list(df.columns),
                        )
                        _logger.debug(
                            "MCT docs - Renamed %d anonymized columns back to original names",
                            (
                                len(anonymized_cols_before) - len(anonymized_cols_after)
                                if anonymized_cols_after
                                else len(anonymized_cols_before)
                            ),
                        )
                    return df

        existence_check = exist_check(batch_epr_target_path_mct, config_obj)

        should_fetch = False
        if (
            config_obj.storage_backend == "database"
            or not existence_check
            or overwrite_stored_pat_docs
        ):
            should_fetch = True

        if should_fetch:
            batch_target = cohort_searcher_with_terms_and_search(
                index_name=resolve_index_name(
                    "get_current_pat_obs",
                    fallback="observations",
                ),
                fields_list=OBS_FIELDS,
                term_name=config_obj.client_idcode_term_name,
                entered_list=[current_pat_client_id_code],
                search_string=f'obscatalogmasteritem_displayname:("AoMRC_ClinicalSummary_FT") AND '
                f"observationdocument_recordeddtm:[{global_start_year}-{global_start_month}-{global_start_day} TO {global_end_year}-{global_end_month}-{global_end_day}]",
            )
            batch_target = apply_data_type_mct_docs_filters(config_obj, batch_target)

            if config_obj.store_pat_batch_docs or overwrite_stored_pat_docs:
                if config_obj.verbosity >= 3:
                    _logger.debug("get_epr_mct_docs_predropna: %d", len(batch_target))
                col_list_drop_nan = [
                    "observation_valuetext_analysed",
                    "observationdocument_recordeddtm",
                    "client_idcode",
                ]
                # Ensure columns exist before dropna to avoid KeyError
                valid_cols = [c for c in col_list_drop_nan if c in batch_target.columns]
                if not batch_target.empty and valid_cols:
                    body_analysed_before_dropna = (
                        batch_target["body_analysed"].isna().sum()
                        if "body_analysed" in batch_target.columns
                        else 0
                    )
                    _logger.debug(
                        "MCT docs - Total rows before dropna: %d, body_analysed NaN count: %d",
                        len(batch_target),
                        body_analysed_before_dropna,
                    )
                    batch_target = batch_target.dropna(subset=valid_cols).copy()
                    _logger.debug(
                        "MCT docs - Total rows after dropna: %d",
                        len(batch_target),
                    )

                if config_obj.verbosity >= 3:
                    _logger.debug("get_epr_mct_docs_postdropna: %d", len(batch_target))

                if split_clinical_notes_bool:
                    batch_target = split_and_append_chunks(
                        batch_target,
                        epr=False,
                        mct=True,
                    )

                cols_to_drop = ["_id", "_index", "_score", "source_file"]
                for col in cols_to_drop:
                    if col in batch_target.columns:
                        batch_target = batch_target.drop(columns=col)

                should_save = False
                if config_obj.storage_backend == "database":
                    if not batch_target.empty:
                        should_save = True
                    elif getattr(config_obj, "testing", False):
                        should_save = True
                        batch_target = pd.DataFrame(
                            {"client_idcode": [current_pat_client_id_code]},
                        )

                if should_save:
                    try:
                        engine = config_obj.db_engine
                        if engine:
                            processing = getattr(config_obj, "processing", None)
                            anonymize_before_save = False
                            model_path = None

                            if processing is not None:
                                anonymize_before_save = getattr(
                                    processing,
                                    "anonymize_before_save",
                                    False,
                                )
                                model_path = getattr(
                                    processing,
                                    "anonymization_model_path",
                                    None,
                                )

                            _logger.debug(
                                "MCT docs - Anonymization config before save: anonymize_before_save=%s, model_path=%s",
                                anonymize_before_save,
                                model_path,
                            )

                            save_raw_patient_batch(
                                batch_target,
                                current_pat_client_id_code,
                                "raw_mct_docs",
                                config_obj,
                                anonymize_before_save=anonymize_before_save,
                                model_path=model_path,
                            )
                            _logger.info(
                                "MCT docs - Data saved to database with anonymization (anonymize_before_save=%s)",
                                anonymize_before_save,
                            )
                            # After anonymization, drop original text columns and keep only anonymized versions
                            if config_obj.storage_backend == "database":
                                for col in [
                                    "body_analysed",
                                    "observation_valuetext_analysed",
                                ]:
                                    if (
                                        col in batch_target.columns
                                        and f"{col}_anonymized" in batch_target.columns
                                    ):
                                        _logger.info(
                                            f"MCT docs - Dropping original {col}, keeping anonymized version",
                                        )
                                        batch_target = batch_target.drop(columns=[col])
                    except Exception as e:
                        msg = f"Failed to save data batch for patient {current_pat_client_id_code} to database: {e}"
                        _logger.error(msg)
                        raise RuntimeError(msg)
                elif not batch_target.empty:
                    os.makedirs(
                        os.path.dirname(batch_epr_target_path_mct),
                        exist_ok=True,
                    )
                    batch_target.to_csv(batch_epr_target_path_mct, index=False)
        else:
            batch_target = pd.read_csv(batch_epr_target_path_mct)
        return batch_target
    except Exception as e:
        msg = f"Critical failure retrieving batch for patient {current_pat_client_id_code}: {e}"
        _logger.error(msg)
        raise RuntimeError(msg)
