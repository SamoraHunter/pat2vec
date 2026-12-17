import logging
import os
from typing import Any

import pandas as pd

from pat2vec.util.clinical_note_splitter import split_and_append_chunks
from pat2vec.util.elasticsearch_index_config import EPR_DOCS_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.filter_methods import filter_dataframe_by_fuzzy_terms
from pat2vec.util.helper_functions import (
    get_df_from_db,
    save_raw_patient_batch,
)
from pat2vec.util.methods_annotation_regex import append_regex_term_counts
from pat2vec.util.methods_get import exist_check

_logger = logging.getLogger(__name__)


def get_pat_batch_epr_docs(
    current_pat_client_id_code: str,
    search_term: str,
    config_obj: Any,
    cohort_searcher_with_terms_and_search: Any,
) -> pd.DataFrame:
    """Retrieves a batch of EPR documents for a patient.

    Args:
    ----
        current_pat_client_id_code: The patient's unique identifier.
        search_term: The term to search for (currently unused).
        config_obj: The main configuration object.
        cohort_searcher_with_terms_and_search: The search function to use.

    Returns:
    -------
        A DataFrame containing the batch of EPR documents.

    """
    if config_obj is None or not all(
        hasattr(config_obj, attr)
        for attr in [
            "global_start_year",
            "global_start_month",
            "global_end_year",
            "global_end_month",
            "global_start_day",
            "global_end_day",
        ]
    ):
        msg = "Invalid or missing configuration object."
        raise ValueError(msg)

    overwrite_stored_pat_docs = config_obj.overwrite_stored_pat_docs

    global_start_year = config_obj.global_start_year
    global_start_month = config_obj.global_start_month
    global_end_year = config_obj.global_end_year
    global_end_month = config_obj.global_end_month
    global_start_day = config_obj.global_start_day
    global_end_day = config_obj.global_end_day

    global_start_year = str(global_start_year).zfill(4)
    global_start_month = str(global_start_month).zfill(2)
    global_end_year = str(global_end_year).zfill(4)
    global_end_month = str(global_end_month).zfill(2)

    split_clinical_notes_bool = config_obj.split_clinical_notes

    batch_epr_target_path = os.path.join(
        config_obj.pre_document_batch_path,
        str(current_pat_client_id_code) + ".csv",
    )

    batch_target = pd.DataFrame()

    if config_obj.storage_backend == "database":
        try:
            table_name = "raw_epr_docs"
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
                    _logger.debug(
                        "EPR docs - Columns from database BEFORE processing: %s",
                        list(df.columns),
                    )
                    body_analysed_nan_before = (
                        df["body_analysed"].isna().sum()
                        if "body_analysed" in df.columns
                        else 0
                    )
                    _logger.debug(
                        "EPR docs - body_analysed NaN count from DB: %d",
                        body_analysed_nan_before,
                    )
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
                        _logger.debug(
                            "EPR docs - Processing table %s, checking for _anonymized columns",
                            table_name,
                        )
                        anonymized_cols_before = [
                            col for col in df.columns if col.endswith("_anonymized")
                        ]
                        _logger.debug(
                            "EPR docs - Columns BEFORE renaming _anonymized → original: %s",
                            list(df.columns),
                        )
                        _logger.debug(
                            "EPR docs - Found %d anonymized columns before rename",
                            len(anonymized_cols_before),
                        )
                        for col in text_columns_map[table_name]:
                            if (
                                f"{col}_anonymized" in df.columns
                                and col not in df.columns
                            ):
                                _logger.info(
                                    "EPR docs - Renaming %s → %s",
                                    f"{col}_anonymized",
                                    col,
                                )
                                df = df.rename(
                                    columns={f"{col}_anonymized": col},
                                )
                        anonymized_cols_after = [
                            col for col in df.columns if col.endswith("_anonymized")
                        ]
                        _logger.info(
                            "EPR docs - Columns AFTER renaming _anonymized → original: %s",
                            list(df.columns),
                        )
                        _logger.debug(
                            "EPR docs - Found %d anonymized columns after rename",
                            len(anonymized_cols_after),
                        )
                        renamed_count = (
                            len(anonymized_cols_before) - len(anonymized_cols_after)
                            if anonymized_cols_after
                            else len(anonymized_cols_before)
                        )
                        _logger.debug(
                            "EPR docs - Renamed %d anonymized columns back to original names",
                            renamed_count,
                        )
                        body_analysed_nan_after_rename = (
                            df["body_analysed"].isna().sum()
                            if "body_analysed" in df.columns
                            else 0
                        )
                        _logger.debug(
                            "EPR docs - body_analysed NaN count after rename processing: %d",
                            body_analysed_nan_after_rename,
                        )
                    return df
        except Exception as e:
            msg = f"Critical failure fetching EPR docs from database for patient {current_pat_client_id_code}: {e}"
            _logger.error(msg)
            raise RuntimeError(msg)

    global_start_day = str(global_start_day).zfill(2)
    global_end_day = str(global_end_day).zfill(2)

    if config_obj.verbosity >= 6:
        _logger.debug("batch_epr_target_path: %s", batch_epr_target_path)
        _logger.debug("global_start_year: %s", global_start_year)
        _logger.debug("global_start_month: %s", global_start_month)
        _logger.debug("global_end_year: %s", global_end_year)
        _logger.debug("global_end_month: %s", global_end_month)
        _logger.debug("global_start_day: %s", global_start_day)
        _logger.debug("global_end_day: %s", global_end_day)

    existence_check = exist_check(batch_epr_target_path, config_obj)

    should_fetch = False
    if (
        config_obj.storage_backend == "database"
        or overwrite_stored_pat_docs
        or not existence_check
    ):
        should_fetch = True

    try:
        if should_fetch:
            _logger.info(
                f"EPR search: patients={[current_pat_client_id_code]}, "
                f"date_range=[{global_start_year}-{global_start_month}-{global_start_day} TO {global_end_year}-{global_end_month}-{global_end_day}], "
                f"client_idcode_term_name={config_obj.client_idcode_term_name}",
            )
            batch_target = cohort_searcher_with_terms_and_search(
                index_name=resolve_index_name(
                    "get_demo",
                    fallback="epr_documents",
                ),
                fields_list=EPR_DOCS_FIELDS,
                term_name=config_obj.client_idcode_term_name,
                entered_list=[current_pat_client_id_code],
                search_string=f"updatetime:[{global_start_year}-{global_start_month}-{global_start_day} TO {global_end_year}-{global_end_month}-{global_end_day}]",
            )
            _logger.info(
                f"EPR search result: shape={batch_target.shape}, columns={list(batch_target.columns) if not batch_target.empty else 'empty'}, sample_updatetime={batch_target['updatetime'].iloc[0] if not batch_target.empty and 'updatetime' in batch_target.columns else 'N/A'}",
            )

            filters = (config_obj.data_type_filter_dict or {}).get(
                "filter_term_lists",
            ) or {}

            if filters.get("epr_docs") is not None:
                if config_obj.verbosity >= 1:
                    _logger.info(
                        "applying doc type filter to EPR docs: %s",
                        filters["epr_docs"],
                    )
                batch_target = filter_dataframe_by_fuzzy_terms(
                    batch_target,
                    filters["epr_docs"],
                    column_name="document_description",
                    verbose=config_obj.verbosity,
                )

            if filters.get("epr_docs_term_regex") is not None:
                if config_obj.verbosity > 5:
                    _logger.debug("append_regex_term_counts...")
                batch_target = append_regex_term_counts(
                    df=batch_target,
                    terms=filters["epr_docs_term_regex"],
                    text_column="body_analysed",
                    debug=config_obj.verbosity > 5,
                )

            if batch_target.empty:
                return batch_target

            cols_to_drop = ["_id", "_index", "_score", "source_file"]
            for col in cols_to_drop:
                if col in batch_target.columns:
                    batch_target = batch_target.drop(columns=col)

            postprocess_applied = False
            if config_obj.store_pat_batch_docs or overwrite_stored_pat_docs:
                postprocess_applied = True

            if split_clinical_notes_bool and not batch_target.empty:
                batch_target = split_and_append_chunks(batch_target, epr=True)
                postprocess_applied = True

            if (
                config_obj.filter_split_notes
                and not batch_target.empty
                and "updatetime" in batch_target.columns
            ):
                batch_target = filter_dataframe_by_timestamp(
                    df=batch_target,
                    start_year=int(global_start_year),
                    start_month=int(global_start_month),
                    end_year=int(global_end_year),
                    end_month=int(global_end_month),
                    start_day=int(global_start_day),
                    end_day=int(global_end_day),
                    timestamp_string="updatetime",
                    dropna=False,
                )
                postprocess_applied = True

            col_list_drop_nan = ["body_analysed", "updatetime", "client_idcode"]
            valid_cols = [c for c in col_list_drop_nan if c in batch_target.columns]
            if not batch_target.empty and valid_cols:
                body_analysed_before_dropna = (
                    batch_target["body_analysed"].isna().sum()
                    if "body_analysed" in batch_target.columns
                    else 0
                )
                _logger.debug(
                    "EPR docs - Total rows before dropna: %d, body_analysed NaN count: %d",
                    len(batch_target),
                    body_analysed_before_dropna,
                )
                batch_target = batch_target.dropna(subset=valid_cols).copy()
                postprocess_applied = True
                _logger.debug(
                    "EPR docs - Total rows after dropna: %d",
                    len(batch_target),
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
                        "EPR docs - About to call save_raw_patient_batch: shape=%s, columns=%s",
                        batch_target.shape,
                        list(batch_target.columns),
                    )
                    _logger.debug(
                        "EPR docs - Anonymization config before save: anonymize_before_save=%s, model_path=%s",
                        anonymize_before_save,
                        model_path,
                    )
                    if "body_analysed" in batch_target.columns:
                        body_analysed_nan_count = (
                            batch_target["body_analysed"].isna().sum()
                        )
                        _logger.debug(
                            "EPR docs - body_analysed NaN count BEFORE anonymization: %d",
                            body_analysed_nan_count,
                        )

                    save_raw_patient_batch(
                        batch_target,
                        current_pat_client_id_code,
                        "raw_epr_docs",
                        config_obj,
                        anonymize_before_save=anonymize_before_save,
                        model_path=model_path,
                    )
                    _logger.info(
                        "EPR docs - Data saved to database with anonymization (anonymize_before_save=%s)",
                        anonymize_before_save,
                    )
                    # After anonymization, drop original text columns and keep only anonymized versions
                    # This ensures batch_target has the same structure as what's in DB
                    if (
                        "body_analysed" in batch_target.columns
                        and "body_analysed_anonymized" in batch_target.columns
                    ):
                        _logger.info(
                            "EPR docs - Dropping original body_analysed, keeping anonymized version",
                        )
                        batch_target = batch_target.drop(columns=["body_analysed"])
                except Exception:
                    _logger.exception("Failed to save EPR docs batch to DB")
            elif not batch_target.empty and postprocess_applied:
                os.makedirs(os.path.dirname(batch_epr_target_path), exist_ok=True)
                batch_target.to_csv(batch_epr_target_path, index=False)

        else:
            batch_target = pd.read_csv(batch_epr_target_path)

        return batch_target
    except Exception:
        _logger.exception("Error retrieving batch EPR documents")
        raise
