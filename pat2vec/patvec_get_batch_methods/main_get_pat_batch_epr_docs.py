import logging
import os
from typing import Any

import pandas as pd
from sqlalchemy import inspect, text

from pat2vec.util.clinical_note_splitter import split_and_append_chunks
from pat2vec.util.elasticsearch_index_config import EPR_DOCS_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.filter_methods import filter_dataframe_by_fuzzy_terms
from pat2vec.util.helper_functions import get_df_from_db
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
                index_name="epr_documents",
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

            cols_to_drop = ["_id", "_index", "_score"]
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
                batch_target = batch_target.dropna(subset=valid_cols).copy()
                postprocess_applied = True

            cols_to_drop = ["_id", "_index", "_score", "source_file"]
            for col in cols_to_drop:
                if col in batch_target.columns:
                    batch_target = batch_target.drop(columns=col)

            if config_obj.storage_backend == "database" and not batch_target.empty:
                try:
                    engine = config_obj.db_engine
                    if engine:
                        with engine.begin() as connection:
                            table_name_db = "raw_epr_docs"
                            schema_name_db = "raw_data"
                            db_table = (
                                f"{schema_name_db}_{table_name_db}"
                                if engine.name == "sqlite"
                                else table_name_db
                            )
                            db_schema = (
                                None if engine.name == "sqlite" else schema_name_db
                            )
                            inspector = inspect(connection)
                            if not inspector.has_table(db_table, schema=db_schema):
                                create_df = batch_target.iloc[:0].copy()
                                _logger.debug(
                                    f"Creating table {db_table} with columns: {list(create_df.columns)}",
                                )
                                create_df.to_sql(
                                    name=db_table,
                                    con=connection,
                                    schema=db_schema,
                                    if_exists="append",
                                    index=False,
                                )
                            del_query = text(
                                f"DELETE FROM {db_table if engine.name == 'sqlite' else f'{schema_name_db}.{table_name_db}'} WHERE client_idcode = :pat_id",
                            )
                            connection.execute(
                                del_query,
                                {"pat_id": current_pat_client_id_code},
                            )
                            batch_target.to_sql(
                                name=db_table,
                                con=connection,
                                schema=db_schema,
                                if_exists="append",
                                index=False,
                            )
                        postprocess_applied = True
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
