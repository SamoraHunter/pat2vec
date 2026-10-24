import json
import logging
import os
from typing import Any

_logger = logging.getLogger(__name__)


import pandas as pd
from sqlalchemy import inspect, text

from pat2vec.util.helper_functions import get_df_from_db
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
            engine = config_obj.db_engine
            if not engine:
                error_msg = (
                    "Database engine not initialized in config_obj for EPR annotations. "
                    "Annotations output is enabled but database storage cannot proceed without a valid database engine."
                )
                raise RuntimeError(error_msg)

            with engine.begin() as connection:
                table_name = "ann_reports"
                schema_name = "annotations"
                db_table = (
                    f"{schema_name}_{table_name}"
                    if engine.name == "sqlite"
                    else table_name
                )
                db_schema = None if engine.name == "sqlite" else schema_name
                # Drop Elasticsearch metadata columns before saving to database

                cols_to_drop = ["_id", "_index", "_score"]

                for col in cols_to_drop:
                    if col in batch_target.columns:
                        batch_target = batch_target.drop(columns=col)

                # Create a copy and serialize lists to strings for SQL compatibility
                batch_to_save = batch_target.copy()
                for col in batch_to_save.columns:
                    if batch_to_save[col].dtype == "object":
                        if (
                            batch_to_save[col]
                            .apply(lambda x: isinstance(x, (list, dict)))
                            .any()
                        ):
                            batch_to_save[col] = batch_to_save[col].apply(
                                lambda x: (
                                    json.dumps(x) if isinstance(x, (list, dict)) else x
                                ),
                            )

                if config_obj.overwrite_stored_pat_docs:
                    inspector = inspect(connection)
                    if inspector.has_table(db_table, schema=db_schema):
                        del_query = text(
                            f'DELETE FROM "{db_table if engine.name == "sqlite" else f"{schema_name}.{table_name}" + ""}" WHERE client_idcode = :pat_id',
                        )
                        connection.execute(
                            del_query,
                            {"pat_id": current_pat_client_id_code},
                        )
                batch_to_save.to_sql(
                    name=db_table,
                    con=connection,
                    schema=db_schema,
                    if_exists="append",
                    index=False,
                )
        except Exception as e:
            _logger.error(
                f"Could not write report annotations to DB for patient {current_pat_client_id_code}: {e}",
            )
            raise

    return batch_target
