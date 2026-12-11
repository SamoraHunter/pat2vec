import gc
import logging
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pandas as pd
from tqdm import tqdm

from pat2vec.util.helper_functions import (
    clear_table_column_cache,
    get_df_from_db,
    get_ram_usage,
)
from pat2vec.util.post_processing_annotations import (
    EMPTY_ANNOT_COLS,
    retrieve_pat_annots_mct_epr,
)

logger = logging.getLogger(__name__)


def optimize_dtypes(df: pd.DataFrame) -> pd.DataFrame:
    """Downcasts numeric columns to save memory."""
    for col in df.columns:
        if pd.api.types.is_float_dtype(df[col]):
            df[col] = pd.to_numeric(df[col], downcast="float")
        elif pd.api.types.is_integer_dtype(df[col]):
            df[col] = pd.to_numeric(df[col], downcast="integer")
    return df


def _rename_anonymized_columns(
    df: pd.DataFrame,
    source_name: str,
) -> pd.DataFrame:
    """Rename _anonymized columns back to original names for document tables.

    Args:
        df: DataFrame with anonymized columns
        source_name: Source table name (epr, mct, textual_obs, report, etc.)

    Returns:
        DataFrame with renamed columns if originals are missing

    """
    text_columns_map = {
        "epr": ["body_analysed"],
        "mct": [
            "body_analysed",
            "observation_valuetext_analysed",
        ],
        "textual_obs": [
            "body_analysed",
            "textualObs",
            "free_text",
            "basicobs_value_analysed",
            "basicobs_itemname_analysed",
        ],
        "report": [
            "body_analysed",
            "textualObs",
            "basicobs_value_analysed",
            "obscatalogmasteritem_displayname",
        ],
        "epic_clinical_notes": ["document_Content", "body_analysed", "document_Name"],
        "epic_medical_history": ["document_Comment", "body_analysed"],
        "epic_orders": ["document_Content", "body_analysed"],
        "epic_imaging_reports": ["document_Content", "body_analysed"],
        "epic_clinical_notes_appointments": ["document_Content", "body_analysed"],
        "epic_lab_results": ["document_Content", "body_analysed", "document_Name"],
    }

    if source_name not in text_columns_map:
        return df

    for col in text_columns_map[source_name]:
        anonymized_col = f"{col}_anonymized"
        if anonymized_col in df.columns and col not in df.columns:
            logger.info(
                f"[DB merge] RENAMING {source_name} {anonymized_col} → {col}",
            )
            df = df.rename(columns={anonymized_col: col})

    return df


def _generic_merged_builder(
    all_pat_list: list[str],
    config_obj: Any,
    output_filename: str,
    standard_cols: list[str],
    db_sources: list[tuple[str, str, str]],  # (schema, table, source_name_or_none)
    file_retriever: Callable[[str, Any], pd.DataFrame],
    overwrite: bool = False,
    patient_id_col: str = "client_idcode",
    post_chunk_processor: Callable[[pd.DataFrame], pd.DataFrame] | None = None,
    float_format: str | None = None,
    chunk_size: int = 500,
    fetch_cols: list[str] | None = None,
) -> str:
    """Internal helper to build merged dataframes in chunks to prevent RAM overloading."""
    # Aggressively clear memory from previous builds (like docs) before starting
    gc.collect()

    # Project path consistency: root / [proj_name] / merged_batches
    # config_obj.root_path is already expected to be the project-specific root (e.g., .../HFE_13_2026/new_project/)
    directory_path = os.path.join(config_obj.root_path, "merged_batches")
    output_file_path = os.path.join(directory_path, output_filename)
    Path(directory_path).mkdir(parents=True, exist_ok=True)

    if not overwrite and os.path.isfile(output_file_path):
        logger.info(f"File already exists at {output_file_path}. Skipping.")
        return output_file_path

    if not all_pat_list:
        logger.warning(
            f"No data provided for {output_filename}. Creating empty file.",
        )
        pd.DataFrame(columns=standard_cols).to_csv(output_file_path, index=False)
        return output_file_path

    # When overwrite=True and file exists, remove it to avoid appending duplicate headers
    if os.path.exists(output_file_path) and overwrite:
        os.remove(output_file_path)

    first_write = True
    any_data_found = False

    logger.info(
        f"GENERIC BUILDER START: {output_filename}. "
        f"Processing {len(all_pat_list)} patient(s) with chunk_size={chunk_size}.",
    )

    def get_data_stream():
        nonlocal any_data_found

        for i in range(0, len(all_pat_list), chunk_size):
            chunk_pats = all_pat_list[i : i + chunk_size]

            # Always use file_retriever for documents when available to prevent duplicates
            # from same document appearing in multiple tables. The db_sources path iterates over
            # each table, causing the same document_guid to be written if it exists in multiple sources.
            if config_obj.storage_backend == "database" and db_sources:
                # Key optimization: one query per (table, chunk) for single-table cases like bloods
                logger.info(
                    f"[DB merge] Using database path with {len(db_sources)} source(s)",
                )
                for schema, table, source_name in db_sources:
                    df = get_df_from_db(
                        config_obj,
                        schema,
                        table,
                        patient_ids=chunk_pats,  # <-- whole chunk at once
                        patient_id_column=patient_id_col,
                        columns=fetch_cols,
                        warn_on_missing=False,
                    )

                    if df.empty:
                        logger.info(
                            f"[DB merge] Skipping empty data from {schema}.{table}",
                        )
                        continue

                    any_data_found = True

                    source_col = None
                    if source_name:
                        source_col = (
                            "annotation_batch_source"
                            if "ann_" in table
                            else "document_batch_source"
                        )
                        df[source_col] = source_name

                    # Rename _anonymized columns to original names for document tables
                    if "ann_" not in table and source_name:
                        logger.info(
                            f"[DB merge] Calling _rename_anonymized_columns for table={table}, source={source_name}. "
                            f"DataFrame has body_analysed={'body_analysed' in df.columns}, "
                            f"body_analysed_anonymized={'body_analysed_anonymized' in df.columns}",
                        )
                        df = _rename_anonymized_columns(df, source_name)

                    # Log column state after renaming (use INFO for visibility)
                    if (
                        "body_analysed" in df.columns
                        or "body_analysed_anonymized" in df.columns
                    ):
                        logger.info(
                            f"[DB merge] After rename - table={table} has body_analysed={('body_analysed' in df.columns)}, "
                            f"body_analysed_anonymized={('body_analysed_anonymized' in df.columns)}",
                        )

                    if standard_cols:
                        logger.info(
                            f"[DB merge] Before filtering: table={table} has columns={list(df.columns[:5])}, body_analysed_present={'body_analysed' in df.columns}",
                        )
                        df = df[
                            [
                                c
                                for c in df.columns
                                if c in standard_cols or c == source_col
                            ]
                        ]
                        logger.info(
                            f"[DB merge] After filtering: table={table} has body_analysed_present={'body_analysed' in df.columns}",
                        )

                    if post_chunk_processor:
                        df = post_chunk_processor(df)

                    # Remove any duplicate text_sample columns that may exist from source files
                    text_sample_cols = [
                        c for c in df.columns if c.startswith("text_sample")
                    ]
                    if len(text_sample_cols) > 1:
                        logger.warning(
                            f"Removing duplicate text_sample columns: {text_sample_cols[1:]}",
                        )
                        df = df.drop(columns=text_sample_cols[1:])

                    df = optimize_dtypes(df)

                    if standard_cols:
                        # Ensure consistency for append mode
                        df = df.reindex(columns=standard_cols)

                    # Only count as yielding data if the DataFrame has rows AFTER filtering
                    if len(df) > 0:
                        yield df
                    del df
                    # Aggressive cleanup after each table in the chunk to mitigate RAM doubling
                    gc.collect()

                if get_ram_usage() > 4.0:  # type: ignore
                    gc.collect()

            else:
                # File-based path: aggregate DataFrames per chunk to significantly reduce disk I/O overhead
                chunk_dfs = []
                for pat_id in chunk_pats:
                    df = file_retriever(pat_id, config_obj)

                    if df.empty:
                        continue

                    any_data_found = True

                    if "Unnamed: 0" in df.columns:
                        df = df.drop("Unnamed: 0", axis=1)

                    if post_chunk_processor:
                        df = post_chunk_processor(df)

                    chunk_dfs.append(df)

                if chunk_dfs:
                    combined_df = pd.concat(chunk_dfs, ignore_index=True)

                    # Remove duplicate text_sample columns that can occur during concat
                    text_sample_cols = [
                        c for c in combined_df.columns if c.startswith("text_sample")
                    ]
                    if len(text_sample_cols) > 1:
                        logger.warning(
                            f"Removing duplicate text_sample columns: {text_sample_cols[1:]}",
                        )
                        combined_df = combined_df.drop(columns=text_sample_cols[1:])

                    combined_df = optimize_dtypes(combined_df)
                    if standard_cols:
                        # Ensure consistency for append mode
                        combined_df = combined_df.reindex(columns=standard_cols)

                    yield combined_df
                    del combined_df
                    del chunk_dfs
                    gc.collect()

    # --- Write loop ---
    n_chunks = (len(all_pat_list) + chunk_size - 1) // chunk_size
    pbar = tqdm(total=n_chunks, desc=f"Merging {output_filename}", unit="chunk")

    yields_per_chunk = (
        len(db_sources)
        if (config_obj.storage_backend == "database" and db_sources)
        else 1
    )
    yield_count = 0

    for df_chunk in get_data_stream():
        if not df_chunk.empty:
            df_chunk.to_csv(
                output_file_path,
                index=False,
                mode="a",
                header=first_write,
                float_format=float_format,
            )
            first_write = False

        yield_count += 1
        if yield_count % yields_per_chunk == 0:
            pbar.update(1)

        del df_chunk
        gc.collect()

    if pbar.n < n_chunks:
        pbar.update(n_chunks - pbar.n)
    pbar.close()

    # Handle case where no data was found but we still need to create the file with headers
    # This is important when tables don't exist yet (e.g., new epic indices on first run)
    if not any_data_found:
        logger.warning(
            f"No data found for {output_filename}. Creating empty file with headers.",
        )
        pd.DataFrame(columns=standard_cols).to_csv(output_file_path, index=False)

    # Ensure file exists even when post_chunk_processor filtered all rows
    # This can happen when filtering (e.g., CUI filter) removes all matches
    if not os.path.exists(output_file_path):
        logger.warning(
            f"No data output for {output_filename} but creating empty file with headers.",
        )
        pd.DataFrame(columns=standard_cols).to_csv(output_file_path, index=False)

    return output_file_path


# Example usage:
# Assuming df and annot_filter_arguments are defined with appropriate values
# filtered_df = filter_annot_dataframe(df, annot_filter_arguments)


def build_merged_epr_mct_annot_df(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    deduplicate: bool = False,
) -> str | None:
    """Builds a merged DataFrame of annotations.

    Builds a merged DataFrame of annotations from EPR and MCT sources and textual obs
    and epic clinical notes, epic medical history, and other epic sources (file or DB).

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        deduplicate: If True, removes duplicate rows based on identifier columns with detailed logging

    NOTE: Annotations don't typically contain body_analysed (text content), but this parameter is included
    for API consistency. When enabled, duplicates will be detected based on available identifier columns.

    """
    # Sanitise all_pat_list using dict.fromkeys (faster and more memory efficient than set for large lists)
    all_pat_list = list(dict.fromkeys(str(p) for p in all_pat_list if p is not None))
    gc.collect()

    def annot_processor(df: pd.DataFrame) -> pd.DataFrame:
        mappings = {
            "updatetime": [
                "observationannotation_recordeddtm",
                "basicobs_entered",
                "observationdocument_recordeddtm",
                "document_CreatedWhen",
            ],
            "document_guid": ["basicobs_guid", "observation_guid", "id"],
            "annotation_description": [
                "obscatalogmasteritem_displayname",
                "document_Name",
            ],
        }
        for target, sources in mappings.items():
            if target not in df.columns:
                df[target] = pd.NA
            for src in sources:
                if src not in df.columns:
                    continue
                mask = df[target].isna()
                if not mask.any():
                    break
                df.loc[mask, target] = df.loc[mask, src].values

        if (
            "observationannotation_recordeddtm" in df.columns
            and "updatetime" in df.columns
        ):
            mask = df["observationannotation_recordeddtm"].isna()
            if mask.any():
                df.loc[mask, "observationannotation_recordeddtm"] = df.loc[
                    mask,
                    "updatetime",
                ].values

        # Aggressive RAM safety: Drop huge text blobs if they accidentally leaked in
        text_cols = [
            "body_analysed",
            "textualObs",
            "observation_valuetext_analysed",
            "text_sample",
        ]
        # Preserve text_sample if explicitly requested by configuration
        if config_obj.include_text_sample_in_annots:
            text_cols.remove("text_sample")

        found_text = [c for c in text_cols if c in df.columns]
        if found_text:
            df = df.drop(columns=found_text)

        # Drop source columns not in final output schema to save memory
        allowed_cols = EMPTY_ANNOT_COLS + (
            ["text_sample"] if config_obj.include_text_sample_in_annots else []
        )
        cols_to_drop = [c for c in df.columns if c not in allowed_cols]
        if cols_to_drop:
            df = df.drop(columns=cols_to_drop)
        df = optimize_dtypes(df)
        return df

    # Determine columns to fetch from DB: standard cols + any mapping sources
    # We explicitly exclude the massive text blobs (body_analysed, textualObs, etc.)
    source_metadata_cols = [
        "observationannotation_recordeddtm",
        "basicobs_entered",
        "observationdocument_recordeddtm",
        "basicobs_guid",
        "observation_guid",
        "obscatalogmasteritem_displayname",
    ]
    # Conditionally include 'text_sample' based on config_obj

    # Build fetch list without duplicates (since text_sample is in both)
    fetch_list = []
    for col in EMPTY_ANNOT_COLS + source_metadata_cols:
        if col not in fetch_list and (
            col != "text_sample" or config_obj.include_text_sample_in_annots
        ):
            fetch_list.append(col)

    output_schema = [
        c
        for c in fetch_list
        if c != "text_sample" or config_obj.include_text_sample_in_annots
    ]

    merged_path = _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="annots_mct_epr.csv",
        standard_cols=output_schema,
        db_sources=[
            ("annotations", "ann_epr_docs", "epr"),
            ("annotations", "ann_mct_docs", "mct"),
            ("annotations", "ann_textual_obs", "textual_obs"),
            ("annotations", "ann_reports", "report"),
            ("annotations", "ann_epic_medical_history", "epic_medical_history"),
            ("annotations", "ann_epic_imaging_reports", "epic_imaging_reports"),
            ("annotations", "ann_epic_clinical_notes", "epic_clinical_notes"),
            ("annotations", "ann_epic_orders", "epic_orders"),
            (
                "annotations",
                "ann_epic_clinical_notes_appointments",
                "epic_clinical_notes_appointments",
            ),
        ],
        file_retriever=lambda p, c: retrieve_pat_annots_mct_epr(  # type: ignore
            p,
            c,
            # Ensure we don't accidentally load text blobs even in file mode
            columns_epr=[
                c
                for c in fetch_list
                if c
                not in ["body_analysed", "textualObs", "observation_valuetext_analysed"]
            ],
            columns_mct=[
                c
                for c in fetch_list
                if c
                not in ["body_analysed", "textualObs", "observation_valuetext_analysed"]
            ],
            columns_to=[
                c
                for c in fetch_list
                if c
                not in ["body_analysed", "textualObs", "observation_valuetext_analysed"]
            ],
            columns_report=fetch_list,
            columns_epic_clinical_notes=[
                c
                for c in fetch_list
                if c
                not in ["body_analysed", "textualObs", "observation_valuetext_analysed"]
            ],
            columns_epic_clinical_notes_appointments=[
                c
                for c in fetch_list
                if c
                not in ["body_analysed", "textualObs", "observation_valuetext_analysed"]
            ],
            columns_epic_imaging_reports=[
                c
                for c in fetch_list
                if c
                not in ["body_analysed", "textualObs", "observation_valuetext_analysed"]
            ],
            columns_epic_medical_history=[
                c
                for c in fetch_list
                if c
                not in ["body_analysed", "textualObs", "observation_valuetext_analysed"]
            ],
            columns_epic_lab_results=[
                c
                for c in fetch_list
                if c
                not in ["body_analysed", "textualObs", "observation_valuetext_analysed"]
            ],
            merge_columns=False,  # Let annot_processor handle merging for the whole chunk
        ),
        overwrite=overwrite,
        post_chunk_processor=annot_processor,
        chunk_size=500,
        fetch_cols=fetch_list,
    )

    if deduplicate and merged_path and os.path.exists(merged_path):
        logger.info(
            "DEDUPLICATE ENABLED: Performing post-processing to remove duplicates...",
        )

        try:
            df = pd.read_csv(merged_path, dtype=str)
            original_count = len(df)

            source_col = (
                "annotation_batch_source"
                if "annotation_batch_source" in df.columns
                else "document_batch_source"
            )

            log_result = _log_duplicates(df, source_column=source_col)

            if log_result["total_duplicates"] > 0:
                logger.info(f"BEFORE DEDUPLICATION: {original_count} rows")

                subset_cols = (
                    ["body_analysed"] if "body_analysed" in df.columns else [source_col]
                )
                df_deduped = df.drop_duplicates(subset=subset_cols, keep="first")
                after_count = len(df_deduped)
                removed_count = original_count - after_count

                logger.info(
                    f"AFTER DEDUPLICATION: {after_count} rows ({removed_count} duplicates removed)",
                )

                df_deduped.to_csv(merged_path, index=False)
            else:
                logger.info("NO DUPLICATES FOUND: Skipping deduplication")

            del df
            gc.collect()
        except Exception as e:
            logger.warning(f"Could not perform deduplication on annotations: {e}")

    gc.collect()
    clear_table_column_cache()
    return merged_path


def load_merged_epr_mct_annots(
    config_obj: Any,
    all_pat_list: list[str],
    nrows: int | None = None,
    deduplicate: bool = False,
) -> str | pd.DataFrame:
    """Loads merged EPR and MCT annotations.

    If nrows is specified, returns a DataFrame containing that many rows for inspection.
    Otherwise, returns the path to the CSV file.

    DO NOT load the entire resulting file into a single DataFrame if it is large.

    Args:
        config_obj: Configuration object
        all_pat_list: List of patient IDs to process
        nrows: Number of rows to return (for preview)
        deduplicate: If True, removes duplicate rows from annotations

    """
    directory_path = os.path.join(config_obj.root_path, "merged_batches")
    output_file_path = os.path.join(directory_path, "annots_mct_epr.csv")

    # If the user only wants a preview and the file isn't built yet, don't build it.
    # Just fetch from storage directly for a few patients.
    if nrows is not None and not os.path.exists(output_file_path):
        sample_dfs = []
        current_count = 0
        # Safely convert to string list to handle potential numeric ID lists
        all_pat_list = [str(p) for p in all_pat_list]

        for pat_id in all_pat_list:
            df = retrieve_pat_annots_mct_epr(str(pat_id), config_obj)
            if not df.empty:
                sample_dfs.append(df)
                current_count += len(df)
            if current_count >= nrows:
                break
        if not sample_dfs:
            return pd.DataFrame()
        return pd.concat(sample_dfs, ignore_index=True).head(nrows)

    merged_path = build_merged_epr_mct_annot_df(
        all_pat_list,
        config_obj,
        deduplicate=deduplicate,
    )
    if merged_path and os.path.isfile(merged_path):
        if nrows is not None:
            return pd.read_csv(merged_path, nrows=nrows)
        return merged_path
    return pd.DataFrame() if nrows is not None else ""


def build_merged_bloods(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Builds a merged CSV file of bloods data from patient batch files or database.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="bloods_batches.csv",
        standard_cols=[
            "client_idcode",
            "basicobs_itemname_analysed",
            "basicobs_value_numeric",
            "basicobs_entered",
            "clientvisit_serviceguid",
            "updatetime",
        ],
        db_sources=[("raw_data", "raw_bloods", None)],
        file_retriever=retrieve_pat_bloods,
        overwrite=overwrite,
        float_format="%.6f",
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def _log_duplicates(
    df: pd.DataFrame,
    source_column: str = "document_batch_source",
) -> dict[str, int]:
    """Log duplicate detection information for debugging.

    Analyzes DataFrame to find duplicates based on body_analysed values and
    tracks which sources they came from.

    Args:
        df: DataFrame to analyze
        source_column: Column name that indicates the data source

    Returns:
        Dictionary with duplicate statistics

    """
    if df.empty or "body_analysed" not in df.columns:
        return {
            "total_duplicates": 0,
            "duplicates_by_source": {},
            "duplicate_body_samples": [],
        }

    duplicate_mask = df.duplicated(subset=["body_analysed"], keep=False)

    if not duplicate_mask.any():
        return {
            "total_duplicates": 0,
            "duplicates_by_source": {},
            "duplicate_body_samples": [],
        }

    duplicates_df = df[duplicate_mask].copy()
    total_duplicates = len(duplicates_df)

    duplicates_by_source: dict[str, int] = {}
    if source_column in duplicates_df.columns:
        for source, group in duplicates_df.groupby(source_column):
            count = len(group)
            if count > 0:
                duplicates_by_source[source] = count

    duplicate_body_samples = []
    body_counts = duplicates_df["body_analysed"].value_counts()
    for body_val, count in body_counts.items():
        if count > 1 and len(duplicate_body_samples) < 5:
            sample_sources = (
                duplicates_df[duplicates_df["body_analysed"] == body_val][source_column]
                .unique()
                .tolist()
                if source_column in duplicates_df.columns
                else []
            )
            duplicate_body_samples.append(
                {
                    "body_analysed": (
                        str(body_val)[:100] + "..."
                        if len(str(body_val)) > 100
                        else str(body_val)
                    ),
                    "count": count,
                    "sources": sample_sources,
                },
            )

    logger.info(
        f"DUPLICATE DETECTION: Found {total_duplicates} rows with duplicate body_analysed values",
    )
    if duplicates_by_source:
        logger.info(f"DUPLICATE BREAKDOWN BY SOURCE: {duplicates_by_source}")
    if duplicate_body_samples:
        for i, sample in enumerate(duplicate_body_samples[:3]):
            logger.info(
                f"DUPLICATE SAMPLE {i + 1}: '{sample['body_analysed']}' appears {sample['count']} time(s) from source(s): {sample['sources']}",
            )

    return {
        "total_duplicates": total_duplicates,
        "duplicates_by_source": duplicates_by_source,
        "duplicate_body_samples": duplicate_body_samples,
    }


def build_merged_epr_mct_doc_df(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 1,
    deduplicate: bool = False,
) -> str:
    """Builds a merged CSV of documents from EPR and MCT sources (file or DB).

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 1, documents contain large text)
        deduplicate: If True, removes duplicate rows based on body_analysed column with detailed logging

    """

    def doc_processor(df: pd.DataFrame) -> pd.DataFrame:
        # First ensure all standard cols exist (even if empty)
        for col in DOC_STANDARD_COLS:
            if col not in df.columns:
                df[col] = pd.NA

        # Source-specific column mapping
        # For epic clinical notes, map available columns to standard names
        source_mapping = {
            "epic_clinical_notes": [
                ("document_description", ["document_Name"]),
                ("body_analysed", ["body_analysed", "document_Content"]),
                (
                    "updatetime",
                    ["updatetime", "document_CreatedWhen", "document_ServiceDate"],
                ),
                ("document_guid", ["document_guid", "id"]),
            ],
            "default": [
                (
                    "document_description",
                    [
                        "obscatalogmasteritem_displayname",
                        "basicobs_itemname_analysed",
                        "document_Name",
                    ],
                ),
                (
                    "body_analysed",
                    [
                        "observation_valuetext_analysed",
                        "textualObs",
                        "document_Content",
                    ],
                ),
                (
                    "updatetime",
                    [
                        "observationdocument_recordeddtm",
                        "basicobs_entered",
                        "document_CreatedWhen",
                    ],
                ),
                (
                    "document_guid",
                    ["document_guid", "observation_guid", "basicobs_guid", "id"],
                ),
            ],
        }

        source_name = (
            df["document_batch_source"].iloc[0]
            if "document_batch_source" in df.columns and not df.empty
            else "default"
        )
        mappings = source_mapping.get(source_name, source_mapping["default"])

        for target_col, source_cols in mappings:
            if target_col not in df.columns:
                continue
            for src_col in source_cols:
                if src_col in df.columns:
                    mask = pd.isna(df[target_col])
                    if mask.any():
                        df.loc[mask, target_col] = df.loc[mask, src_col].values
                    break

        # Clean up: drop raw source columns that were only used for mapping
        # These are source-specific columns that should be dropped after being mapped to body_analysed
        cols_to_drop = [
            "observationdocument_recordeddtm",
            "basicobs_entered",
            "obscatalogmasteritem_displayname",
            "observation_valuetext_analysed",
            "textualObs",
            "basicobs_guid",
            "document_Content",
            "document_CreatedWhen",
            "document_Name",
        ]
        for col in cols_to_drop:
            if col in df.columns:
                df = df.drop(columns=[col])

        return optimize_dtypes(df)

    DOC_STANDARD_COLS = [
        "client_idcode",
        "document_guid",
        "document_description",
        "body_analysed",
        "body_analysed_anonymized",
        "updatetime",
        "clientvisit_visitidcode",
        "document_batch_source",
        "observationdocument_recordeddtm",
        "obscatalogmasteritem_displayname",
        "observation_valuetext_analysed",
        "observation_valuetext_analysed_anonymized",
        "basicobs_entered",
        "basicobs_itemname_analysed",
        "basicobs_itemname_analysed_anonymized",
        "textualObs",
        "textualObs_anonymized",
        "basicobs_guid",
        "document_Content",
        "document_Content_anonymized",
        "document_CreatedWhen",
        "document_Name",
        "id",
        "document_Comment",
        "document_Author",
        "document_AuthorSpecialty",
        "document_EncounterEpicCsn",
        "document_EncounterKey",
        "document_OrderClass",
        "document_LabResultEpicId",
    ]

    merged_path = _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="docs_mct_epr.csv",
        standard_cols=DOC_STANDARD_COLS,
        db_sources=[
            ("raw_data", "raw_epr_docs", "epr"),
            ("raw_data", "raw_mct_docs", "mct"),
            ("raw_data", "raw_textual_obs", "textual_obs"),
            ("raw_data", "raw_reports", "report"),
            ("raw_data", "raw_epic_medical_history", "epic_medical_history"),
            ("raw_data", "raw_epic_clinical_notes", "epic_clinical_notes"),
            (
                "raw_data",
                "raw_epic_clinical_notes_appointments",
                "epic_clinical_notes_appointments",
            ),
            ("raw_data", "raw_epic_imaging_reports", "epic_imaging_reports"),
            ("raw_data", "raw_epic_orders", "epic_orders"),
            ("raw_data", "raw_epic_lab_results", "epic_lab_results"),
        ],
        file_retriever=lambda p, c: retrieve_pat_docs_mct_epr(
            p,
            c,
            columns_epr=DOC_STANDARD_COLS,
            columns_mct=DOC_STANDARD_COLS,
            columns_to=DOC_STANDARD_COLS,
            columns_report=DOC_STANDARD_COLS,
            columns_epic_clinical_notes=DOC_STANDARD_COLS,
            columns_epic_imaging_reports=DOC_STANDARD_COLS,
            columns_epic_clinical_notes_appointments=DOC_STANDARD_COLS,
            columns_epic_orders=DOC_STANDARD_COLS,
            columns_epic_lab_results=DOC_STANDARD_COLS,
            merge_columns=False,  # Let doc_processor handle merging for the whole chunk
        ),
        overwrite=overwrite,
        post_chunk_processor=doc_processor,
        chunk_size=chunk_size,  # Documents contain large text; process one patient at a time
        fetch_cols=DOC_STANDARD_COLS,
    )

    if deduplicate and os.path.exists(merged_path):
        logger.info(
            "DEDUPLICATE ENABLED: Performing post-processing to remove duplicates...",
        )
        df = pd.read_csv(merged_path, dtype=str)
        original_count = len(df)

        log_result = _log_duplicates(df, source_column="document_batch_source")

        if log_result["total_duplicates"] > 0:
            logger.info(f"BEFORE DEDUPLICATION: {original_count} rows")

            df_deduped = df.drop_duplicates(subset=["body_analysed"], keep="first")
            after_count = len(df_deduped)
            removed_count = original_count - after_count

            logger.info(
                f"AFTER DEDUPLICATION: {after_count} rows ({removed_count} duplicates removed)",
            )

            df_deduped.to_csv(merged_path, index=False)
        else:
            logger.info("NO DUPLICATES FOUND: Skipping deduplication")

        del df
        gc.collect()

    gc.collect()
    return merged_path


def retrieve_pat_bloods(client_idcode: str, config_obj: Any) -> pd.DataFrame:
    """Retrieve bloods data for the given client_idcode (from file or DB).

    Args:
    ----
        client_idcode: Unique identifier for the patient.
        config_obj: Configuration object containing storage backend settings.

    Returns:
    -------
        Bloods data for the given client_idcode, or an empty DataFrame if not found.

    """
    if config_obj.storage_backend == "database":
        return get_df_from_db(
            config_obj,
            "raw_data",
            "raw_bloods",
            patient_ids=[client_idcode],
            warn_on_missing=False,
        )

    pre_bloods_batch_path = config_obj.pre_bloods_batch_path

    pat_bloods_path = f"{pre_bloods_batch_path}/{client_idcode}.csv"

    try:
        pat_bloods = pd.read_csv(pat_bloods_path)
    except Exception as e:
        logger.error(e)
        pat_bloods = pd.DataFrame()

    return pat_bloods


def retrieve_pat_epr_docs(client_idcode: str, config_obj: Any) -> pd.DataFrame:
    """Retrieve EPR documents data for the given client_idcode (from file or DB).

    Args:
    ----
        client_idcode: Unique identifier for the patient.
        config_obj: Configuration object containing storage backend settings.

    Returns:
    -------
        EPR documents data for the given client_idcode, or an empty DataFrame if not found.

    """
    if config_obj.storage_backend == "database":
        return get_df_from_db(
            config_obj,
            "raw_data",
            "raw_epr_docs",
            patient_ids=[client_idcode],
            warn_on_missing=False,
        )

    pre_document_batch_path = config_obj.pre_document_batch_path
    pat_docs_path = f"{pre_document_batch_path}/{client_idcode}.csv"

    try:
        pat_docs = pd.read_csv(pat_docs_path)
    except Exception as e:
        logger.error(e)
        pat_docs = pd.DataFrame()

    return pat_docs


def retrieve_pat_docs_mct_epr(
    client_idcode: str,
    config_obj: Any,
    columns_epr: list[str] | None = None,
    columns_mct: list[str] | None = None,
    columns_to: list[str] | None = None,
    columns_report: list[str] | None = None,
    columns_epic_imaging_reports: list[str] | None = None,
    columns_epic_medical_history: list[str] | None = None,
    columns_epic_clinical_notes: list[str] | None = None,
    columns_epic_clinical_notes_appointments: list[str] | None = None,
    columns_epic_orders: list[str] | None = None,
    columns_epic_lab_results: list[str] | None = None,
    merge_columns: bool = True,
) -> pd.DataFrame:
    """Retrieves and merges document data for a patient from multiple sources (file or DB).

    This function reads document data for a specified patient from four potential
    sources: EPR documents, MCT documents, textual observations, and reports.
    It loads the corresponding data, optionally selecting specific columns,
    and concatenates them into a single DataFrame. It can also merge related

    columns (like timestamps and content) to create a more unified dataset.

    Args:
    ----
        client_idcode: The unique identifier for the patient.
        config_obj: A configuration object containing paths to document batches.
        columns_epr: A list of columns to load from the EPR documents CSV.
        columns_mct: A list of columns to load from the MCT documents CSV.
        columns_to: A list of columns to load from the textual observations CSV.
        columns_report: A list of columns to load from the reports CSV.
        merge_columns: If True, attempts to merge corresponding columns
            (e.g., timestamps, content) from the different sources into a
            unified set of columns.

    Returns:
    -------
        A DataFrame containing the concatenated and optionally
                      merged document data for the patient. Returns an empty
                      DataFrame if no data is found for the patient in any
                      of the sources.

    """
    if config_obj.storage_backend == "database":
        dfs = []

        sources = {
            "raw_epr_docs": ("epr", columns_epr),
            "raw_mct_docs": ("mct", columns_mct),
            "raw_textual_obs": ("textual_obs", columns_to),
            "raw_reports": ("report", columns_report),
            "raw_epic_medical_history": (
                "epic_medical_history",
                columns_epic_medical_history,
            ),
            "raw_epic_imaging_reports": (
                "epic_imaging_reports",
                columns_epic_imaging_reports,
            ),
            "raw_epic_clinical_notes": (
                "epic_clinical_notes",
                columns_epic_clinical_notes,
            ),
            "raw_epic_clinical_notes_appointments": (
                "epic_clinical_notes_appointments",
                columns_epic_clinical_notes_appointments,
            ),
        }

        for table, (source_name, cols) in sources.items():
            try:
                df_temp = get_df_from_db(
                    config_obj,
                    schema="raw_data",
                    table=table,
                    patient_ids=[client_idcode],
                    columns=cols,
                    warn_on_missing=False,
                )
                if not df_temp.empty:
                    logger.info(
                        f"[{source_name}] Columns BEFORE rename: {list(df_temp.columns)}",
                    )
                    # Handle anonymized columns: rename _anonymized versions to original names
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
                    if table in text_columns_map:
                        for col in text_columns_map[table]:
                            if (
                                f"{col}_anonymized" in df_temp.columns
                                and col not in df_temp.columns
                            ):
                                logger.info(
                                    f"[{source_name}] Renaming {col}_anonymized → {col}",
                                )
                                df_temp = df_temp.rename(
                                    columns={f"{col}_anonymized": col},
                                )
                    logger.info(
                        f"[{source_name}] Columns AFTER rename: {list(df_temp.columns)}",
                    )
                    # Ensure the columns we want to use exist before assignment
                    if cols:
                        existing_cols = [c for c in cols if c in df_temp.columns]
                        df_temp = df_temp[existing_cols]
                    df_temp["document_batch_source"] = source_name
                    dfs.append(df_temp)
            except Exception as e:
                # get_df_from_db already logs errors, but we can add context
                logger.warning(
                    f"Could not retrieve {source_name} for {client_idcode}: {e}",
                )

        if not dfs:
            return pd.DataFrame()

        all_docs = pd.concat(dfs, ignore_index=True)

        # Debug: log columns in merged data before rename
        logger.info(
            f"[CSV merge] BEFORE anonymized column renaming -Columns: {list(all_docs.columns)}",
        )
        for col in ["body_analysed", "body_analysed_anonymized"]:
            if col in all_docs.columns:
                nan_count = all_docs[col].isna().sum()
                sample = str(all_docs[col].iloc[0])[:30] if len(all_docs) > 0 else None
                logger.info(
                    f"[CSV merge] Column '{col}': NaN={nan_count}, first='{sample}'",
                )

    else:
        pre_document_batch_path = config_obj.pre_document_batch_path
        pre_document_batch_path_mct = config_obj.pre_document_batch_path_mct
        pre_textual_obs_document_batch_path = (
            config_obj.pre_textual_obs_document_batch_path
        )
        pre_document_batch_path_reports = config_obj.pre_document_batch_path_reports
        pre_epic_clinical_notes_batch_path = (
            config_obj.pre_epic_clinical_notes_batch_path
        )
        pre_epic_clinical_notes_appointments_batch_path = (
            config_obj.pre_epic_clinical_notes_appointments_batch_path
        )
        pre_epic_imaging_reports_batch_path = (
            config_obj.pre_epic_imaging_reports_batch_path
        )

        epr_file_path = f"{pre_document_batch_path}/{client_idcode}.csv"
        mct_file_path = f"{pre_document_batch_path_mct}/{client_idcode}.csv"
        textual_obs_files_path = (
            f"{pre_textual_obs_document_batch_path}/{client_idcode}.csv"
        )
        report_file_path = f"{pre_document_batch_path_reports}/{client_idcode}.csv"
        epic_med_hist_file_path = (
            f"{config_obj.pre_epic_medical_history_batch_path}/{client_idcode}.csv"
        )
        epic_notes_file_path = (
            f"{pre_epic_clinical_notes_batch_path}/{client_idcode}.csv"
        )
        epic_appt_file_path = (
            f"{pre_epic_clinical_notes_appointments_batch_path}/{client_idcode}.csv"
        )
        epic_imaging_file_path = (
            f"{pre_epic_imaging_reports_batch_path}/{client_idcode}.csv"
        )
        epic_orders_file_path = (
            f"{config_obj.pre_epic_orders_batch_path}/{client_idcode}.csv"
        )
        epic_lab_results_file_path = (
            f"{config_obj.pre_epic_lab_results_batch_path}/{client_idcode}.csv"
        )

        dfs = []
        if os.path.exists(epr_file_path):
            avail = set(pd.read_csv(epr_file_path, nrows=0).columns)

            use_cols = []
            if columns_epr:
                for col in columns_epr:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            dfa = pd.read_csv(epr_file_path, usecols=use_cols or None)

            # Rename _anonymized columns back to original names
            text_columns_map_epr = ["body_analysed"]
            for col in text_columns_map_epr:
                anonymized_col = f"{col}_anonymized"
                if col not in dfa.columns and anonymized_col in dfa.columns:
                    dfa = dfa.rename(columns={anonymized_col: col})

            dfa["document_batch_source"] = "epr"
            dfs.append(dfa)

        if os.path.exists(mct_file_path):
            avail = set(pd.read_csv(mct_file_path, nrows=0).columns)

            use_cols = []
            if columns_mct:
                for col in columns_mct:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            dfa_mct = pd.read_csv(mct_file_path, usecols=use_cols or None)

            # Rename _anonymized columns back to original names
            text_columns_map_mct = ["body_analysed", "observation_valuetext_analysed"]
            for col in text_columns_map_mct:
                anonymized_col = f"{col}_anonymized"
                if col not in dfa_mct.columns and anonymized_col in dfa_mct.columns:
                    dfa_mct = dfa_mct.rename(columns={anonymized_col: col})

            dfa_mct["document_batch_source"] = "mct"
            dfs.append(dfa_mct)

        if os.path.exists(textual_obs_files_path):
            avail = set(pd.read_csv(textual_obs_files_path, nrows=0).columns)

            use_cols = []
            if columns_to:
                for col in columns_to:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            dfa_to = pd.read_csv(textual_obs_files_path, usecols=use_cols or None)

            # Rename _anonymized columns back to original names
            text_columns_map_to = [
                "body_analysed",
                "textualObs",
                "free_text",
                "basicobs_value_analysed",
                "basicobs_itemname_analysed",
            ]
            for col in text_columns_map_to:
                anonymized_col = f"{col}_anonymized"
                if col not in dfa_to.columns and anonymized_col in dfa_to.columns:
                    dfa_to = dfa_to.rename(columns={anonymized_col: col})

            dfa_to["document_batch_source"] = "textual_obs"
            dfs.append(dfa_to)

        if os.path.exists(report_file_path):
            avail = set(pd.read_csv(report_file_path, nrows=0).columns)

            use_cols = []
            if columns_report:
                for col in columns_report:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            dfr = pd.read_csv(report_file_path, usecols=use_cols or None)

            # Rename _anonymized columns back to original names
            text_columns_map_report = [
                "body_analysed",
                "textualObs",
                "basicobs_value_analysed",
                "obscatalogmasteritem_displayname",
            ]
            for col in text_columns_map_report:
                anonymized_col = f"{col}_anonymized"
                if col not in dfr.columns and anonymized_col in dfr.columns:
                    dfr = dfr.rename(columns={anonymized_col: col})

            dfr["document_batch_source"] = "report"
            dfs.append(dfr)

        if os.path.exists(epic_notes_file_path):
            avail = set(pd.read_csv(epic_notes_file_path, nrows=0).columns)

            use_cols = []
            if columns_epic_clinical_notes:
                for col in columns_epic_clinical_notes:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            df_epic = pd.read_csv(epic_notes_file_path, usecols=use_cols or None)

            # Rename _anonymized columns back to original names
            text_columns_map_epic_notes = [
                "document_Content",
                "body_analysed",
                "document_Name",
            ]
            for col in text_columns_map_epic_notes:
                anonymized_col = f"{col}_anonymized"
                if col not in df_epic.columns and anonymized_col in df_epic.columns:
                    df_epic = df_epic.rename(columns={anonymized_col: col})

            df_epic["document_batch_source"] = "epic_clinical_notes"
            dfs.append(df_epic)

        if os.path.exists(epic_med_hist_file_path):
            avail = set(pd.read_csv(epic_med_hist_file_path, nrows=0).columns)

            use_cols = []
            if columns_epic_medical_history:
                for col in columns_epic_medical_history:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            df_med_hist = pd.read_csv(epic_med_hist_file_path, usecols=use_cols or None)

            # Rename _anonymized columns back to original names
            text_columns_map_epic_med = ["document_Comment", "body_analysed"]
            for col in text_columns_map_epic_med:
                anonymized_col = f"{col}_anonymized"
                if (
                    col not in df_med_hist.columns
                    and anonymized_col in df_med_hist.columns
                ):
                    df_med_hist = df_med_hist.rename(columns={anonymized_col: col})

            df_med_hist["document_batch_source"] = "epic_medical_history"
            dfs.append(df_med_hist)

        if os.path.exists(epic_appt_file_path):
            avail = set(pd.read_csv(epic_appt_file_path, nrows=0).columns)

            use_cols = []
            if columns_epic_clinical_notes_appointments:
                for col in columns_epic_clinical_notes_appointments:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            df_epic_appt = pd.read_csv(epic_appt_file_path, usecols=use_cols or None)

            # Rename _anonymized columns back to original names
            text_columns_map_epic_appt = ["document_Content", "body_analysed"]
            for col in text_columns_map_epic_appt:
                anonymized_col = f"{col}_anonymized"
                if (
                    col not in df_epic_appt.columns
                    and anonymized_col in df_epic_appt.columns
                ):
                    df_epic_appt = df_epic_appt.rename(columns={anonymized_col: col})

            df_epic_appt["document_batch_source"] = "epic_clinical_notes_appointments"
            dfs.append(df_epic_appt)

        if os.path.exists(epic_imaging_file_path):
            avail = set(pd.read_csv(epic_imaging_file_path, nrows=0).columns)

            use_cols = []
            if columns_epic_imaging_reports:
                for col in columns_epic_imaging_reports:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            df_epic_imaging = pd.read_csv(
                epic_imaging_file_path,
                usecols=use_cols or None,
            )

            # Rename _anonymized columns back to original names
            text_columns_map_epic_imaging = ["document_Content", "body_analysed"]
            for col in text_columns_map_epic_imaging:
                anonymized_col = f"{col}_anonymized"
                if (
                    col not in df_epic_imaging.columns
                    and anonymized_col in df_epic_imaging.columns
                ):
                    df_epic_imaging = df_epic_imaging.rename(
                        columns={anonymized_col: col},
                    )

            df_epic_imaging["document_batch_source"] = "epic_imaging_reports"
            dfs.append(df_epic_imaging)

        if os.path.exists(epic_orders_file_path):
            avail = set(pd.read_csv(epic_orders_file_path, nrows=0).columns)

            use_cols = []
            if columns_epic_orders:
                for col in columns_epic_orders:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            df_epic_orders = pd.read_csv(
                epic_orders_file_path,
                usecols=use_cols or None,
            )

            # Rename _anonymized columns back to original names
            text_columns_map_epic_orders = ["document_Content", "body_analysed"]
            for col in text_columns_map_epic_orders:
                anonymized_col = f"{col}_anonymized"
                if (
                    col not in df_epic_orders.columns
                    and anonymized_col in df_epic_orders.columns
                ):
                    df_epic_orders = df_epic_orders.rename(
                        columns={anonymized_col: col},
                    )

            df_epic_orders["document_batch_source"] = "epic_orders"
            dfs.append(df_epic_orders)

        if os.path.exists(epic_lab_results_file_path):
            avail = set(pd.read_csv(epic_lab_results_file_path, nrows=0).columns)

            use_cols = []
            if columns_epic_lab_results:
                for col in columns_epic_lab_results:
                    if col in avail:
                        use_cols.append(col)
                    elif f"{col}_anonymized" in avail:
                        use_cols.append(f"{col}_anonymized")

            df_epic_lab = pd.read_csv(
                epic_lab_results_file_path,
                usecols=use_cols or None,
            )

            # Rename _anonymized columns back to original names
            text_columns_map_epic_lab = [
                "document_Content",
                "body_analysed",
                "document_Name",
            ]
            for col in text_columns_map_epic_lab:
                anonymized_col = f"{col}_anonymized"
                if (
                    col not in df_epic_lab.columns
                    and anonymized_col in df_epic_lab.columns
                ):
                    df_epic_lab = df_epic_lab.rename(columns={anonymized_col: col})

            df_epic_lab["document_batch_source"] = "epic_lab_results"
            dfs.append(df_epic_lab)

        if not dfs:
            return pd.DataFrame()

        all_docs = pd.concat(dfs, ignore_index=True)

        # Debug: log columns in merged data before rename
        logger.info(
            f"[CSV merge] BEFORE anonymized column renaming -Columns: {list(all_docs.columns)}",
        )
        for col in ["body_analysed", "body_analysed_anonymized"]:
            if col in all_docs.columns:
                nan_count = all_docs[col].isna().sum()
                sample = str(all_docs[col].iloc[0])[:30] if len(all_docs) > 0 else None
                logger.info(
                    f"[CSV merge] Column '{col}': NaN={nan_count}, first='{sample}'",
                )

        # Rename _anonymized columns if originals don't exist (fallback for any missed renames)
        text_columns_map_csv = {
            "epr": ["body_analysed"],
            "mct": ["body_analysed", "observation_valuetext_analysed"],
            "textual_obs": [
                "body_analysed",
                "textualObs",
                "free_text",
                "basicobs_value_analysed",
                "basicobs_itemname_analysed",
            ],
            "report": [
                "body_analysed",
                "textualObs",
                "basicobs_value_analysed",
                "obscatalogmasteritem_displayname",
            ],
            "epic_clinical_notes": [
                "document_Content",
                "body_analysed",
                "document_Name",
            ],
            "epic_medical_history": ["document_Comment", "body_analysed"],
            "epic_orders": ["document_Content", "body_analysed"],
            "epic_imaging_reports": ["document_Content", "body_analysed"],
            "epic_clinical_notes_appointments": ["document_Content", "body_analysed"],
            "epic_lab_results": ["document_Content", "body_analysed", "document_Name"],
        }

        # Rename _anonymized columns if originals don't exist
        for source_name, text_cols in text_columns_map_csv.items():
            if "document_batch_source" not in all_docs.columns:
                continue
            df_for_source = all_docs[all_docs["document_batch_source"] == source_name]
            if df_for_source.empty:
                continue

            # Build rename dict for this source
            rename_dict = {}
            cols_to_drop = []

            for col in text_cols:
                anonymized_col = f"{col}_anonymized"
                if anonymized_col in all_docs.columns and col not in all_docs.columns:
                    rename_dict[anonymized_col] = col
                    cols_to_drop.append(anonymized_col)

            # Apply renaming using a copy to avoid SettingWithCopyWarning
            if rename_dict:
                logger.info(
                    f"[CSV merge] Renaming {source_name} columns: {rename_dict}",
                )
                mask = all_docs["document_batch_source"] == source_name
                all_docs.loc[mask, list(rename_dict.keys())] = all_docs.loc[
                    mask,
                    list(rename_dict.values()),
                ].values

    if merge_columns and not all_docs.empty:
        for col1, col2 in [
            ("updatetime", "observationdocument_recordeddtm"),
            ("observationdocument_recordeddtm", "updatetime"),
            ("document_guid", "observation_guid"),
            ("document_description", "obscatalogmasteritem_displayname"),
            ("body_analysed", "observation_valuetext_analysed"),
            ("body_analysed", "document_Content"),
            ("body_analysed", "document_Comment"),
        ]:
            if col1 in all_docs.columns and col2 in all_docs.columns:
                all_docs[col1] = all_docs[col1].fillna(all_docs[col2])

    return all_docs.reset_index(drop=True)


def join_docs_to_annots(
    annots_df: pd.DataFrame,
    docs_temp: pd.DataFrame,
    drop_duplicates: bool = True,
) -> pd.DataFrame:
    """Merge two DataFrames based on the 'document_guid' column.

    Args:
    ----
        annots_df: The DataFrame containing annotations.
        docs_temp: The DataFrame containing documents.
        drop_duplicates: If True, drops duplicated columns from `docs_temp`
            before merging.

    Returns:
    -------
        A merged DataFrame.

    """
    if drop_duplicates:
        # Get the sets of column names
        annots_columns_set = set(annots_df.columns)
        docs_columns_set = set(docs_temp.columns)

        # Identify duplicated column names
        duplicated_columns = annots_columns_set.intersection(docs_columns_set)
        # Assuming 'document_guid' is a unique identifier
        duplicated_columns.remove("document_guid")
        if duplicated_columns:
            logger.info(f"Duplicated columns found: {duplicated_columns}")
            # Drop duplicated columns from docs_temp
            docs_temp_dropped = docs_temp.drop(columns=duplicated_columns)
        else:
            docs_temp_dropped = docs_temp

    # Merge the DataFrames on 'document_guid' column
    return pd.merge(annots_df, docs_temp_dropped, on="document_guid", how="left")


def get_annots_joined_to_docs(
    config_obj: Any,
    pat2vec_obj: Any,
    nrows: int | None = None,
) -> str | pd.DataFrame:
    """Builds and merges document and annotation dataframes, then joins them.

    Returns the path to the joined CSV file, or a sampled DataFrame if nrows is set.
    This function processes data in small patient-level batches to avoid RAM spikes.
    """
    filename = "annots_joined_docs_full.csv"

    logger.info("Building joined annotations and documents incrementally...")

    # Internal retriever that performs the join per patient
    def joined_retriever(pat_id: str, cfg: Any) -> pd.DataFrame:
        # Restrict columns during join to avoid loading unused text into RAM
        annots = retrieve_pat_annots_mct_epr(
            pat_id,
            cfg,
            columns_epr=EMPTY_ANNOT_COLS,
            columns_mct=EMPTY_ANNOT_COLS,
            columns_to=EMPTY_ANNOT_COLS,
            columns_report=EMPTY_ANNOT_COLS,
            columns_epic_clinical_notes=EMPTY_ANNOT_COLS,
            columns_epic_clinical_notes_appointments=EMPTY_ANNOT_COLS,
            columns_epic_imaging_reports=EMPTY_ANNOT_COLS,
            columns_epic_medical_history=EMPTY_ANNOT_COLS,
            columns_epic_orders=EMPTY_ANNOT_COLS,
        )
        if annots.empty:
            return pd.DataFrame()

        docs = retrieve_pat_docs_mct_epr(  # type: ignore
            pat_id,
            cfg,
            columns_epr=DOC_STANDARD_COLS,
            columns_mct=DOC_STANDARD_COLS,
            columns_to=DOC_STANDARD_COLS,
            columns_report=DOC_STANDARD_COLS,
            columns_epic_clinical_notes=DOC_STANDARD_COLS,
            columns_epic_clinical_notes_appointments=DOC_STANDARD_COLS,
            columns_epic_imaging_reports=DOC_STANDARD_COLS,
            columns_epic_medical_history=DOC_STANDARD_COLS,
            columns_epic_orders=DOC_STANDARD_COLS,
            columns_epic_lab_results=DOC_STANDARD_COLS,
        )
        if docs.empty:
            return annots

        return join_docs_to_annots(annots, docs, drop_duplicates=True)

    # Union of standard columns for the final joined output
    DOC_STANDARD_COLS = [
        "client_idcode",
        "document_guid",
        "document_description",
        "body_analysed",
        "updatetime",
        "clientvisit_visitidcode",
        "document_batch_source",
        "observationdocument_recordeddtm",
        "obscatalogmasteritem_displayname",
        "observation_valuetext_analysed",
        "basicobs_entered",
        "basicobs_itemname_analysed",
        "textualObs",
        "basicobs_guid",
        "document_Content",
        "document_CreatedWhen",
        "document_Name",
        "id",
        "document_Author",
        "document_AuthorSpecialty",
        "document_EncounterEpicCsn",
        "document_EncounterKey",
        "document_Comment",
        "document_OrderClass",
        "document_LabResultEpicId",
    ]
    JOINED_COLS = list(dict.fromkeys(EMPTY_ANNOT_COLS + DOC_STANDARD_COLS))

    # We use _generic_merged_builder which handles the chunked appending to disk.
    # No DB sources needed here because retrieve_pat_* methods handle DB logic internally.
    final_path = _generic_merged_builder(
        all_pat_list=pat2vec_obj.all_patient_list,
        config_obj=config_obj,
        output_filename=filename,
        standard_cols=JOINED_COLS,
        db_sources=[],
        file_retriever=joined_retriever,
        overwrite=True,
        chunk_size=1,  # One patient at a time to keep RAM flat
    )

    logger.info(f"Join complete. Data saved to {final_path}")
    if nrows is not None:
        return pd.read_csv(final_path, nrows=nrows)

    return final_path


def merge_demographics_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all demographics data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_demographics.csv",
        standard_cols=[
            "client_idcode",
            "client_firstname",
            "client_lastname",
            "client_dob",
            "client_gendercode",
            "client_racecode",
            "client_deceaseddtm",
            "updatetime",
        ],
        db_sources=[("raw_data", "raw_demographics", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_demo_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_demo_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
    )


def merge_textual_obs_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 1,
) -> str:
    """Merge all textual observations data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 1, large text content)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_textual_obs.csv",
        standard_cols=[
            "client_idcode",
            "basicobs_guid",
            "textualObs",
            "basicobs_entered",
            "clientvisit_visitidcode",
        ],
        db_sources=[("raw_data", "raw_textual_obs", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_textual_obs_document_batch_path, f"{p}.csv"))
            if os.path.isfile(
                os.path.join(c.pre_textual_obs_document_batch_path, f"{p}.csv"),
            )
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_reports_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 1,
) -> str:
    """Merge all reports data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 1, large text content)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_reports.csv",
        standard_cols=[
            "client_idcode",
            "document_guid",
            "body_analysed",
            "updatetime",
            "clientvisit_visitidcode",
        ],
        db_sources=[("raw_data", "raw_reports", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_document_batch_path_reports, f"{p}.csv"))
            if os.path.isfile(
                os.path.join(c.pre_document_batch_path_reports, f"{p}.csv"),
            )
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_bmi_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all BMI data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_bmi.csv",
        standard_cols=[
            "observation_guid",
            "client_idcode",
            "obscatalogmasteritem_displayname",
            "observation_valuetext_analysed",
            "observationdocument_recordeddtm",
            "clientvisit_visitidcode",
        ],
        db_sources=[("raw_data", "raw_bmi", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_bmi_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_bmi_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_bloods_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Builds a merged CSV file of bloods data from patient batch files or database.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_bloods.csv",
        standard_cols=[
            "client_idcode",
            "basicobs_itemname_analysed",
            "basicobs_value_numeric",
            "basicobs_entered",
            "clientvisit_serviceguid",
            "updatetime",
        ],
        db_sources=[("raw_data", "raw_bloods", None)],
        file_retriever=retrieve_pat_bloods,
        overwrite=overwrite,
        float_format="%.6f",
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_news_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all NEWS data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_news.csv",
        standard_cols=[
            "observation_guid",
            "client_idcode",
            "obscatalogmasteritem_displayname",
            "observation_valuetext_analysed",
            "observationdocument_recordeddtm",
            "clientvisit_visitidcode",
        ],
        db_sources=[("raw_data", "raw_news", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_news_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_news_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_height_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all height data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_height.csv",
        standard_cols=[
            "observation_guid",
            "client_idcode",
            "obscatalogmasteritem_displayname",
            "observation_valuetext_analysed",
            "observationdocument_recordeddtm",
            "clientvisit_visitidcode",
        ],
        db_sources=[("raw_data", "raw_height", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_height_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_height_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_weight_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all weight data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_weight.csv",
        standard_cols=[
            "observation_guid",
            "client_idcode",
            "obscatalogmasteritem_displayname",
            "observation_valuetext_analysed",
            "observationdocument_recordeddtm",
            "clientvisit_visitidcode",
        ],
        db_sources=[("raw_data", "raw_weight", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_weight_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_weight_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_diagnostics_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all diagnostics data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_diagnostics.csv",
        standard_cols=[
            "client_idcode",
            "order_guid",
            "order_name",
            "order_summaryline",
            "order_holdreasontext",
            "order_entered",
            "clientvisit_visitidcode",
            "order_performeddtm",
            "order_createdwhen",
        ],
        db_sources=[("raw_data", "raw_diagnostics", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_diagnostics_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_diagnostics_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_drugs_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all drugs data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_drugs.csv",
        standard_cols=[
            "client_idcode",
            "order_guid",
            "order_name",
            "order_summaryline",
            "order_holdreasontext",
            "order_entered",
            "clientvisit_visitidcode",
            "order_performeddtm",
            "order_createdwhen",
        ],
        db_sources=[("raw_data", "raw_drugs", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_drugs_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_drugs_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_epic_medical_history_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all Epic medical history data that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_epic_medical_history.csv",
        standard_cols=[
            "client_idcode",
            "document_CreatedWhen",
            "document_Name",
            "document_Diagnosis",
            "document_Status",
            "document_SourceId",
            "document_Comment",
        ],
        db_sources=[("raw_data", "raw_epic_medical_history", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_epic_medical_history_batch_path, f"{p}.csv"))
            if os.path.isfile(
                os.path.join(c.pre_epic_medical_history_batch_path, f"{p}.csv"),
            )
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_epic_imaging_reports_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 1,
) -> str:
    """Merge all Epic imaging reports data that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 1, large text content)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_epic_imaging_reports.csv",
        standard_cols=[
            "client_idcode",
            "document_CreatedWhen",
            "document_Name",
            "document_ImagingModality",
            "document_StudyStatus",
            "document_AccessionNumber",
            "document_Content",
        ],
        db_sources=[("raw_data", "raw_epic_imaging_reports", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_epic_imaging_reports_batch_path, f"{p}.csv"))
            if os.path.isfile(
                os.path.join(c.pre_epic_imaging_reports_batch_path, f"{p}.csv"),
            )
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_epic_clinical_notes_appointments_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 1,
) -> str:
    """Merge all Epic clinical notes appointments data that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 1, large text content)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_epic_clinical_notes_appointments.csv",
        standard_cols=[
            "client_idcode",
            "document_CreatedWhen",
            "document_Name",
            "document_EncounterEpicCsn",
            "document_EncounterKey",
            "document_Content",
        ],
        db_sources=[("raw_data", "raw_epic_clinical_notes_appointments", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(
                os.path.join(
                    c.pre_epic_clinical_notes_appointments_batch_path,
                    f"{p}.csv",
                ),
            )
            if os.path.isfile(
                os.path.join(
                    c.pre_epic_clinical_notes_appointments_batch_path,
                    f"{p}.csv",
                ),
            )
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_appointments_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
) -> str:
    """Merge all appointments data from database and raise ValueError if empty.

    Args:
    ----
        all_pat_list: List of patient IDs to include in the merge
        config_obj: Configuration object with database connection info
        overwrite: If True, regenerate CSV even if it exists

    Returns:
    -------
        Path to merged CSV file

    Raises:
    ------
        ValueError: If no appointments data was found in database

    """
    from pat2vec.util.helper_functions import get_all_features

    all_data = get_all_features(config_obj)

    if all_data.empty:
        msg = "merge_appointments_csv() returned empty DataFrame — no data found in database"
        raise ValueError(
            msg,
        )

    proj_name = config_obj.proj_name
    root_path = getattr(config_obj, "root_path", "")
    output_dir = os.path.join(root_path or "", proj_name, "outputs")
    os.makedirs(output_dir, exist_ok=True)
    merged_path = os.path.join(output_dir, "merged_appointments.csv")

    if overwrite or not os.path.exists(merged_path):
        all_data.to_csv(merged_path, index=False)

    return merged_path


def merge_epic_encounters_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all Epic encounters data that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_epic_encounters.csv",
        standard_cols=[
            "client_idcode",
            "activity_AdmissionDate",
            "activity_DischargeDate",
            "activity_Department",
            "activity_Type",
            "activity_VisitClass",
            "activity_HospitalService",
        ],
        db_sources=[("raw_data", "raw_epic_encounters", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_epic_encounters_batch_path, f"{p}.csv"))
            if os.path.isfile(
                os.path.join(c.pre_epic_encounters_batch_path, f"{p}.csv"),
            )
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_epic_lab_results_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all Epic lab results data that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_epic_lab_results.csv",
        standard_cols=[
            "client_idcode",
            "document_CreatedWhen",
            "document_Name",
            "document_Content",
            "document_CollectedDate",
            "document_LabResultEpicId",
            "document_Fields.valueText",
            "id",
        ],
        db_sources=[("raw_data", "raw_epic_lab_results", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_epic_lab_results_batch_path, f"{p}.csv"))
            if os.path.isfile(
                os.path.join(c.pre_epic_lab_results_batch_path, f"{p}.csv"),
            )
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_epic_orders_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all Epic orders data that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_epic_orders.csv",
        standard_cols=[
            "client_idcode",
            "document_Name",
            "document_OrderClass",
            "document_OrderDate",
            "document_OrderStatus",
            "document_UpdatedWhen",
            "document_Content",
        ],
        db_sources=[("raw_data", "raw_epic_orders", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_epic_orders_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_epic_orders_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_epic_clinical_notes_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 1,
) -> str:
    """Merge all Epic clinical notes data that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 1, large text content)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_epic_clinical_notes.csv",
        standard_cols=[
            "client_idcode",
            "document_PatientDurableKey",
            "document_CreatedWhen",
            "document_Content",
            "document_Name",
            "document_Author",
            "document_AuthorSpecialty",
            "id",
        ],
        db_sources=[("raw_data", "raw_epic_clinical_notes", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_epic_clinical_notes_batch_path, f"{p}.csv"))
            if os.path.isfile(
                os.path.join(c.pre_epic_clinical_notes_batch_path, f"{p}.csv"),
            )
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_epic_patients_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all Epic patient demographic data that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_epic_patients.csv",
        standard_cols=[
            "client_idcode",
            "patient_Age",
            "patient_Gender",
            "patient_Ethnicity",
            "patient_SmokingStatus",
            "patient_MaritalStatus",
            "patient_IsCancer",
            "patient_DateOfDeath",
        ],
        db_sources=[("raw_data", "raw_epic_patients", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_epic_patients_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_epic_patients_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_covid_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all COVID data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_covid.csv",
        standard_cols=[
            "client_idcode",
            "basicobs_guid",
            "basicobs_itemname_analysed",
            "basicobs_value_analysed",
            "basicobs_entered",
            "clientvisit_visitidcode",
        ],
        db_sources=[("raw_data", "raw_covid", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_misc_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_misc_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def _merge_observation_sub_type(
    all_pat_list: list[str],
    config_obj: Any,
    table_name: str,
    output_name: str,
    overwrite: bool,
    display_name: str | None = None,
    chunk_size: int = 500,
) -> str:
    """Helper to merge specific sub-types of clinical observations.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        table_name: Database table name
        output_name: Output filename prefix
        overwrite: Whether to overwrite existing output file
        display_name: Optional filter for specific observation_displayname
        chunk_size: Number of patients to process per chunk (default 500)

    """

    def sub_type_filter(df: pd.DataFrame) -> pd.DataFrame:
        if display_name and "obscatalogmasteritem_displayname" in df.columns:
            return df[df["obscatalogmasteritem_displayname"] == display_name]
        return df

    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename=f"merged_{output_name}.csv",
        standard_cols=[
            "observation_guid",
            "client_idcode",
            "obscatalogmasteritem_displayname",
            "observation_valuetext_analysed",
            "observationdocument_recordeddtm",
            "clientvisit_visitidcode",
        ],
        db_sources=[("raw_data", table_name, None)],
        file_retriever=lambda p, c: (
            pd.read_csv(os.path.join(c.pre_obs_batch_path, f"{p}.csv"))
            if os.path.isfile(os.path.join(c.pre_obs_batch_path, f"{p}.csv"))
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="client_idcode",
    )


def merge_smoking_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all smoking status data.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _merge_observation_sub_type(
        all_pat_list,
        config_obj,
        "raw_smoking",
        "smoking",
        overwrite,
    )


def merge_vte_status_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all VTE status data.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _merge_observation_sub_type(
        all_pat_list,
        config_obj,
        "raw_vte",
        "vte_status",
        overwrite,
    )


def merge_hosp_site_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all hospital site data.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _merge_observation_sub_type(
        all_pat_list,
        config_obj,
        "raw_hospsite",
        "hosp_site",
        overwrite,
    )


def merge_core_resus_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all resuscitation status data.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _merge_observation_sub_type(
        all_pat_list,
        config_obj,
        "raw_resus",
        "core_resus",
        overwrite,
    )


def merge_core_02_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all core oxygen saturation data.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _merge_observation_sub_type(
        all_pat_list,
        config_obj,
        "raw_core_02",
        "core_02",
        overwrite,
    )


def merge_bed_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all bed location data.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _merge_observation_sub_type(
        all_pat_list,
        config_obj,
        "raw_bed",
        "bed",
        overwrite,
    )


def merge_ascribe_translog_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
    chunk_size: int = 500,
) -> str:
    """Merge all ascribe translog data (files or DB) that match the patient list.

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file
        chunk_size: Number of patients to process per chunk (default 500)

    """
    return _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_ascribe_translog.csv",
        standard_cols=[
            "nhsnumber",
            "casenumber",
            "description",
            "kind",
            "logdatetime",
            "ward",
            "consultant",
            "specialty",
            "transtype",
            "storesdescription",
            "directioncode",
            "pack_quantity",
        ],
        db_sources=[("raw_data", "raw_ascribe_translog", None)],
        file_retriever=lambda p, c: (
            pd.read_csv(
                os.path.join(c.pre_ascribe_translog_batch_path, f"{p}.csv"),
            )
            if os.path.isfile(
                os.path.join(c.pre_ascribe_translog_batch_path, f"{p}.csv"),
            )
            else pd.DataFrame()
        ),
        overwrite=overwrite,
        chunk_size=chunk_size,
        patient_id_col="nhsnumber",
    )


def merge_deprivation_index_csv(
    all_pat_list: list[str],
    config_obj: Any,
    overwrite: bool = False,
) -> str:
    """Merge deprivation index data from the features database table.

    Deprivation index values are stored in the 'features.features' table during pat_maker.
    This function retrieves these values and creates a merged CSV with columns:
    - client_idcode
    - imd_rank
    - imd_decile

    Args:
        all_pat_list: List of patient IDs to process
        config_obj: Configuration object
        overwrite: Whether to overwrite existing output file

    """
    dep_enabled = (
        config_obj.main_options.get("deprivation_index", False)
        if hasattr(config_obj, "main_options")
        else False
    )

    if not dep_enabled:
        logger.info(
            "MERGING DEPRIVATION: Skipping - feature not enabled in main_options. "
            "Set main_options['deprivation_index'] = True to enable.",
        )
        directory_path = os.path.join(config_obj.root_path, "merged_batches")
        output_file_path = os.path.join(directory_path, "merged_deprivation_index.csv")
        Path(directory_path).mkdir(parents=True, exist_ok=True)
        return output_file_path

    standard_cols = ["client_idcode", "imd_rank", "imd_decile"]

    def file_retriever(pat_id: str, config: Any) -> pd.DataFrame:
        """Retrieve deprivation features for a single patient from database."""
        try:
            return get_df_from_db(
                config,
                schema="features",
                table="features",
                patient_ids=[pat_id],
                patient_id_column=config.patient_id_column_name or "client_idcode",
                columns=standard_cols,
                warn_on_missing=False,
            )
        except Exception as e:
            logger.debug(f"Failed to retrieve deprivation features for {pat_id}: {e}")
            return pd.DataFrame()

    def post_chunk_processor(df: pd.DataFrame) -> pd.DataFrame:
        """Filter and deduplicate deprivation features."""
        if df.empty:
            return df

        depr_cols = [c for c in standard_cols if c in df.columns]
        if len(depr_cols) < 2:
            logger.debug("No deprivation data columns found after filtering")
            return pd.DataFrame()

        result = df[depr_cols].drop_duplicates(subset=["client_idcode"])
        return optimize_dtypes(result)

    merged_path = _generic_merged_builder(
        all_pat_list=all_pat_list,
        config_obj=config_obj,
        output_filename="merged_deprivation_index.csv",
        standard_cols=standard_cols,
        db_sources=[("features", "features", None)],
        file_retriever=file_retriever,
        overwrite=overwrite,
        chunk_size=500,
        patient_id_col=config_obj.patient_id_column_name or "client_idcode",
        post_chunk_processor=post_chunk_processor,
    )

    if merged_path and os.path.exists(merged_path):
        logger.info(f"MERGING DEPRIVATION: Returning path: {merged_path}")
        return merged_path

    logger.warning("MERGING DEPRIVATION: No deprivation data found in features table")
    directory_path = os.path.join(config_obj.root_path, "merged_batches")
    output_file_path = os.path.join(directory_path, "merged_deprivation_index.csv")
    Path(directory_path).mkdir(parents=True, exist_ok=True)
    pd.DataFrame(columns=standard_cols).to_csv(output_file_path, index=False)
    return output_file_path
