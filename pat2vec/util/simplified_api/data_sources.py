"""Data source methods for simplified API."""

import os

import pandas as pd
from sqlalchemy import text

from pat2vec.util.post_processing_build_methods import (
    build_merged_bloods,
    build_merged_epr_mct_annot_df,
    build_merged_epr_mct_doc_df,
)
from pat2vec.util.simplified_api.database import (
    ensure_safe_db_access,
    get_config_for_db,
)


def build_merged_docs_simple(
    db_path: str,
    proj_name: str = "project",
    overwrite: bool = False,
    chunk_size: int = 1,
    deduplicate: bool = False,
) -> str:
    """Build merged document dataframe from EPR and MCT sources.

    Args:
        db_path: Path to SQLite database file
        proj_name: Project name
        overwrite: If True, rebuild even if output file already exists
        chunk_size: Number of patients per chunk
        deduplicate: If True, removes duplicate rows based on body_analysed column with detailed logging

    Returns:
        Absolute path to output CSV file (e.g., ".../merged_batches/docs_mct_epr.csv")

    Raises:
        FileNotFoundError: If database file does not exist
        RuntimeError: If building fails

    """
    db_path = os.path.abspath(db_path)

    if os.path.isdir(db_path):
        msg = f"Path {db_path} is a directory, not a database file. "
        msg += "Specify the full path to your SQLite .db file. "
        msg += "Example: 'my_project/outputs/patients.sqlite'"
        raise FileNotFoundError(msg)
    if not os.path.exists(db_path):
        msg = f"Database file not found: {db_path}. "
        msg += (
            "If the path is a directory, add '/patients.sqlite' or your .db filename. "
        )
        msg += "Example: 'my_project/outputs/patients.sqlite'"
        raise FileNotFoundError(msg)

    # Use safe access which creates backup if needed for corrupted/locked DBs
    safe_db_path = ensure_safe_db_access(db_path)

    config_obj = get_config_for_db(safe_db_path, proj_name)

    try:
        with config_obj.db_engine.connect() as connection:
            df = pd.read_sql(
                text("SELECT DISTINCT client_idcode FROM features_features"),
                connection,
            )
            all_pat_list = df["client_idcode"].tolist()
    except Exception as e:
        msg = f"Failed to get patient list from {db_path}: {e}"
        raise RuntimeError(msg) from e

    return build_merged_epr_mct_doc_df(
        all_pat_list,
        config_obj,
        overwrite=overwrite,
        chunk_size=chunk_size,
        deduplicate=deduplicate,
    )


def build_merged_annots_simple(
    db_path: str,
    proj_name: str = "project",
    overwrite: bool = False,
    deduplicate: bool = False,
) -> str:
    """Build merged annotation dataframe from EPR and MCT sources.

    Args:
        db_path: Path to SQLite database file
        proj_name: Project name
        overwrite: If True, rebuild even if output file already exists
        deduplicate: If True, removes duplicate rows based on identifier columns with detailed logging

    Returns:
        Absolute path to output CSV file (e.g., ".../merged_batches/annots_mct_epr.csv")

    Raises:
        FileNotFoundError: If database file does not exist
        RuntimeError: If building fails

    """
    db_path = os.path.abspath(db_path)

    if os.path.isdir(db_path):
        msg = f"Path {db_path} is a directory, not a database file. "
        msg += "Specify the full path to your SQLite .db file. "
        msg += "Example: 'my_project/outputs/patients.sqlite'"
        raise FileNotFoundError(msg)
    if not os.path.exists(db_path):
        msg = f"Database file not found: {db_path}. "
        msg += (
            "If the path is a directory, add '/patients.sqlite' or your .db filename. "
        )
        msg += "Example: 'my_project/outputs/patients.sqlite'"
        raise FileNotFoundError(msg)

    safe_db_path = ensure_safe_db_access(db_path)
    config_obj = get_config_for_db(safe_db_path, proj_name)

    try:
        with config_obj.db_engine.connect() as connection:
            df = pd.read_sql(
                text("SELECT DISTINCT client_idcode FROM features_features"),
                connection,
            )
            all_pat_list = df["client_idcode"].tolist()
    except Exception as e:
        msg = f"Failed to get patient list from {db_path}: {e}"
        raise RuntimeError(msg) from e

    return build_merged_epr_mct_annot_df(
        all_pat_list,
        config_obj,
        overwrite=overwrite,
        deduplicate=deduplicate,
    )


def build_merged_bloods_simple(
    db_path: str,
    proj_name: str = "project",
    overwrite: bool = False,
) -> str:
    """Build merged bloods dataframe from all patients in database.

    Args:
        db_path: Path to SQLite database file
        proj_name: Project name
        overwrite: If True, rebuild even if output file already exists

    Returns:
        Absolute path to output CSV file (e.g., ".../merged_batches/bloods.csv")

    Raises:
        FileNotFoundError: If database file does not exist
        RuntimeError: If building fails

    """
    db_path = os.path.abspath(db_path)

    if os.path.isdir(db_path):
        msg = f"Path {db_path} is a directory, not a database file. "
        msg += "Specify the full path to your SQLite .db file. "
        msg += "Example: 'my_project/outputs/patients.sqlite'"
        raise FileNotFoundError(msg)
    if not os.path.exists(db_path):
        msg = f"Database file not found: {db_path}. "
        msg += (
            "If the path is a directory, add '/patients.sqlite' or your .db filename. "
        )
        msg += "Example: 'my_project/outputs/patients.sqlite'"
        raise FileNotFoundError(msg)

    safe_db_path = ensure_safe_db_access(db_path)
    config_obj = get_config_for_db(safe_db_path, proj_name)

    try:
        with config_obj.db_engine.connect() as connection:
            df = pd.read_sql(
                text("SELECT DISTINCT client_idcode FROM features_features"),
                connection,
            )
            all_pat_list = df["client_idcode"].tolist()
    except Exception as e:
        msg = f"Failed to get patient list from {db_path}: {e}"
        raise RuntimeError(msg) from e

    return build_merged_bloods(all_pat_list, config_obj, overwrite=overwrite)
