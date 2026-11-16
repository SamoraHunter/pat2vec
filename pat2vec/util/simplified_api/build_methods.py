"""Build methods for simplified API."""

import logging
import os

import pandas as pd
from sqlalchemy import text

from pat2vec.util.simplified_api.database import get_config_for_db


def get_all_features_simple(
    db_path: str,
    proj_name: str = "project",
    table_name: str | None = None,
) -> pd.DataFrame:
    """Retrieve all patient feature vectors from the database.

    Args:
        db_path: Path to SQLite database file
        proj_name: Project name
        table_name: Optional specific table name override

    Returns:
        DataFrame with all patient features including columns like:
            - client_idcode: Patient identifier
            - date: Time window start datetime
            - Feature columns from enabled main_options

    Raises:
        FileNotFoundError: If database file does not exist at the given path
        RuntimeError: If reading from database fails for other reasons

    """
    db_path = os.path.abspath(db_path)

    if not os.path.exists(db_path):
        msg = (
            f"Database file not found: {db_path}. "
            "Ensure the pat2vec project has been created and data has been extracted. "
            "Check that your project directory contains a .db file."
        )
        raise FileNotFoundError(msg)

    config_obj = get_config_for_db(db_path, proj_name)

    try:
        engine = config_obj.db_engine
        if not engine:
            return pd.DataFrame()

        tables_to_try = []
        if table_name:
            tables_to_try.append(table_name)
        else:
            tables_to_try.extend(["features_features", "features"])

        with engine.connect() as connection:
            for table in tables_to_try:
                try:
                    df = pd.read_sql_table(table, connection)
                    if not df.empty:
                        return df
                except Exception:
                    continue

        return pd.DataFrame()
    except Exception as e:
        msg = f"Failed to read features from {db_path}: {e}"
        raise RuntimeError(msg) from e


def extract_all_features_simple(db_path: str, proj_name: str = "project") -> int:
    """Extract all patient features by running the pat2vec pipeline.

    This function triggers the full feature extraction process for an existing
    pat2vec project's database. It loads the patient list from the database and
    runs the extraction pipeline to generate feature vectors.

    Args:
        db_path: Path to SQLite database file (e.g., "project/outputs/db.sqlite")
        proj_name: Project name (used in error messages/logging)

    Returns:
        Number of patients processed

    Raises:
        FileNotFoundError: If database file does not exist
        RuntimeError: If extraction fails

    """
    logger = logging.getLogger(__name__)

    db_path = os.path.abspath(db_path)

    if not os.path.exists(db_path):
        msg = f"Database file not found: {db_path}"
        raise FileNotFoundError(msg)

    config_obj = get_config_for_db(db_path, proj_name)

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

    if not all_pat_list:
        logger.warning("No patients found in database. Returning 0 processed.")
        return 0

    from pat2vec.main_pat2vec import main as main_pat2vec

    pat2vec_obj = main_pat2vec(
        cogstack=False,
        config_obj=config_obj,
    )

    for i, _ in enumerate(all_pat_list):
        pat2vec_obj.pat_maker(i)

    logger.info(f"Feature extraction completed for {len(all_pat_list)} patients")
    return len(all_pat_list)
