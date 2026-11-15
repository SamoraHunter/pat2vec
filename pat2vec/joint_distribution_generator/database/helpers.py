"""User-friendly helpers for pat2vec database operations with JointDistributionGenerator.

This module provides convenience functions to simplify loading pat2vec databases:

## Helper Functions

### `get_pat2vec_tables(db_path, include_annotations=True)`
Get all pat2vec raw data tables from a SQLite database.

Args:
    db_path: Path to the pat2vec-generated SQLite database
    include_annotations: Whether to include annotation tables (default: True)

Returns:
    List of table names

Example:
    >>> tables = get_pat2vec_tables("/tmp/pat2vec.db")
    ['raw_data_raw_epr_docs', 'annotations_ann_epr_docs']

### `get_pat2vec_config(db_path, id_column='client_idcode')`
Create a DatabaseConfig with auto-detected pat2vec tables.

 This function automatically:
 1. Detects all raw_data_* and annotations_* tables in the database
 2. Maps each table to its time column and value columns
 3. Returns a ready-to-use DatabaseConfig

Args:
    db_path: Path to the pat2vec-generated SQLite database
    id_column: Name of patient ID column (default: 'client_idcode')

Returns:
    DatabaseConfig ready for use with JointDistributionGenerator

Example:
    >>> from pat2vec.joint_distribution_generator import JointDistributionGenerator
    >>> config = get_pat2vec_config("/tmp/pat2vec.db")
    >>> generator = JointDistributionGenerator(config)
    >>> generator.connect()
    True

### `create_config_from_tables(db_path, tables, id_column='client_idcode')`
Create a DatabaseConfig with specified tables (manual selection).

Args:
    db_path: Path to the pat2vec database
    tables: List of table names to include
    id_column: Name of patient ID column

Returns:
    DatabaseConfig configured for specified tables

Example:
    >>> config = create_config_from_tables(
    ...     "/tmp/pat2vec.db",
    ...     ["raw_data_raw_epr_docs", "annotations_ann_mct_docs"]
    ... )

### `get_table_info(db_path)`
Get information about each pat2vec table's schema.

Args:
    db_path: Path to the pat2vec database

Returns:
    Dict mapping tables to their time and value columns

Example:
    >>> info = get_table_info("/tmp/pat2vec.db")
    >>> print(info["raw_data_raw_epr_docs"])
    {'time_col': 'updatetime', 'value_cols': ['body_analysed']}

"""

import sqlite3

from pat2vec.joint_distribution_generator.data_models.database import (
    DatabaseConfig,
    DatabaseType,
)

# Mapping of pat2vec tables to their time and value columns
PAT2VEC_TABLE_SCHEMA = {
    "raw_data_raw_epr_docs": (
        "updatetime",
        ["body_analysed", "document_description"],
    ),
    "raw_data_raw_mct_docs": (
        "updatetime",
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    "raw_data_raw_textual_obs": (
        "updatetime",
        ["basicobs_value_numeric", "basicobs_itemname_analysed"],
    ),
    "raw_data_raw_bloods": (
        "updatetime",
        ["basicobs_value_numeric", "basicobs_itemname_analysed"],
    ),
    "raw_data_raw_bmi": (
        None,
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    "raw_data_raw_demographics": ("updatetime", []),
    "raw_data_raw_smoking": (
        None,
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    "raw_data_raw_obs_core_spo2": (
        None,
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    "raw_data_raw_bed": (
        None,
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    "raw_data_raw_vte": (
        None,
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    "raw_data_raw_hospsite": (
        None,
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    "raw_data_raw_resus": (
        None,
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    "raw_data_raw_news": (
        None,
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    "raw_data_raw_diagnostics": (None, ["order_name"]),
    "raw_data_raw_drugs": (None, ["order_name"]),
    "raw_data_raw_core_02": (
        None,
        ["obscatalogmasteritem_displayname", "observation_valuetext_analysed"],
    ),
    # Annotation tables ( MedCAT annotations )
    "annotations_ann_epr_docs": (
        "updatetime",
        [
            "pretty_name",
            "cui",
            "type_ids",
            "types",
            "source_value",
            "detected_name",
            "acc",
            "context_similarity",
            "start",
            "end",
            "Time_Value",
            "Presence_Value",
            "Subject_Value",
        ],
    ),
    "annotations_ann_mct_docs": (
        "observationdocument_recordeddtm",
        [
            "pretty_name",
            "cui",
            "type_ids",
            "types",
            "source_value",
            "detected_name",
            "acc",
            "context_similarity",
            "start",
            "end",
            "Time_Value",
            "Presence_Value",
            "Subject_Value",
            "text_sample",
            "full_doc",
        ],
    ),
    "annotations_ann_textual_obs": (
        "basicobs_entered",
        [
            "pretty_name",
            "cui",
            "type_ids",
            "types",
            "source_value",
            "detected_name",
            "acc",
            "context_similarity",
            "start",
            "end",
            "Time_Value",
            "Presence_Value",
            "Subject_Value",
        ],
    ),
    "annotations_ann_epic_clinical_notes": (
        "updatetime",
        [
            "pretty_name",
            "cui",
            "type_ids",
            "types",
            "source_value",
            "detected_name",
            "acc",
            "context_similarity",
            "start",
            "end",
            "Time_Value",
            "Presence_Value",
            "Subject_Value",
        ],
    ),
}


def get_pat2vec_tables(db_path: str, include_annotations: bool = True) -> list[str]:
    """Get all pat2vec tables from a SQLite database.

    Args:
        db_path: Path to the pat2vec-generated SQLite database
        include_annotations: Whether to include annotation tables (default: True)

    Returns:
        List of table names

    Example:
        >>> get_pat2vec_tables("/tmp/pat2vec.db")
        ['raw_data_raw_epr_docs', 'annotations_ann_epr_docs']

    """
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        if include_annotations:
            tables_query = (
                "SELECT name FROM sqlite_master WHERE type='table' AND "
                "(name LIKE 'raw_data_%' OR name LIKE 'annotations_%')"
            )
        else:
            tables_query = "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'raw_data_%'"
        cursor.execute(tables_query)
        tables = [t[0] for t in cursor.fetchall()]
    finally:
        conn.close()
    return tables


def get_pat2vec_config(
    db_path: str,
    id_column: str = "client_idcode",
) -> DatabaseConfig:
    """Create a DatabaseConfig with auto-detected pat2vec tables.

    This function automatically:
    1. Detects all raw_data_* and annotations_* tables in the database
    2. Maps each table to its time column and value columns
    3. Returns a ready-to-use DatabaseConfig

    Args:
        db_path: Path to the pat2vec-generated SQLite database
        id_column: Name of patient ID column (default: 'client_idcode')

    Returns:
        DatabaseConfig configured for auto-detected tables

    Example:
        >>> from pat2vec.joint_distribution_generator import JointDistributionGenerator
        >>> config = get_pat2vec_config("/tmp/pat2vec.db")
        >>> generator = JointDistributionGenerator(config)
        >>> generator.connect()
        True

    """
    tables = get_pat2vec_tables(db_path, include_annotations=True)

    time_columns: dict[str, str] = {}
    value_columns: dict[str, list[str]] = {}

    for table in tables:
        if table in PAT2VEC_TABLE_SCHEMA:
            time_col, val_cols = PAT2VEC_TABLE_SCHEMA[table]
            time_columns[table] = time_col
            value_columns[table] = val_cols

    return DatabaseConfig(
        db_type=DatabaseType.LEGACY,
        db_path=db_path,
        tables=tables,
        id_column=id_column,
        time_columns=time_columns,
        value_columns=value_columns,
    )


def create_config_from_tables(
    db_path: str,
    tables: list[str],
    id_column: str = "client_idcode",
) -> DatabaseConfig:
    """Create a DatabaseConfig with specified tables.

    Useful when you want to select specific tables rather than detecting all.

    Args:
        db_path: Path to the pat2vec database
        tables: List of table names to include
        id_column: Name of patient ID column

    Returns:
        DatabaseConfig configured for specified tables

    Example:
        >>> config = create_config_from_tables(
        ...     "/tmp/pat2vec.db",
        ...     ["raw_data_raw_epr_docs", "annotations_ann_mct_docs"]
        ... )

    """
    time_columns: dict[str, str] = {}
    value_columns: dict[str, list[str]] = {}

    for table in tables:
        if table in PAT2VEC_TABLE_SCHEMA:
            time_col, val_cols = PAT2VEC_TABLE_SCHEMA[table]
            time_columns[table] = time_col
            value_columns[table] = val_cols

    return DatabaseConfig(
        db_type=DatabaseType.LEGACY,
        db_path=db_path,
        tables=tables,
        id_column=id_column,
        time_columns=time_columns,
        value_columns=value_columns,
    )


def get_table_info(db_path: str, include_annotations: bool = True) -> dict[str, dict]:
    """Get information about each pat2vec table's schema.

    Args:
        db_path: Path to the pat2vec database
        include_annotations: Whether to include annotation tables

    Returns:
        Dict mapping tables to their time and value columns

    Example:
        >>> info = get_table_info("/tmp/pat2vec.db")
        >>> print(info["raw_data_raw_epr_docs"])
        {'time_col': 'updatetime', 'value_cols': ['body_analysed']}

    """
    tables = get_pat2vec_tables(db_path, include_annotations)
    info: dict[str, dict] = {}

    for table in tables:
        if table in PAT2VEC_TABLE_SCHEMA:
            time_col, val_cols = PAT2VEC_TABLE_SCHEMA[table]
            info[table] = {
                "time_col": time_col,
                "value_cols": val_cols,
            }

    return info
