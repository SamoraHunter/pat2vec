"""Database utilities for simplified API."""

import os
from pathlib import Path


def check_sqlite_db_integrity(db_path: str) -> tuple[bool, list]:
    """Check SQLite database file integrity including WAL/SHM files.

    Args:
        db_path: Path to SQLite .db file

    Returns:
        Tuple of (is_valid, missing_files)
        - is_valid: True if all required files exist
        - missing_files: List of expected but missing file paths

    """
    base_path = Path(db_path)

    # Check if DB file exists
    if not os.path.exists(base_path):
        return False, [str(base_path)]

    try:
        import sqlite3

        conn = sqlite3.connect(str(base_path))
        cursor = conn.cursor()
        cursor.execute("PRAGMA journal_mode;")
        journal_mode = cursor.fetchone()[0]
        conn.close()

        missing = []
        if journal_mode == "wal":
            for ext in ["-wal", "-shm"]:
                wal_path = str(base_path) + ext
                if not os.path.exists(wal_path):
                    missing.append(wal_path)
        return len(missing) == 0, missing
    except Exception:
        # Cannot check journal_mode - be conservative
        missing = []
        for ext in ["-wal", "-shm"]:
            wal_path = str(base_path) + ext
            if os.path.exists(wal_path):
                missing.append(wal_path)
        return len(missing) == 0, missing


def ensure_safe_db_access(db_path: str) -> str:
    """Access SQLite database safely.

    For user-copied databases that are no longer being written to:
    - Returns the original path directly
    - User can handle any remaining issues by ensuring DB is not locked

    For actively-written databases (rare use case):
    - The caller should stop writes first before accessing

    Args:
        db_path: Path to SQLite .db file

    Returns:
        Original database path for direct access

    """
    # Return original path - caller will handle connection
    return db_path


def get_config_for_db(
    db_path: str,
    proj_name: str = "project",
    root_path: str | None = None,
):
    """Create minimal config object for database backend using just a db path.

    Args:
        db_path: Path to SQLite database file
        proj_name: Project name (used for output directory paths)
        root_path: Project root directory. If None, uses default project structure

    Returns:
        Config object with db_engine and root_path attributes set

    """
    from pat2vec.util.config_pat2vec import config_class

    # Ensure parent directory exists before creating config
    db_dir = os.path.dirname(db_path)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    config_dict = {
        "proj_name": proj_name,
        "storage_backend": "database",
        "db_connection_string": f"sqlite:///{db_path}",
    }
    if root_path is not None:
        config_dict["root_path"] = root_path

    return config_class(**config_dict)
