"""Setup toy SQLite fixture with known joint structure for testing."""

import sqlite3
from pathlib import Path

TEST_DB = Path(__file__).parent / "test_joint_dist.db"


def setup_test_database(db_path: Path | None = None) -> str:
    """Create a test database with known joint structure.

    The structure simulates pat2vec's raw_data_* tables with:
    - Item A about 5 (categorical item code)
    - Item B about 100 (categorical item code)
    - Table-specific columns
    - Correlated panel values

    Returns:
        Path to created database

    Example:
        >>> db_path = setup_test_database()
        >>> conn = sqlite3.connect(db_path)

    """
    if db_path is None:
        db_path = TEST_DB

    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(db_path))
    cursor = conn.cursor()

    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_data_raw_bloods (
            client_idcode TEXT,
            updatetime TEXT,
            basicobs_itemname_analysed TEXT,
            basicobs_value_numeric REAL
        )
    """,
    )

    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_data_raw_demographics (
            client_idcode TEXT,
            updatetime TEXT
        )
    """,
    )

    bloods_data = [
        ("PAT_001", "2024-01-15T10:30:00", "Sodium", 140.5),
        ("PAT_001", "2024-01-15T10:30:00", "Potassium", 4.2),
        ("PAT_001", "2024-01-16T09:00:00", "Sodium", 138.0),
        ("PAT_001", "2024-01-16T09:00:00", "Potassium", 4.5),
        ("PAT_002", "2024-02-20T14:45:00", "Sodium", 142.0),
        ("PAT_002", "2024-02-20T14:45:00", "Potassium", 3.8),
        ("PAT_002", "2024-02-21T08:00:00", "Sodium", 145.0),
        ("PAT_002", "2024-02-21T08:00:00", "Potassium", 4.1),
        ("PAT_003", "2024-03-10T11:20:00", "Sodium", 135.0),
        ("PAT_003", "2024-03-10T11:20:00", "Potassium", 5.0),
    ]

    cursor.executemany(
        "INSERT INTO raw_data_raw_bloods VALUES (?, ?, ?, ?)",
        bloods_data,
    )

    demographics_data = [
        ("PAT_001", "2024-01-01T00:00:00"),
        ("PAT_002", "2024-02-01T00:00:00"),
        ("PAT_003", "2024-03-01T00:00:00"),
    ]

    cursor.executemany(
        "INSERT INTO raw_data_raw_demographics VALUES (?, ?)",
        demographics_data,
    )

    conn.commit()
    conn.close()

    return str(db_path)


if __name__ == "__main__":
    db_path = setup_test_database()
    print(f"Test database created at: {db_path}")
