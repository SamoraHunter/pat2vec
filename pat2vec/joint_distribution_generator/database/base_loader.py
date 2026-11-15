"""Base loader class for database operations."""

import logging
from abc import ABC, abstractmethod
from datetime import datetime
from pathlib import Path

import pandas as pd

from pat2vec.joint_distribution_generator.data_models.database import DatabaseConfig

logger = logging.getLogger(__name__)


class BaseDataLoader(ABC):
    """Base class for database loaders.

    Args:
        config: DatabaseConfig instance with connection parameters.

    Attributes:
        config: The configuration object
        db_path: Path to the database file
        connected: Whether a connection is established

    """

    def __init__(self, config: DatabaseConfig):
        self.config = config
        self.db_path = Path(config.db_path) if config.db_path else None
        self.connected = False

    @abstractmethod
    def connect(self) -> bool:
        """Establish database connection.

        Returns:
            True if connection successful.

        """

    @abstractmethod
    def disconnect(self) -> None:
        """Close database connection."""

    @abstractmethod
    def load_patient_records(
        self,
        patient_ids: list[str] | None = None,
        date_start: datetime | None = None,
        date_end: datetime | None = None,
    ) -> pd.DataFrame:
        """Load records for specified patients.

        Args:
            patient_ids: List of patient IDs to load. If None, loads all.
            date_start: Start datetime filter (inclusive).
            date_end: End datetime filter (exclusive).

        Returns:
            DataFrame containing the loaded records.

        """

    @abstractmethod
    def get_patient_ids(self) -> list[str]:
        """Get list of all patient IDs in database.

        Returns:
            List of unique patient ID codes.

        """

    @abstractmethod
    def get_table_columns(self, table_name: str) -> list[str]:
        """Get column names for a specific table.

        Args:
            table_name: Name of the table.

        Returns:
            List of column names.

        """

    def ensure_connected(self) -> None:
        """Ensures database is connected, raises if not."""
        if not self.connected:
            msg = "Database not connected. Call connect() first."
            raise RuntimeError(msg)

    def load_and_filter(
        self,
        patient_ids: list[str] | None = None,
        date_start: datetime | None = None,
        date_end: datetime | None = None,
    ) -> dict[str, pd.DataFrame]:
        """Load data from all configured tables.

        Args:
            patient_ids: List of patient IDs to filter by.
            date_start: Start datetime for filtering.
            date_end: End datetime for filtering.

        Returns:
            Dictionary mapping table names to DataFrames.

        """
        self.ensure_connected()
        result = {}
        for table in self.config.tables:
            try:
                df = self.load_patient_records(patient_ids, date_start, date_end)
                if not df.empty:
                    result[table] = df
                    logger.info(
                        f"Loaded {len(df)} records from table '{table}'",
                    )
            except Exception as e:
                logger.warning(f"Failed to load table '{table}': {e}")
        return result
