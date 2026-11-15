"""Loader for legacy Elasticsearch-based data."""

import logging
import sqlite3

import pandas as pd

from pat2vec.joint_distribution_generator.data_models.database import DatabaseConfig

from .base_loader import BaseDataLoader

logger = logging.getLogger(__name__)


class LegacyDataLoader(BaseDataLoader):
    """Database loader for legacy Elasticsearch-based SQLite databases."""

    def __init__(self, config: DatabaseConfig):
        super().__init__(config)
        self.connection = None
        self.cursor = None

    def connect(self) -> bool:
        """Establish SQLite connection to legacy database."""
        try:
            if not self.db_path or not self.db_path.exists():
                logger.error(f"Database file not found: {self.db_path}")
                return False
            self.connection = sqlite3.connect(str(self.db_path))
            self.cursor = self.connection.cursor()
            self.connected = True
            logger.info(f"Connected to legacy database: {self.db_path}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to legacy database: {e}")
            self.connected = False
            return False

    def disconnect(self) -> None:
        """Close SQLite connection."""
        if self.connection:
            self.connection.close()
            self.connection = None
            self.cursor = None
            self.connected = False
            logger.info("Disconnected from legacy database")

    def load_patient_records(
        self,
        patient_ids=None,
        date_start=None,
        date_end=None,
    ) -> pd.DataFrame:
        """Load records for specified patients from all configured tables."""
        self.ensure_connected()

        all_dataframes = []

        # Define the target schema (all columns we want)
        all_columns = [self.config.id_column]

        # Add time columns
        for table in self.config.tables:
            if self.config.time_columns.get(table):
                time_col = self.config.time_columns[table]
                if time_col not in all_columns:
                    all_columns.append(time_col)

        # Add value columns
        for table in self.config.tables:
            if table in self.config.value_columns:
                for col in self.config.value_columns[table]:
                    if col not in all_columns:
                        all_columns.append(col)

        # Also add source_table to identify origin
        all_columns.append("source_table")

        for table in self.config.tables:
            time_col = self.config.time_columns.get(table)

            columns_to_select = [self.config.id_column]
            if time_col and time_col not in columns_to_select:
                columns_to_select.append(time_col)

            # Select actual value columns that exist in this table
            existing_value_cols = []
            if table in self.config.value_columns:
                for col in self.config.value_columns[table]:
                    try:
                        cursor = self.connection.cursor()
                        cursor.execute(f'SELECT {col} FROM "{table}" LIMIT 1')
                        existing_value_cols.append(col)
                    except Exception as e:
                        logger.debug(f"Column {col} not in table {table}: {e}")

            columns_to_select.extend(existing_value_cols)

            select_clause = ", ".join(columns_to_select)
            query = (
                f"SELECT {select_clause}, '{table}' as source_table FROM \"{table}\""
            )

            conditions = []
            if patient_ids:
                placeholders = ",".join(["?" for _ in patient_ids])
                conditions.append(f"{self.config.id_column} IN ({placeholders})")

            if time_col and (date_start or date_end):
                if date_start:
                    conditions.append(
                        f"{time_col} >= '{date_start.isoformat()}'",
                    )
                if date_end:
                    conditions.append(
                        f"{time_col} < '{date_end.isoformat()}'",
                    )

            if conditions:
                query += " WHERE " + " AND ".join(conditions)

            logger.debug(f"Loading table {table}: {query}")

            try:
                df = pd.read_sql_query(query, self.connection, params=patient_ids or [])
                all_dataframes.append(df)
            except Exception as e:
                logger.error(f"Failed to load table {table}: {e}")

        if not all_dataframes:
            return pd.DataFrame()

        # Concatenate all dataframes
        full_df = pd.concat(all_dataframes, ignore_index=True)

        # Add missing columns with None values
        for col in all_columns:
            if col not in full_df.columns:
                full_df[col] = None

        # Reorder columns to match target schema
        if "source_table" in full_df.columns:
            full_df = full_df[all_columns]
        else:
            full_df["source_table"] = "unknown"
            full_df = full_df[all_columns]

        return full_df

    def get_patient_ids(self) -> list[str]:
        """Get all unique patient IDs from the database."""
        self.ensure_connected()
        id_col = self.config.id_column

        if len(self.config.tables) == 1:
            query = f'SELECT DISTINCT {id_col} FROM "{self.config.tables[0]}"'
        else:
            union_parts = " UNION ALL ".join(
                [f'SELECT {id_col} FROM "{t}"' for t in self.config.tables],
            )
            query = f"SELECT DISTINCT {id_col} FROM ({union_parts})"

        try:
            result = pd.read_sql_query(query, self.connection)
            return result[id_col].tolist()
        except Exception as e:
            logger.error(f"Failed to get patient IDs: {e}")
            return []

    def get_table_columns(self, table_name: str) -> list[str]:
        """Get column names for a specific table."""
        self.ensure_connected()
        try:
            self.cursor.execute(f"PRAGMA table_info({table_name})")
            return [row[1] for row in self.cursor.fetchall()]
        except Exception as e:
            logger.error(f"Failed to get columns for {table_name}: {e}")
            return []

    def execute_query(self, query: str, params=None) -> pd.DataFrame:
        """Execute a custom SQL query."""
        self.ensure_connected()
        try:
            return pd.read_sql_query(query, self.connection, params=params or ())
        except Exception as e:
            logger.error(f"Custom query failed: {e}")
            return pd.DataFrame()
