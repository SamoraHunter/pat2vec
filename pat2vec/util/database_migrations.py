"""Database Migration System for pat2vec

This module provides schema version tracking and migration infrastructure.
It enables safe database schema evolution without downtime or data loss.

Usage:
    from pat2vec.util.database_migrations import run_migrations

    run_migrations("postgresql://user:password@localhost:5432/mydb")

    # Or use MigrationManager directly for finer-grained control:
    from pat2vec.util.database_migrations import MigrationManager

    manager = MigrationManager("postgresql://user:password@localhost:5432/mydb")
    current_version = manager.get_current_version()

Note:
    The bundled v0.4.0 migration script uses PostgreSQL DDL
    (CREATE SCHEMA, SERIAL, TIMESTAMP WITH TIME ZONE).

Schema Version Table:
    CREATE TABLE IF NOT EXISTS schema_migrations (
        id INTEGER PRIMARY KEY,
        version VARCHAR(50) UNIQUE NOT NULL,
        applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        description TEXT
    );

"""

import logging

from sqlalchemy import create_engine, inspect, text

logger = logging.getLogger(__name__)


class MigrationManager:
    """Manages database schema migrations for pat2vec.

    Provides:
    - Schema version tracking via `schema_migrations` table
    - Pending migration detection and application
    - Rollback capability for failed migrations

    Attributes:
        engine: SQLAlchemy engine connected to target database
        schema_name: Database schema for pat2vec tables (default: 'pat2vec')

    """

    SCHEMA_TABLE = "schema_migrations"
    DEFAULT_SCHEMA = "pat2vec"

    def __init__(self, engine_url: str, schema_name: str | None = None):
        """Initialize migration manager.

        Args:
            engine_url: Database connection string (e.g., 'postgresql://user:pass@host/db')
            schema_name: Target schema name (default: 'pat2vec')

        """
        self.engine_url = engine_url
        self.schema_name = schema_name or self.DEFAULT_SCHEMA
        self.engine = create_engine(engine_url)

    def _ensure_schema_table(self) -> None:
        """Create schema_migrations table if it doesn't exist."""
        with self.engine.connect() as conn:
            # SQLite uses 'main' schema, PostgreSQL uses custom schemas
            schema_name = "main" if "sqlite" in self.engine_url else self.schema_name

            inspector = inspect(conn)
            tables = inspector.get_table_names()

            if self.SCHEMA_TABLE not in tables:
                logger.info(
                    f"Creating {self.SCHEMA_TABLE} table (schema: '{schema_name}')",
                )
                conn.execute(
                    text(
                        f"""
                    CREATE TABLE IF NOT EXISTS {self.SCHEMA_TABLE} (
                        id INTEGER PRIMARY KEY,
                        version VARCHAR(50) UNIQUE NOT NULL,
                        applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        description TEXT
                    )
                """,
                    ),
                )
                conn.commit()

    def get_current_version(self) -> str | None:
        """Get the current schema version.

        Returns:
            Current version string or None if no migrations applied

        """
        self._ensure_schema_table()
        with self.engine.connect() as conn:
            # SQLite uses 'main' schema, PostgreSQL uses custom schemas
            if "sqlite" in self.engine_url:
                table_name = self.SCHEMA_TABLE
            else:
                table_name = f"{self.schema_name}.{self.SCHEMA_TABLE}"

            return conn.execute(
                text(
                    f"""
                SELECT version FROM {table_name}
                ORDER BY applied_at DESC LIMIT 1
            """,
                ),
            ).scalar()

    def get_applied_migrations(self) -> list[str]:
        """Get list of all applied migration versions.

        Returns:
            List of version strings in alphabetical order (semver)

        """
        self._ensure_schema_table()
        with self.engine.connect() as conn:
            # SQLite uses 'main' schema, PostgreSQL uses custom schemas
            if "sqlite" in self.engine_url:
                table_name = self.SCHEMA_TABLE
            else:
                table_name = f"{self.schema_name}.{self.SCHEMA_TABLE}"

            results = conn.execute(
                text(
                    f"""
                SELECT version FROM {table_name}
                ORDER BY version ASC
            """,
                ),
            ).fetchall()
            return [row[0] for row in results]

    def has_pending_migrations(self, available_versions: list[str]) -> bool:
        """Check if there are pending migrations.

        Args:
            available_versions: List of all available migration versions

        Returns:
            True if any pending migrations exist

        """
        applied = set(self.get_applied_migrations())
        available = set(available_versions)
        return len(available - applied) > 0

    def apply_migration(
        self,
        version: str,
        sql_script: str,
        description: str = "",
    ) -> bool:
        """Apply a single migration.

        Args:
            version: Unique version identifier (e.g., 'v0.4.0')
            sql_script: SQL statements to execute
            description: Human-readable description of changes

        Returns:
            True if successful, raises exception on failure

        """
        self._ensure_schema_table()

        logger.info(f"Applying migration {version}: {description}")

        try:
            with self.engine.begin() as conn:
                # Execute migration SQL
                if sql_script.strip():
                    conn.execute(text(sql_script))

                # Record migration in schema_migrations table
                # SQLite uses 'main' schema, PostgreSQL uses custom schemas
                if "sqlite" in self.engine_url:
                    table_name = self.SCHEMA_TABLE
                else:
                    table_name = f"{self.schema_name}.{self.SCHEMA_TABLE}"

                conn.execute(
                    text(
                        f"""
                    INSERT INTO {table_name}
                    (version, description)
                    VALUES (:version, :description)
                """,
                    ),
                    {"version": version, "description": description},
                )

            logger.info(f"Migration {version} applied successfully")
            return True

        except Exception as e:
            logger.error(f"Migration {version} failed: {e}")
            raise

    def rollback_migration(self, version: str) -> bool:
        """Rollback a specific migration.

        Args:
            version: Version to rollback

        Returns:
            True if successful

        """
        self._ensure_schema_table()

        logger.warning(f"Rolling back migration {version}")

        try:
            with self.engine.begin() as conn:
                # SQLite uses 'main' schema, PostgreSQL uses custom schemas
                if "sqlite" in self.engine_url:
                    table_name = self.SCHEMA_TABLE
                else:
                    table_name = f"{self.schema_name}.{self.SCHEMA_TABLE}"

                conn.execute(
                    text(
                        f"""
                    DELETE FROM {table_name}
                    WHERE version = :version
                """,
                    ),
                    {"version": version},
                )

            logger.info(f"Migration {version} rolled back successfully")
            return True

        except Exception as e:
            logger.error(f"Rollback of {version} failed: {e}")
            raise


def get_migration_v0_4_0() -> tuple[str, str]:
    """Get schema migration for v0.4.0 (first production migration).

    Creates initial schema structure and adds critical indexes.

    Returns:
        Tuple of (version_string, sql_script)

    """
    version = "v0.4.0"
    script = """
-- Create pat2vec schema if not exists
CREATE SCHEMA IF NOT EXISTS pat2vec;

-- Raw data tables
CREATE TABLE IF NOT EXISTS raw_data.raw_bloods (
    id SERIAL PRIMARY KEY,
    client_idcode VARCHAR(100) NOT NULL,
    basicobs_entered TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw_data.raw_drugs (
    id SERIAL PRIMARY KEY,
    client_idcode VARCHAR(100) NOT NULL,
    order_entered TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Feature tables
CREATE TABLE IF NOT EXISTS pat2vec.feature_vectors (
    id SERIAL PRIMARY KEY,
    client_idcode VARCHAR(100) NOT NULL,
    reference_date DATE NOT NULL,
    feature_name VARCHAR(255) NOT NULL,
    feature_value TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(client_idcode, reference_date, feature_name)
);

-- Add common indexes
CREATE INDEX IF NOT EXISTS idx_raw_bloods_client ON raw_data.raw_bloods(client_idcode);
CREATE INDEX IF NOT EXISTS idx_raw_drugs_client ON raw_data.raw_drugs(client_idcode);
CREATE INDEX IF NOT EXISTS idx_feature_vectors_client ON pat2vec.feature_vectors(client_idcode);

-- Update version
COMMENT ON SCHEMA pat2vec IS 'pat2vec schema v0.4.0';
"""
    return version, script


def run_migrations(engine_url: str) -> bool:
    """Run all pending migrations.

    Args:
        engine_url: Database connection string

    Returns:
        True if all migrations successful

    """
    manager = MigrationManager(engine_url)

    # Define available migrations in chronological order.
    # get_migration_v0_4_0() returns a (version, sql_script) tuple.
    v040_version, v040_script = get_migration_v0_4_0()
    migrations = [
        (
            v040_version,
            v040_script,
            "Create initial schema structure and critical indexes",
        ),
    ]

    # Check for pending migrations
    current_version = manager.get_current_version()

    if not current_version:
        logger.info("No migrations applied. This is a new database.")

    applied = manager.get_applied_migrations()

    for version, sql_script, description in migrations:
        if version not in applied:
            try:
                manager.apply_migration(version, sql_script, description)
            except Exception:
                logger.error(f"Migration {version} failed and rolled back")
                raise
        else:
            logger.debug(f"Migration {version} already applied, skipping")

    return True
