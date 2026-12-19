"""Tests for pat2vec.util.database_migrations module.

Tests schema version tracking, migration application, and rollback functionality.
"""

import pytest
from sqlalchemy import text

from pat2vec.util.database_migrations import (
    MigrationManager,
    get_migration_v0_4_0,
    run_migrations,
)


class TestMigrationManager:
    """Test suite for MigrationManager class."""

    @pytest.fixture
    def manager(self, tmp_path):
        """Create migration manager with temporary SQLite database."""
        db_url = f"sqlite:///{tmp_path}/test.db"
        return MigrationManager(db_url)

    def test_init_with_custom_schema(self, tmp_path):
        """Test initialization with custom schema name."""
        db_url = f"sqlite:///{tmp_path}/test.db"
        manager = MigrationManager(db_url, schema_name="custom_schema")
        assert manager.schema_name == "custom_schema"

    def test_ensure_schema_table_creates_table(self, manager):
        """Test that _ensure_schema_table creates the migrations table."""
        manager._ensure_schema_table()

        with manager.engine.connect() as conn:
            # Use correct query for SQLite (no schema-qualified table names)
            result = conn.execute(text("""
                    SELECT name FROM sqlite_master WHERE type='table' AND name='schema_migrations'
                """)).fetchone()
            assert result is not None

    def test_get_current_version_empty_database(self, manager):
        """Test get_current_version returns None for fresh database."""
        version = manager.get_current_version()
        assert version is None

    def test_get_applied_migrations_empty(self, manager):
        """Test get_applied_migrations returns empty list for new database."""
        applied = manager.get_applied_migrations()
        assert isinstance(applied, list)
        assert len(applied) == 0

    def test_has_pending_migrations_new_database(self, manager):
        """Test has_pending_migrations detects pending migrations on fresh DB."""
        available = ["v0.4.0"]
        has_pending = manager.has_pending_migrations(available)
        assert has_pending is True

    def test_has_pending_migrations_no_pending(self, manager):
        """Test has_pending_migrations returns False when all applied."""
        manager._ensure_schema_table()

        # Manually mark migration as applied (use correct table name for SQLite)
        with manager.engine.begin() as conn:
            if "sqlite" in str(manager.engine_url):
                conn.execute(text("""
                        INSERT INTO schema_migrations (version) VALUES ('v0.4.0')
                    """))
            else:
                conn.execute(text("""
                        INSERT INTO pat2vec.schema_migrations (version) VALUES ('v0.4.0')
                    """))

        available = ["v0.4.0"]
        has_pending = manager.has_pending_migrations(available)
        assert has_pending is False

    def test_apply_migration_records_version(self, manager):
        """Test apply_migration applies SQL and records in schema table."""
        version = "test_v1"
        sql_script = "CREATE TABLE test_table (id INTEGER PRIMARY KEY)"
        description = "Test migration"

        manager.apply_migration(version, sql_script, description)

        with manager.engine.connect() as conn:
            # Check table was created (SQLite)
            result = conn.execute(text("""
                    SELECT name FROM sqlite_master WHERE type='table' AND name='test_table'
                """)).fetchone()
            assert result is not None

            # Check migration recorded
            result = conn.execute(
                text("""
                    SELECT version, description FROM schema_migrations
                    WHERE version = :version
                """),
                {"version": version},
            ).fetchone()
            assert result is not None
            assert result[0] == version
            assert result[1] == description

    def test_apply_migration_duplicate_raises(self, manager):
        """Test applying same migration twice raises exception."""
        version = "dup_test"
        sql_script = ""
        description = ""

        # First application should succeed
        manager.apply_migration(version, sql_script, description)

        # Second application with unique constraint should fail
        with pytest.raises(Exception):
            manager.apply_migration(version, sql_script, description)

    def test_get_current_version_single(self, manager):
        """Test get_current_version returns most recent migration."""
        version = "v1"

        manager.apply_migration(version, "", "First migration")

        current = manager.get_current_version()
        assert current == version

    def test_get_applied_migrations_order(self, manager):
        """Test applied migrations returned in chronological order."""
        manager._ensure_schema_table()

        with manager.engine.begin() as conn:
            # Use correct table name for SQLite
            if "sqlite" in str(manager.engine_url):
                conn.execute(text("""
                        INSERT INTO schema_migrations (version) VALUES ('v2')
                    """))
                conn.execute(text("""
                        INSERT INTO schema_migrations (version) VALUES ('v1')
                    """))
            else:
                conn.execute(text("""
                        INSERT INTO pat2vec.schema_migrations (version) VALUES ('v2')
                    """))
                conn.execute(text("""
                        INSERT INTO pat2vec.schema_migrations (version) VALUES ('v1')
                    """))

        applied = manager.get_applied_migrations()
        assert applied == ["v1", "v2"]  # Sorted by applied_at

    def test_rollback_migration(self, manager):
        """Test rollback_migration removes migration record."""
        version = "to_rollback"

        manager.apply_migration(version, "", "Rollback test")

        with manager.engine.connect() as conn:
            # Use correct table name for SQLite
            if "sqlite" in str(manager.engine_url):
                result_before = conn.execute(
                    text("""
                        SELECT COUNT(*) FROM schema_migrations WHERE version = :version
                    """),
                    {"version": version},
                ).fetchone()[0]
            else:
                result_before = conn.execute(
                    text("""
                        SELECT COUNT(*) FROM pat2vec.schema_migrations WHERE version = :version
                    """),
                    {"version": version},
                ).fetchone()[0]
            assert result_before == 1

        manager.rollback_migration(version)

        with manager.engine.connect() as conn:
            # Use correct table name for SQLite
            if "sqlite" in str(manager.engine_url):
                result_after = conn.execute(
                    text("""
                        SELECT COUNT(*) FROM schema_migrations WHERE version = :version
                    """),
                    {"version": version},
                ).fetchone()[0]
            else:
                result_after = conn.execute(
                    text("""
                        SELECT COUNT(*) FROM pat2vec.schema_migrations WHERE version = :version
                    """),
                    {"version": version},
                ).fetchone()[0]
            assert result_after == 0


class TestRunMigrations:
    """Tests for the module-level run_migrations() convenience function."""

    @pytest.fixture
    def fake_migration(self, monkeypatch):
        """Replace the bundled PostgreSQL-only migration with a SQLite-compatible one."""

        def _fake() -> tuple[str, str]:
            return ("v0.0.test", "CREATE TABLE run_mig_test (id INTEGER PRIMARY KEY)")

        monkeypatch.setattr(
            "pat2vec.util.database_migrations.get_migration_v0_4_0",
            _fake,
        )

    def test_run_migrations_applies_pending(self, tmp_path, fake_migration):
        """Test run_migrations applies a pending migration and records its version."""
        db_url = f"sqlite:///{tmp_path}/run_mig.db"

        result = run_migrations(db_url)

        assert result is True

        manager = MigrationManager(db_url)
        assert manager.get_current_version() == "v0.0.test"
        assert "v0.0.test" in manager.get_applied_migrations()

        with manager.engine.connect() as conn:
            table_exists = conn.execute(
                text("""
                    SELECT name FROM sqlite_master
                    WHERE type='table' AND name='run_mig_test'
                """),
            ).fetchone()
        assert table_exists is not None

    def test_run_migrations_idempotent(self, tmp_path, fake_migration):
        """Test running migrations twice skips already-applied migrations."""
        db_url = f"sqlite:///{tmp_path}/run_mig_idem.db"

        assert run_migrations(db_url) is True
        # Second run must not raise on the unique version constraint
        assert run_migrations(db_url) is True

        manager = MigrationManager(db_url)
        assert manager.get_applied_migrations().count("v0.0.test") == 1


class TestMigrationDefinitions:
    """Test migration script definitions."""

    def test_get_migration_v0_4_0_returns_tuple(self):
        """Test get_migration_v0_4_0 returns (version, sql_script) tuple."""
        version, script = get_migration_v0_4_0()

        assert isinstance(version, str)
        assert isinstance(script, str)
        assert len(version) > 0
        assert len(script) > 0

    def test_get_migration_v0_4_0_version_format(self):
        """Test migration version follows semantic versioning."""
        version, _ = get_migration_v0_4_0()

        # Expect format like 'v0.4.0'
        assert version.startswith("v")
        assert len(version.split(".")) >= 2

    def test_get_migration_v0_4_0_contains_schema_creation(self):
        """Test migration script creates pat2vec schema."""
        _, script = get_migration_v0_4_0()

        assert "CREATE SCHEMA" in script
        assert "pat2vec" in script

    def test_get_migration_v0_4_0_contains_indexes(self):
        """Test migration script adds common indexes."""
        _, script = get_migration_v0_4_0()

        assert "CREATE INDEX" in script or "CREATE INDEX IF NOT EXISTS" in script
