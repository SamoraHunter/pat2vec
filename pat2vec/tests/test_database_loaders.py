"""Tests for database loaders."""

import sqlite3
from pathlib import Path

import pytest

from pat2vec.joint_distribution_generator.data_models.database import (
    DatabaseConfig,
    DatabaseType,
)
from pat2vec.joint_distribution_generator.database.legacy_loader import LegacyDataLoader


class TestDatabaseLoaders:
    """Tests for database loaders."""

    @pytest.fixture
    def sample_db(self, tmp_path):
        """Create a sample SQLite database for testing."""
        db_path = tmp_path / "test.db"
        conn = sqlite3.connect(str(db_path))
        cursor = conn.cursor()
        cursor.execute(
            """
            CREATE TABLE epr_documents (
                client_idcode TEXT,
                updatetime TEXT,
                body_analysed TEXT
            )
        """
        )
        for i in range(5):
            cursor.execute(
                "INSERT INTO epr_documents VALUES (?, ?, ?)",
                (f"PAT_{i}", "2023-01-01", f"Note {i}"),
            )
        conn.commit()
        conn.close()
        return db_path

    def test_legacy_loader_connect(self, sample_db):
        """Test connecting to legacy database."""
        config = DatabaseConfig(
            db_type=DatabaseType.LEGACY,
            db_path=str(sample_db),
            tables=["epr_documents"],
            id_column="client_idcode",
            time_columns={"epr_documents": "updatetime"},
            value_columns={"epr_documents": ["body_analysed"]},
        )
        loader = LegacyDataLoader(config)
        assert loader.connect()

    def test_legacy_loader_load_records(self, sample_db):
        """Test loading records from legacy database."""
        config = DatabaseConfig(
            db_type=DatabaseType.LEGACY,
            db_path=str(sample_db),
            tables=["epr_documents"],
            id_column="client_idcode",
            time_columns={"epr_documents": "updatetime"},
            value_columns={"epr_documents": ["body_analysed"]},
        )
        loader = LegacyDataLoader(config)
        loader.connect()
        df = loader.load_patient_records()
        assert len(df) == 5
        assert "client_idcode" in df.columns

    def test_legacy_loader_disconnect(self, sample_db):
        """Test disconnecting from legacy database."""
        config = DatabaseConfig(
            db_type=DatabaseType.LEGACY,
            db_path=str(sample_db),
            tables=["epr_documents"],
            id_column="client_idcode",
            time_columns={"epr_documents": "updatetime"},
            value_columns={"epr_documents": ["body_analysed"]},
        )
        loader = LegacyDataLoader(config)
        loader.connect()
        assert loader.connected
        loader.disconnect()
        assert not loader.connected

    def test_invalid_database_path(self, tmp_path):
        """Test handling of invalid database path."""
        config = DatabaseConfig(
            db_type=DatabaseType.LEGACY,
            db_path=str(tmp_path / "nonexistent.db"),
            tables=["epr_documents"],
            id_column="client_idcode",
            time_columns={"epr_documents": "updatetime"},
            value_columns={"epr_documents": ["body_analysed"]},
        )
        loader = LegacyDataLoader(config)
        assert not loader.connect()

    def test_database_config_create_epic(self, tmp_path):
        """Test Epic database config creation."""
        db_path = tmp_path / "epic.db"
        config = DatabaseConfig.create_epic_config(str(db_path))
        assert config.db_type == DatabaseType.EPIC
