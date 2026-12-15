"""Tests for database_exporter module."""

import pytest
from unittest.mock import MagicMock, patch

from pat2vec.util.database_exporter import DatabaseExporter, ExportConfig


class TestExportConfig:
    """Test cases for ExportConfig dataclass."""

    def test_config_creation(self):
        """Test basic config creation with required fields."""
        config = ExportConfig(
            server="localhost",
            driver="ODBC Driver 17 for SQL Server",
            databases={"testdb": "output_folder"},
        )

        assert config.server == "localhost"
        assert config.driver == "ODBC Driver 17 for SQL Server"
        assert config.databases == {"testdb": "output_folder"}
        assert config.username is None
        assert config.password is None
        assert config.authentication_method == "windows"
        assert config.check_empty is True

    def test_config_custom_values(self):
        """Test config with custom authentication."""
        config = ExportConfig(
            server="localhost",
            driver="ODBC Driver 17 for SQL Server",
            databases={"db1": "out1", "db2": "out2"},
            username="testuser",
            password="testpass",
            authentication_method="sql",
            check_empty=False,
        )

        assert config.databases == {"db1": "out1", "db2": "out2"}
        assert config.username == "testuser"
        assert config.password == "testpass"
        assert config.authentication_method == "sql"
        assert config.check_empty is False

    def test_output_folders_property(self):
        """Test output_folders property returns databases mapping."""
        expected = {"mydb": "mydb_tables", "another": "another_tables"}
        config = ExportConfig(
            server="localhost",
            driver="ODBC Driver 17 for SQL Server",
            databases=expected,
        )

        assert config.output_folders == expected


class TestDatabaseExporter:
    """Test cases for DatabaseExporter class."""

    def test_exporter_initialization(self):
        """Test exporter initialization with config."""
        config = ExportConfig(
            server="localhost",
            driver="ODBC Driver 17 for SQL Server",
            databases={"testdb": "output"},
        )

        exporter = DatabaseExporter(config)

        assert exporter.config == config

    @patch("pat2vec.util.database_exporter.sqlalchemy.create_engine")
    def test_get_db_engine_windows_auth(self, mock_create):
        """Test engine creation with Windows authentication."""
        mock_engine = MagicMock()
        mock_create.return_value = mock_engine

        config = ExportConfig(
            server="localhost",
            driver="ODBC Driver 17 for SQL Server",
            databases={"testdb": "output"},
            authentication_method="windows",
        )

        exporter = DatabaseExporter(config)

        engine = exporter.get_db_engine("testdb")

        assert engine is not None
        mock_create.assert_called_once()

    def test_get_db_engine_sql_auth_raises_without_credentials(self):
        """Test that SQL auth raises when credentials missing."""
        config = ExportConfig(
            server="localhost",
            driver="ODBC Driver 17 for SQL Server",
            databases={"testdb": "output"},
            authentication_method="sql",
        )

        exporter = DatabaseExporter(config)

        with pytest.raises(ValueError, match="Username and password required"):
            exporter.get_db_engine("testdb")

    @patch("pat2vec.util.database_exporter.sqlalchemy.create_engine")
    def test_get_db_engine_sql_auth_with_credentials(self, mock_create):
        """Test SQL auth works with credentials."""
        mock_engine = MagicMock()
        mock_create.return_value = mock_engine

        config = ExportConfig(
            server="localhost",
            driver="ODBC Driver 17 for SQL Server",
            databases={"testdb": "output"},
            username="testuser",
            password="testpass",
            authentication_method="sql",
        )

        exporter = DatabaseExporter(config)

        engine = exporter.get_db_engine("testdb")

        assert engine is not None
        mock_create.assert_called_once()

    @patch("pat2vec.util.database_exporter.DatabaseExporter.export_database_tables")
    def test_export_all_returns_dict(self, mock_export):
        """Test that export_all returns a dictionary."""
        mock_export.return_value = {
            "tables_exported": 0,
            "tables_skipped": 0,
            "tables_failed": 0,
            "errors": [],
            "schema_file": None,
        }

        config = ExportConfig(
            server="localhost",
            driver="ODBC Driver 17 for SQL Server",
            databases={"testdb": "output"},
        )

        exporter = DatabaseExporter(config)

        results = exporter.export_all()

        assert isinstance(results, dict)
