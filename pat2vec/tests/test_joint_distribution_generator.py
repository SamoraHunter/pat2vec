"""Unit tests for joint distribution generator."""

import json
import sqlite3
from pathlib import Path

import pandas as pd
import pytest

from pat2vec.joint_distribution_generator import (
    DatabaseConfig,
    DatabaseType,
    JointDistributionGenerator,
)


@pytest.fixture
def sample_database(tmp_path):
    """Create a sample SQLite database for testing."""
    db_path = tmp_path / "test_joint_dist.db"
    conn = db_path.open("w").close()
    conn = sqlite3.connect(str(db_path))
    cursor = conn.cursor()

    cursor.execute(
        """
        CREATE TABLE epr_documents (
            client_idcode TEXT,
            updatetime TEXT,
            body_analysed TEXT,
            document_description TEXT
        )
    """
    )

    for i in range(10):
        cursor.execute(
            "INSERT INTO epr_documents VALUES (?, ?, ?, ?)",
            (f"PAT_{i:06d}", "2023-01-01T10:00:00", f"Note for patient {i}", "EPR"),
        )

    cursor.execute(
        """
        CREATE TABLE observations (
            client_idcode TEXT,
            observationdocument_recordeddtm TEXT,
            obscatalogmasteritem_displayname TEXT,
            observation_valuetext_analysed TEXT
        )
    """
    )

    obs_types = ["OBS BMI", "Smoking Status", "VTE Risk"]
    values = ["Normal", "Abnormal", "Pending"]

    for i in range(10):
        for j in range(3):
            cursor.execute(
                "INSERT INTO observations VALUES (?, ?, ?, ?)",
                (
                    f"PAT_{i:06d}",
                    f"2023-0{i + 1:02d}-01T10:00:00",
                    obs_types[j],
                    values[i % 3],
                ),
            )

    cursor.execute(
        """
        CREATE TABLE basic_observations (
            client_idcode TEXT,
            basicobs_entered TEXT,
            basicobs_value_numeric REAL,
            basicobs_itemname_analysed TEXT
        )
    """
    )

    for i in range(5):
        for j in range(2):
            cursor.execute(
                "INSERT INTO basic_observations VALUES (?, ?, ?, ?)",
                (
                    f"PAT_{i:06d}",
                    f"2023-0{i + 1:02d}-15T12:00:00",
                    20 + i * 2 + j,
                    "Weight",
                ),
            )

    conn.commit()
    conn.close()

    return db_path


@pytest.fixture
def generator_config(sample_database):
    """Create a default database configuration."""
    return DatabaseConfig(
        db_type=DatabaseType.LEGACY,
        db_path=str(sample_database),
        tables=["epr_documents", "observations", "basic_observations"],
        id_column="client_idcode",
        time_columns={
            "epr_documents": "updatetime",
            "observations": "observationdocument_recordeddtm",
            "basic_observations": "basicobs_entered",
        },
        value_columns={
            "epr_documents": ["body_analysed", "document_description"],
            "observations": [
                "observation_valuetext_analysed",
                "obscatalogmasteritem_displayname",
            ],
            "basic_observations": [
                "basicobs_value_numeric",
                "basicobs_itemname_analysed",
            ],
        },
    )


class TestJointDistributionGenerator:
    """Tests for JointDistributionGenerator."""

    def test_initialization(self):
        """Test generator initialization."""
        config = DatabaseConfig(
            db_type=DatabaseType.LEGACY,
            db_path="/tmp/nonexistent.db",
        )
        generator = JointDistributionGenerator(config)
        assert generator.config == config
        assert generator.data_loader is None

    def test_connect_disconnect(self, generator_config):
        """Test database connection and disconnection."""
        generator = JointDistributionGenerator(generator_config)

        assert generator.connect()
        assert generator.data_loader.connected
        generator.disconnect()
        assert not generator.data_loader.connected

    def test_load_and_analyze(self, generator_config, sample_database):
        """Test data loading and analysis."""
        generator = JointDistributionGenerator(generator_config)
        generator.connect()

        _df = generator.load_and_analyze()

        assert isinstance(_df, pd.DataFrame)
        assert len(_df) > 0
        assert "source_table" in _df.columns
        assert not _df.empty

        generator.disconnect()

    def test_analyze_distributions(self, generator_config):
        """Test distribution analysis."""
        generator = JointDistributionGenerator(generator_config)
        generator.connect()
        _df = generator.load_and_analyze()

        results = generator.analyze_distributions()

        assert "categorical_distributions" in results
        assert "missingness_patterns" in results
        assert len(results["categorical_distributions"]) > 0

        generator.disconnect()

    def test_fit_distributions(self, generator_config):
        """Test distribution fitting."""
        generator = JointDistributionGenerator(generator_config)
        generator.connect()
        _df = generator.load_and_analyze()
        generator.analyze_distributions()

        results = generator.fit_distributions()

        assert isinstance(results, dict)

        generator.disconnect()

    def test_generate_synthetic_cohort(self, generator_config):
        """Test synthetic cohort generation."""
        generator = JointDistributionGenerator(generator_config)
        generator.connect()
        _df = generator.load_and_analyze()
        generator.analyze_distributions()
        generator.fit_distributions()

        cohort = generator.generate_synthetic_cohort(
            num_patients=3,
            records_per_patient=2,
        )

        assert isinstance(cohort, list)
        assert len(cohort) == 3

        for patient in cohort:
            assert "patient_id" in patient
            assert "num_records" in patient
            assert "records" in patient
            assert patient["num_records"] > 0

        generator.disconnect()

    def test_save_results_json(self, tmp_path, generator_config):
        """Test saving results as JSON."""
        generator = JointDistributionGenerator(generator_config)
        generator.connect()
        _df = generator.load_and_analyze()
        generator.analyze_distributions()
        generator.fit_distributions()

        cohort = generator.generate_synthetic_cohort(
            num_patients=2,
            records_per_patient=1,
        )

        output_dir = tmp_path / "output"
        filepath = generator.save_results(
            str(output_dir),
            cohort,
            output_format="json",
        )

        assert Path(filepath).exists()
        with open(filepath) as f:
            loaded = json.load(f)
        assert len(loaded) == 2

        generator.disconnect()

    def test_save_results_csv(self, tmp_path, generator_config):
        """Test saving results as CSV."""
        generator = JointDistributionGenerator(generator_config)
        generator.connect()
        _df = generator.load_and_analyze()
        generator.analyze_distributions()
        generator.fit_distributions()

        cohort = generator.generate_synthetic_cohort(
            num_patients=2,
            records_per_patient=1,
        )

        output_dir = tmp_path / "output"
        filepath = generator.save_results(
            str(output_dir),
            cohort,
            output_format="csv",
        )

        assert Path(filepath).exists()
        csv_df = pd.read_csv(filepath)
        assert len(csv_df) > 0

        generator.disconnect()

    def test_epic_database_config(self, tmp_path):
        """Test Epic database configuration."""
        db_path = tmp_path / "epic_test.db"
        config = DatabaseConfig.create_epic_config(str(db_path))

        assert config.db_type == DatabaseType.EPIC
        assert any("epic" in t.lower() for t in config.tables)
        assert len(config.time_columns) > 0

    def test_invalid_database(self, tmp_path):
        """Test handling of invalid database path."""
        config = DatabaseConfig(
            db_type=DatabaseType.LEGACY,
            db_path=str(tmp_path / "nonexistent.db"),
        )
        generator = JointDistributionGenerator(config)

        assert not generator.connect()


try:
    import sqlite3
except ImportError:
    pytest.skip("sqlite3 not available", allow_module_level=True)
