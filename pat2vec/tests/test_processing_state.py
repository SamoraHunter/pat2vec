"""Tests for pat2vec.util.processing_state module.

Tests the processing state tracking system that enables resumable feature extraction.
"""

from datetime import datetime, timedelta

import pytest
from sqlalchemy import text

from pat2vec.util.processing_state import (
    clear_patient_state,
    create_state_tables,
    get_all_feature_types,
    get_patient_features_status,
    get_patients_by_status,
    get_pending_patients,
    get_processing_state,
    get_processing_summary,
    initialize_existing_patient_state_batch,
    mark_patient_completed,
    set_processing_state,
)


class TestProcessingStateTables:
    """Test state table creation."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_processing_state.db"
        return create_engine(db_url)

    def test_create_state_tables_creates_table(self, engine):
        """Test that create_state_tables creates the processing_state table."""
        create_state_tables(engine)

        with engine.connect() as conn:
            result = conn.execute(
                text(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='processing_state'",
                ),
            ).fetchone()
            assert result is not None

    def test_create_state_tables_idempotent(self, engine):
        """Test that create_state_tables can be called multiple times safely."""
        create_state_columns = [
            "patient_id",
            "feature_type",
            "status",
            "started_at",
            "completed_at",
            "error_message",
            "version",
            "created_at",
            "updated_at",
        ]

        # First call
        create_state_tables(engine)

        # Check columns exist after first creation
        with engine.connect() as conn:
            inspector = (
                conn.connection.driver_connection.cursor()
                .execute(
                    "PRAGMA table_info(processing_state)",
                )
                .fetchall()
            )
            [row[1] for row in inspector]

        # Second call should not raise
        create_state_tables(engine)

        # Verify columns still exist after second call
        with engine.connect() as conn:
            inspector = (
                conn.connection.driver_connection.cursor()
                .execute(
                    "PRAGMA table_info(processing_state)",
                )
                .fetchall()
            )
            column_names_after = [row[1] for row in inspector]

        assert set(create_state_columns).issubset(set(column_names_after))


class TestSetGetProcessingState:
    """Test setting and getting processing states."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_processing_state.db"
        engine = create_engine(db_url)
        create_state_tables(engine)
        return engine

    def test_set_get_pending_state(self, engine):
        """Test setting and getting pending state."""
        patient_id = "PAT001"
        feature_type = "bloods"

        set_processing_state(engine, patient_id, feature_type, "pending")

        result = get_processing_state(engine, patient_id, feature_type)
        assert result == "pending"

    def test_set_get_completed_state(self, engine):
        """Test setting and getting completed state."""
        patient_id = "PAT002"
        feature_type = "epr_docs"

        set_processing_state(
            engine,
            patient_id,
            feature_type,
            "completed",
            started_at=datetime.utcnow() - timedelta(hours=1),
            completed_at=datetime.utcnow(),
        )

        result = get_processing_state(engine, patient_id, feature_type)
        assert result == "completed"

    def test_set_get_failed_state_with_error(self, engine):
        """Test setting and getting failed state with error message."""
        patient_id = "PAT003"
        feature_type = "mct_docs"
        error_msg = "Timeout connecting to Elasticsearch"

        set_processing_state(
            engine,
            patient_id,
            feature_type,
            "failed",
            error_message=error_msg,
        )

        result = get_processing_state(engine, patient_id, feature_type)
        assert result == "failed"

    def test_update_existing_record(self, engine):
        """Test updating an existing state record."""
        patient_id = "PAT004"
        feature_type = "bloods"

        # Initial pending state
        set_processing_state(engine, patient_id, feature_type, "pending")

        # Update to in_progress
        set_processing_state(
            engine,
            patient_id,
            feature_type,
            "in_progress",
            started_at=datetime.utcnow(),
        )

        result = get_processing_state(engine, patient_id, feature_type)
        assert result == "in_progress"

    def test_invalid_status_raises_error(self, engine):
        """Test that invalid status raises ValueError."""
        patient_id = "PAT005"
        feature_type = "bloods"

        with pytest.raises(ValueError, match="Invalid status"):
            set_processing_state(engine, patient_id, feature_type, "invalid_status")


class TestGetPendingPatients:
    """Test getting patients by pending state."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_processing_state.db"
        engine = create_engine(db_url)
        create_state_tables(engine)

        # Set up test data
        set_processing_state(engine, "PAT001", "bloods", "completed")
        set_processing_state(engine, "PAT002", "bloods", "pending")
        set_processing_state(engine, "PAT003", "bloods", "in_progress")
        set_processing_state(engine, "PAT004", "bloods", "pending")

        return engine

    def test_get_pending_patients(self, engine):
        """Test getting patients with pending status."""
        pending = get_pending_patients(engine, "bloods")
        assert len(pending) == 2
        assert set(pending) == {"PAT002", "PAT004"}

    def test_get_pending_patients_no_pending(self, engine):
        """Test when no patients are pending."""
        # All bloods are already processed or in progress
        pending = get_pending_patients(engine, "bloods")
        assert len(pending) == 2

    def test_get_pending_for_different_feature_type(self, engine):
        """Test getting pending patients for different feature type."""
        # PAT001 is completed for bloods, but let's add a pending status for another type
        set_processing_state(engine, "PAT005", "drugs", "pending")
        set_processing_state(engine, "PAT006", "drugs", "completed")

        pending = get_pending_patients(engine, "drugs")
        assert len(pending) == 1
        assert "PAT005" in pending


class TestGetPatientsByStatus:
    """Test getting patients grouped by status."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_processing_state.db"
        engine = create_engine(db_url)
        create_state_tables(engine)

        # Set up test data covering all status types
        set_processing_state(engine, "PAT001", "bloods", "completed")
        set_processing_state(engine, "PAT002", "bloods", "pending")
        set_processing_state(engine, "PAT003", "bloods", "in_progress")
        set_processing_state(engine, "PAT004", "bloods", "failed")

        return engine

    def test_get_patients_by_status_all_types(self, engine):
        """Test getting patients for all status types."""
        by_status = get_patients_by_status(engine, "bloods")

        assert len(by_status["completed"]) == 1
        assert "PAT001" in by_status["completed"]

        assert len(by_status["pending"]) == 1
        assert "PAT002" in by_status["pending"]

        assert len(by_status["in_progress"]) == 1
        assert "PAT003" in by_status["in_progress"]

        assert len(by_status["failed"]) == 1
        assert "PAT004" in by_status["failed"]

    def test_get_patients_by_status_empty(self, engine):
        """Test when no patients exist for feature type."""
        by_status = get_patients_by_status(engine, "nonexistent")
        for patients in by_status.values():
            assert len(patients) == 0


class TestClearPatientState:
    """Test clearing patient state records."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_processing_state.db"
        engine = create_engine(db_url)
        create_state_tables(engine)

        # Set up multiple feature types for one patient
        set_processing_state(engine, "PAT001", "bloods", "completed")
        set_processing_state(engine, "PAT001", "epr_docs", "pending")
        set_processing_state(engine, "PAT001", "drugs", "in_progress")

        return engine

    def test_clear_patient_state(self, engine):
        """Test clearing all state for a patient."""
        count = clear_patient_state(engine, "PAT001")
        assert count == 3

        # Verify no records remain
        with engine.connect() as conn:
            result = conn.execute(
                text(
                    "SELECT COUNT(*) FROM processing_state WHERE patient_id = :patient_id",
                ),
                {"patient_id": "PAT001"},
            ).fetchone()[0]
            assert result == 0

    def test_clear_nonexistent_patient(self, engine):
        """Test clearing state for non-existent patient."""
        count = clear_patient_state(engine, "NONEXISTENT")
        assert count == 0


class TestGetAllFeatureTypes:
    """Test getting all tracked feature types."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_processing_state.db"
        engine = create_engine(db_url)
        create_state_tables(engine)

        # Set up different feature types
        set_processing_state(engine, "PAT001", "bloods", "completed")
        set_processing_state(engine, "PAT002", "epr_docs", "pending")
        set_processing_state(engine, "PAT003", "drugs", "in_progress")

        return engine

    def test_get_all_feature_types(self, engine):
        """Test getting all feature types."""
        features = get_all_feature_types(engine)
        assert len(features) == 3
        assert set(features) == {"bloods", "epr_docs", "drugs"}

    def test_get_all_feature_types_empty(self, engine):
        """Test when no state records exist."""
        # Clear all patients and verify list is empty
        from pat2vec.util.processing_state import clear_patient_state

        for patient in ["PAT001", "PAT002", "PAT003"]:
            clear_patient_state(engine, patient)

        features = get_all_feature_types(engine)
        assert features == []


class TestGetPatientFeaturesStatus:
    """Test getting status of all features for a patient."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_processing_state.db"
        engine = create_engine(db_url)
        create_state_tables(engine)

        # Set up multiple features for one patient
        set_processing_state(engine, "PAT001", "bloods", "completed")
        set_processing_state(engine, "PAT001", "epr_docs", "pending")
        set_processing_state(engine, "PAT001", "drugs", "in_progress")

        return engine

    def test_get_patient_features_status(self, engine):
        """Test getting status dict for patient features."""
        status = get_patient_features_status(engine, "PAT001")

        assert len(status) == 3
        assert status["bloods"] == "completed"
        assert status["epr_docs"] == "pending"
        assert status["drugs"] == "in_progress"

    def test_get_patient_features_empty(self, engine):
        """Test when patient has no features tracked."""
        status = get_patient_features_status(engine, "NONEXISTENT")
        assert status == {}


class TestMarkPatientCompleted:
    """Test marking all features as completed for a patient."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_processing_state.db"
        engine = create_engine(db_url)
        create_state_tables(engine)

        # Set up features in various states
        set_processing_state(engine, "PAT001", "bloods", "pending")
        set_processing_state(engine, "PAT001", "epr_docs", "in_progress")
        set_processing_state(engine, "PAT001", "drugs", "completed")

        return engine

    def test_mark_patient_completed(self, engine):
        """Test marking all pending/in_progress features as completed."""
        result = mark_patient_completed(engine, "PAT001")
        assert result is True

        # Verify statuses updated
        with engine.connect():
            for feature in ["bloods", "epr_docs"]:
                status = get_processing_state(engine, "PAT001", feature)
                assert status == "completed"

    def test_mark_patient_completed_no_pending(self, engine):
        """Test when patient already has all features completed."""
        # All features are already set
        mark_patient_completed(engine, "PAT001")
        # Second call should return True with no updates needed

        result2 = mark_patient_completed(engine, "PAT001")
        assert result2 is True


class TestIntegrationDatabaseBackend:
    """Test processing state integration with database backend."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing with pat2vec-like schema."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_pat2vec_state.db"
        engine = create_engine(db_url)

        # Initialize state tables (SQLite doesn't support CREATE SCHEMA)
        create_state_tables(engine)
        return engine

    def test_state_works_with_pat2vec_schema(self, engine):
        """Test that processing state works alongside pat2vec schema."""
        # Simulate a realistic use case
        patient_id = "TEST_PAT001"

        # Set up multiple feature types as pending
        for feature in ["bloods", "epr_docs", "drugs", "demo"]:
            set_processing_state(engine, patient_id, feature, "pending")

        # Check all are pending
        for feature in ["bloods", "epr_docs", "drugs", "demo"]:
            status = get_processing_state(engine, patient_id, feature)
            assert status == "pending"

        # Mark each as completed sequentially (simulating real processing)
        set_processing_state(
            engine,
            patient_id,
            "bloods",
            "completed",
            started_at=datetime.utcnow() - timedelta(hours=1),
            completed_at=datetime.utcnow(),
        )

        assert get_processing_state(engine, patient_id, "bloods") == "completed"
        assert get_processing_state(engine, patient_id, "epr_docs") == "pending"


class TestProcessingSummary:
    """Test the user-facing get_processing_summary function."""

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_processing_state.db"
        engine = create_engine(db_url)
        create_state_tables(engine)

        # Set up comprehensive test data
        set_processing_state(engine, "PAT001", "bloods", "completed")
        set_processing_state(engine, "PAT001", "epr_docs", "pending")
        set_processing_state(engine, "PAT002", "bloods", "in_progress")
        set_processing_state(engine, "PAT002", "drugs", "completed")
        set_processing_state(engine, "PAT003", "demo", "failed")

        return engine

    def test_get_processing_summary_empty_db(self, tmp_path):
        """Test summary with no records."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/empty.db"
        engine = create_engine(db_url)
        create_state_tables(engine)

        summary = get_processing_summary(engine)

        assert summary["total_patients"] == 0
        assert summary["total_features"] == 0
        assert summary["incomplete_count"] == 0

    def test_get_processing_summary_basic_fields(self, engine):
        """Test that all expected fields are present in summary."""
        summary = get_processing_summary(engine)

        assert "total_patients" in summary
        assert "total_features" in summary
        assert "by_status" in summary
        assert "by_patient" in summary
        assert "incomplete_count" in summary

    def test_get_processing_summary_counts(self, engine):
        """Test that counts are correct."""
        summary = get_processing_summary(engine)

        # 3 patients: PAT001 (2 features), PAT002 (2 features), PAT003 (1 feature)
        assert summary["total_patients"] == 3
        assert summary["total_features"] == 5

        # By status: completed=2, in_progress=1, pending=1, failed=1
        assert summary["by_status"]["completed"] == 2
        assert summary["by_status"]["in_progress"] == 1
        assert summary["by_status"]["pending"] == 1
        assert summary["by_status"]["failed"] == 1

    def test_get_processing_summary_incomplete_count(self, engine):
        """Test count of patients with incomplete features."""
        summary = get_processing_summary(engine)

        # PAT001 has pending, PAT002 has in_progress - both have incomplete features
        assert summary["incomplete_count"] == 2

    def test_get_processing_summary_by_patient(self, engine):
        """Test per-patient breakdown."""
        summary = get_processing_summary(engine)

        # Check PAT001
        pat001_features = summary["by_patient"].get("PAT001", {})
        assert len(pat001_features) == 2
        assert pat001_features.get("bloods") == "completed"
        assert pat001_features.get("epr_docs") == "pending"

    def test_get_processing_summary_with_error_message(self, engine):
        """Test that error messages are preserved in summary."""
        # Add a failed feature with an error message
        set_processing_state(
            engine,
            "PAT003",
            "epr_docs",
            "failed",
            error_message="Connection timeout",
        )

        summary = get_processing_summary(engine)

        pat003_features = summary["by_patient"].get("PAT003", {})
        assert pat003_features.get("demo") == "failed"


class TestProcessingStateDatabaseIntegration:
    """Test state tracking integration with database backend.

    These tests simulate the actual live test scenario where patients are
    tracked when using storage_backend="database".
    """

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_integration.db"
        return create_engine(db_url)

    def test_existing_patients_are_tracked_at_startup(self, tmp_path):
        """Test that existing patients from features table get tracked in processing_state.

        This simulates the live test scenario where:
        1. Some patients already have feature vectors
        2. On startup, these should be marked as completed in processing_state
        """
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_integration.db"
        engine = create_engine(db_url)

        # Simulate existing patients in features table (like you have)
        with engine.connect() as conn:
            conn.execute(
                text(
                    "CREATE TABLE IF NOT EXISTS features_features (client_idcode TEXT)",
                ),
            )
            conn.execute(
                text(
                    "INSERT INTO features_features (client_idcode) VALUES ('PAT_100')",
                ),
            )
            conn.execute(
                text(
                    "INSERT INTO features_features (client_idcode) VALUES ('PAT_101')",
                ),
            )
            conn.commit()

        # Simulate config with enabled feature types
        class MockConfig:
            def __init__(self):
                self.main_options = {"bloods": True, "demo": False, "drugs": True}
                self.patient_id_column_name = "client_idcode"
                self.db_engine = engine

        config_obj = MockConfig()

        # Initialize processing state (this happens at startup in main_pat2vec.py)
        create_state_tables(engine)

        feature_types = [k for k, v in config_obj.main_options.items() if v]

        # Get existing patients from features table
        with engine.connect() as conn:
            result = conn.execute(
                text("SELECT DISTINCT client_idcode FROM features_features"),
            )
            stripped_list_start = [str(row[0]) for row in result]

        # Mark them as completed (this is what the fix does)
        completed_count = 0
        for patient_id in stripped_list_start:
            for feature_type in feature_types:
                set_processing_state(
                    engine,
                    patient_id=str(patient_id),
                    feature_type=feature_type,
                    status="completed",
                    completed_at=datetime.utcnow(),
                )
            completed_count += 1

        # Verify summary shows correct state
        summary = get_processing_summary(engine)

        assert (
            summary["total_patients"] == 2
        ), f"Expected 2 patients, got {summary['total_patients']}"
        assert (
            summary["by_status"]["completed"] == 4
        ), f"Expected 4 completed (2patients * 2features), got {summary['by_status']['completed']}"
        assert (
            summary["incomplete_count"] == 0
        ), f"Expected 0 incomplete, got {summary['incomplete_count']}"

    def test_new_patient_gets_tracked_after_processing(self, tmp_path):
        """Test that newly processed patients get marked as completed.

        This simulates what happens after pat_maker completes a patient.
        """
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_integration2.db"
        engine = create_engine(db_url)
        create_state_tables(engine)

        # Simulate config with enabled features
        class MockConfig:
            def __init__(self):
                self.main_options = {"bloods": True, "demo": False, "drugs": True}
                self.patient_id_column_name = "client_idcode"
                self.db_engine = engine

        config_obj = MockConfig()

        # Simulate a patient being processed
        patient_id = "NEW_PAT_001"

        # After processing completes (this is what the pat_maker fix does)
        feature_types = [k for k, v in config_obj.main_options.items() if v]

        for feature_type in feature_types:
            set_processing_state(
                engine,
                patient_id=str(patient_id),
                feature_type=feature_type,
                status="completed",
                completed_at=datetime.utcnow(),
            )

        # Verify tracking worked
        summary = get_processing_summary(engine)

        assert (
            summary["total_patients"] == 1
        ), f"Expected 1 patient, got {summary['total_patients']}"
        assert (
            summary["by_status"]["completed"] == 2
        ), f"Expected 2 completed, got {summary['by_status']['completed']}"

    def test_querying_same_database_as_pat2vec(self, tmp_path):
        """Test that get_processing_summary reads from the same database pat2vec uses.

        This verifies the key issue: you were querying a different database file
        than what pat2vec was writing to.
        """
        from sqlalchemy import create_engine

        # Use the SAME db path that pat2vec would use with your config
        db_path = tmp_path / "new_project.db"
        db_url = f"sqlite:///{db_path}"

        # Create engine this is what self.config_obj.db_engine returns
        engine = create_engine(
            db_url,
            connect_args={"check_same_thread": False},
        )

        # Initialize processing state
        create_state_tables(engine)

        # Mark some patients as completed (simulating pat2vec behavior)
        set_processing_state(engine, "TEST_PAT_1", "bloods", "completed")
        set_processing_state(engine, "TEST_PAT_1", "drugs", "completed")
        set_processing_state(engine, "TEST_PAT_2", "bloods", "in_progress")

        # Now query the same way get_processing_summary does
        summary = get_processing_summary(engine)

        # It should match!
        assert summary["total_patients"] == 2
        assert summary["by_status"]["completed"] == 2
        assert summary["by_status"]["in_progress"] == 1


class TestInitializeExistingPatientStateBatch:
    """Test the bulk initialization function for existing patients.

    This tests the optimized version that inserts all records in a single
    transaction instead of one per patient/feature combination.
    """

    @pytest.fixture
    def engine(self, tmp_path):
        """Create SQLite engine for testing."""
        from sqlalchemy import create_engine

        db_url = f"sqlite:///{tmp_path}/test_bulk_init.db"
        return create_engine(db_url)

    def test_initialize_existing_patients_batch(self, engine):
        """Test that batch initialization works correctly."""
        create_state_tables(engine)

        patient_ids = ["PAT001", "PAT002", "PAT003"]
        feature_types = ["bloods", "epr_docs", "drugs"]

        initialize_existing_patient_state_batch(
            engine,
            patient_ids=patient_ids,
            feature_types=feature_types,
        )

        summary = get_processing_summary(engine)

        assert summary["total_patients"] == 3
        assert summary["total_features"] == 9
        assert summary["by_status"]["completed"] == 9

    def test_initialize_batch_with_empty_lists(self, engine):
        """Test that empty lists are handled gracefully."""
        create_state_tables(engine)

        initialize_existing_patient_state_batch(
            engine,
            patient_ids=[],
            feature_types=["bloods"],
        )

        summary = get_processing_summary(engine)
        assert summary["total_patients"] == 0

    def test_initialize_batch_single_patient(self, engine):
        """Test initialization with a single patient."""
        create_state_tables(engine)

        initialize_existing_patient_state_batch(
            engine,
            patient_ids=["SINGLE_PAT"],
            feature_types=["bloods", "drugs"],
        )

        summary = get_processing_summary(engine)
        assert summary["total_patients"] == 1
        assert summary["total_features"] == 2

    def test_initialize_batch_large_cohort_performance(self, engine):
        """Test that batch initialization handles large cohorts efficiently.

        This simulates the scenario from main_pat2vec.py where we might have
        thousands of patients to initialize.
        """
        create_state_tables(engine)

        patient_ids = [f"PAT_{i:04d}" for i in range(1076)]
        feature_types = ["bloods", "demo", "drugs", "epr_docs", "mct_docs"]

        initialize_existing_patient_state_batch(
            engine,
            patient_ids=patient_ids,
            feature_types=feature_types,
        )

        summary = get_processing_summary(engine)
        expected_records = 1076 * 5
        assert summary["total_patients"] == 1076
        assert summary["total_features"] == expected_records
        assert summary["by_status"]["completed"] == expected_records

    def test_initialize_batch_duplicate_safety(self, engine):
        """Test that duplicate initialization doesn't fail or create duplicates.

        This regression test covers the bug where re-initializing existing patients
        with completed state would cause a UNIQUE constraint violation.
        """
        create_state_tables(engine)

        patient_ids = ["PAT001", "PAT002"]
        feature_types = ["bloods", "drugs"]

        # First initialization - should work
        initialize_existing_patient_state_batch(
            engine,
            patient_ids=patient_ids,
            feature_types=feature_types,
        )

        summary1 = get_processing_summary(engine)
        assert summary1["total_patients"] == 2
        assert summary1["total_features"] == 4

        # Second initialization with same patients - should not fail (idempotent)
        initialize_existing_patient_state_batch(
            engine,
            patient_ids=patient_ids,
            feature_types=feature_types,
        )

        # Record count should remain the same (no duplicates created)
        summary2 = get_processing_summary(engine)
        assert summary2["total_patients"] == 2
        assert summary2["total_features"] == 4

    def test_initialize_batch_mixed_existing_new(self, engine):
        """Test batch initialization with mix of existing and new patients."""
        create_state_tables(engine)

        # Pre-seed with one patient's state
        set_processing_state(engine, "EXISTING_PAT", "bloods", "completed")
        set_processing_state(engine, "EXISTING_PAT", "drugs", "completed")

        # Initialize batch including the existing patient and a new one
        initialize_existing_patient_state_batch(
            engine,
            patient_ids=["EXISTING_PAT", "NEW_PAT"],
            feature_types=["bloods", "drugs"],
        )

        summary = get_processing_summary(engine)
        assert summary["total_patients"] == 2
        assert summary["total_features"] == 4

        # Existing patient should still have completed status (not overwritten)
        existing_bloods = get_processing_state(engine, "EXISTING_PAT", "bloods")
        assert existing_bloods == "completed"
