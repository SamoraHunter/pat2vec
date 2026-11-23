"""Processing State Tracking System for pat2vec

This module provides a database-backed system for tracking patient processing state.
It enables safe, resumable feature extraction by maintaining explicit state records.

State Values:
    - pending: Feature type not yet processed for this patient
    - in_progress: Feature type currently being processed (with optional lock)
    - completed: Feature type successfully processed for this patient
    - failed: Processing attempted but failed with error message

Usage:
    from pat2vec.util.processing_state import (
        create_state_tables,
        get_processing_state,
        set_processing_state,
        get_pending_patients,
        clear_patient_state,
    )

    # Initialize state tracking (call once at startup)
    create_state_tables(engine)

    # Mark feature as pending for a patient
    set_processing_state(
        engine, patient_id="PAT001", feature_type="bloods", status="pending"
    )

    # Check if patient/feature is already completed
    state = get_processing_state(engine, patient_id="PAT001", feature_type="bloods")
    if state == "completed":
        print("Already processed, can skip")

    # Get list of patients needing processing for a specific feature type
    pending_patients = get_pending_patients(engine, feature_type="bloods")
"""

import logging
from datetime import datetime

from sqlalchemy import (
    Column,
    DateTime,
    MetaData,
    String,
    Table,
    inspect,
    text,
)
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)


def create_state_tables(engine: Engine) -> None:
    """Create processing state tables if they don't exist.

    Creates the following table:
        - processing_state: Tracks status of each patient/feature combination

    Args:
        engine: SQLAlchemy engine connected to target database

    """
    metadata = MetaData()

    Table(
        "processing_state",
        metadata,
        Column("patient_id", String(255), primary_key=True),
        Column("feature_type", String(100), primary_key=True),
        Column("status", String(20), nullable=False, default="pending"),
        Column("started_at", DateTime, nullable=True),
        Column("completed_at", DateTime, nullable=True),
        Column("error_message", String, nullable=True),
        Column("version", String(50), nullable=True),
        Column("created_at", DateTime, default=datetime.utcnow, nullable=False),
        Column(
            "updated_at",
            DateTime,
            default=datetime.utcnow,
            onupdate=datetime.utcnow,
            nullable=False,
        ),
    )

    with engine.connect() as conn:
        inspector = inspect(conn)
        tables = inspector.get_table_names()

        if "processing_state" not in tables:
            metadata.create_all(engine)
            logger.info("Created processing_state table")
        else:
            logger.debug("processing_state table already exists")


def get_processing_state(
    engine: Engine,
    patient_id: str,
    feature_type: str,
) -> str | None:
    """Get the current processing state for a patient/feature combination.

    Args:
        engine: SQLAlchemy engine
        patient_id: Patient identifier
        feature_type: Feature type (e.g., "bloods", "epr_docs")

    Returns:
        Current status string or None if no record exists

    """
    with engine.connect() as conn:
        result = conn.execute(
            text(
                """
                SELECT status FROM processing_state
                WHERE patient_id = :patient_id AND feature_type = :feature_type
            """,
            ),
            {"patient_id": patient_id, "feature_type": feature_type},
        ).fetchone()

        if result:
            return result[0]
        return None


def set_processing_state(
    engine: Engine,
    patient_id: str,
    feature_type: str,
    status: str,
    started_at: datetime | None = None,
    completed_at: datetime | None = None,
    error_message: str | None = None,
) -> bool:
    """Set the processing state for a patient/feature combination.

    Args:
        engine: SQLAlchemy engine
        patient_id: Patient identifier
        feature_type: Feature type (e.g., "bloods", "epr_docs")
        status: Status value ("pending", "in_progress", "completed", "failed")
        started_at: Optional timestamp when processing started
        completed_at: Optional timestamp when processing completed
        error_message: Optional error message if status is "failed"

    Returns:
        True if successful

    Raises:
        ValueError: If invalid status provided

    """
    valid_statuses = {"pending", "in_progress", "completed", "failed"}
    if status not in valid_statuses:
        msg = f"Invalid status '{status}'. Must be one of {valid_statuses}"
        raise ValueError(
            msg,
        )

    # For SQLite, check permissions BEFORE attempting writes
    if engine.name == "sqlite":
        db_path_str = str(engine.url)
        if db_path_str.startswith("sqlite:///") and not db_path_str.startswith(
            "sqlite:///:memory:",
        ):
            import os

            db_file = db_path_str.replace("sqlite:///", "")
            try:
                db_dir = os.path.dirname(db_file)
                if db_dir and not os.access(db_dir, os.W_OK):
                    logger.debug(
                        f"Database directory {db_dir} is not writable. Skipping processing_state updates.",
                    )
                    return True  # Return True to indicate success ( operation skipped)
                if os.path.exists(db_file) and not os.access(db_file, os.W_OK):
                    logger.debug(
                        f"Database file {db_file} exists but isn't writable. Skipping processing_state updates.",
                    )
                    return True
            except (PermissionError, OSError) as perm_err:
                logger.debug(
                    f"Cannot access database location {db_path}: {perm_err}. "
                    "Skipping processing_state updates.",
                )
                return True

    with engine.begin() as conn:
        # Check if record exists
        existing = conn.execute(
            text(
                """
                SELECT patient_id FROM processing_state
                WHERE patient_id = :patient_id AND feature_type = :feature_type
            """,
            ),
            {"patient_id": patient_id, "feature_type": feature_type},
        ).fetchone()

        now = datetime.utcnow()

        if existing:
            # Build UPDATE query - only include fields that should be updated
            update_parts = ["status = :status", "updated_at = :updated_at"]
            params = {
                "patient_id": patient_id,
                "feature_type": feature_type,
                "status": status,
                "updated_at": now,
            }

            # Only update started_at if explicitly provided, otherwise leave unchanged
            if started_at is not None:
                update_parts.append("started_at = :started_at")
                params["started_at"] = started_at

            # Only update completed_at if explicitly provided, otherwise leave unchanged
            if completed_at is not None:
                update_parts.append("completed_at = :completed_at")
                params["completed_at"] = completed_at

            # Only update error_message if explicitly provided, otherwise leave unchanged
            if error_message is not None:
                update_parts.append("error_message = :error_message")
                params["error_message"] = error_message

            update_sql = f"""
                UPDATE processing_state
                SET {", ".join(update_parts)}
                WHERE patient_id = :patient_id AND feature_type = :feature_type
            """

            conn.execute(text(update_sql), params)
        else:
            # Insert new record
            conn.execute(
                text(
                    """
                    INSERT INTO processing_state
                    (patient_id, feature_type, status, created_at, updated_at)
                    VALUES (:patient_id, :feature_type, :status, :created_at, :updated_at)
                """,
                ),
                {
                    "patient_id": patient_id,
                    "feature_type": feature_type,
                    "status": status,
                    "created_at": now,
                    "updated_at": now,
                },
            )

        logger.debug(
            f"Set processing state: {patient_id}/{feature_type} -> {status}",
        )
        return True


def get_pending_patients(engine: Engine, feature_type: str) -> list[str]:
    """Get list of patients with pending status for a specific feature type.

    Args:
        engine: SQLAlchemy engine
        feature_type: Feature type to check

    Returns:
        List of patient IDs that need processing

    """
    with engine.connect() as conn:
        results = conn.execute(
            text(
                """
                SELECT DISTINCT patient_id FROM processing_state
                WHERE feature_type = :feature_type AND status = 'pending'
            """,
            ),
            {"feature_type": feature_type},
        ).fetchall()

        return [row[0] for row in results]


def get_patients_by_status(engine: Engine, feature_type: str) -> dict[str, list[str]]:
    """Get patients grouped by their processing status for a feature type.

    Args:
        engine: SQLAlchemy engine
        feature_type: Feature type to check

    Returns:
        Dict mapping status values to lists of patient IDs

    """
    result = {"pending": [], "in_progress": [], "completed": [], "failed": []}

    with engine.connect() as conn:
        for status in result:
            rows = conn.execute(
                text(
                    """
                    SELECT DISTINCT patient_id FROM processing_state
                    WHERE feature_type = :feature_type AND status = :status
                """,
                ),
                {"feature_type": feature_type, "status": status},
            ).fetchall()
            result[status] = [row[0] for row in rows]

    return result


def clear_patient_state(engine: Engine, patient_id: str) -> int:
    """Clear all processing state records for a patient.

    Args:
        engine: SQLAlchemy engine
        patient_id: Patient identifier

    Returns:
        Number of records deleted

    """
    with engine.begin() as conn:
        # First get count of records to be deleted
        result = conn.execute(
            text(
                """
                SELECT COUNT(*) FROM processing_state WHERE patient_id = :patient_id
            """,
            ),
            {"patient_id": patient_id},
        ).fetchone()

        count = result[0]

        # Then delete the records
        conn.execute(
            text(
                """
                DELETE FROM processing_state WHERE patient_id = :patient_id
            """,
            ),
            {"patient_id": patient_id},
        )

        logger.debug(f"Cleared {count} state records for patient {patient_id}")
        return count


def get_all_feature_types(engine: Engine) -> list[str]:
    """Get list of all feature types being tracked.

    Args:
        engine: SQLAlchemy engine

    Returns:
        List of unique feature type names

    """
    with engine.connect() as conn:
        from sqlalchemy import inspect

        inspector = inspect(conn)
        tables = inspector.get_table_names()

        if "processing_state" not in tables:
            return []
        results = conn.execute(
            text(
                """
                SELECT DISTINCT feature_type FROM processing_state
            """,
            ),
        ).fetchall()

        return [row[0] for row in results]


def get_patient_features_status(engine: Engine, patient_id: str) -> dict[str, str]:
    """Get status of all feature types for a specific patient.

    Args:
        engine: SQLAlchemy engine
        patient_id: Patient identifier

    Returns:
        Dict mapping feature_type -> status

    """
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT feature_type, status FROM processing_state
                WHERE patient_id = :patient_id
            """,
            ),
            {"patient_id": patient_id},
        ).fetchall()

        return {row[0]: row[1] for row in rows}


def mark_patient_completed(engine: Engine, patient_id: str) -> bool:
    """Mark all feature types as completed for a patient.

    Args:
        engine: SQLAlchemy engine
        patient_id: Patient identifier

    Returns:
        True if successful

    """
    now = datetime.utcnow()

    with engine.begin() as conn:
        # Get all feature types that are pending or in_progress
        rows = conn.execute(
            text(
                """
                SELECT feature_type FROM processing_state
                WHERE patient_id = :patient_id
                AND status IN ('pending', 'in_progress')
            """,
            ),
            {"patient_id": patient_id},
        ).fetchall()

        if not rows:
            logger.debug(f"No pending/in_progress features for patient {patient_id}")
            return True

        feature_types = [row[0] for row in rows]

        # Update all to completed
        conn.execute(
            text(
                """
                UPDATE processing_state
                SET status = 'completed',
                    completed_at = :completed_at,
                    updated_at = :updated_at
                WHERE patient_id = :patient_id
                AND status IN ('pending', 'in_progress')
            """,
            ),
            {
                "patient_id": patient_id,
                "completed_at": now,
                "updated_at": now,
            },
        )

        logger.info(
            f"Marked {len(feature_types)} features as completed for patient {patient_id}",
        )
        return True


def initialize_existing_patient_state_batch(
    engine: Engine,
    patient_ids: list[str],
    feature_types: list[str],
) -> None:
    """Initialize processing state for existing patients in bulk.

    This is an optimized version of the patient state initialization that
    inserts all records in a single transaction instead of one per patient/feature
    combination, providing significant performance improvements for large cohorts.

    Args:
        engine: SQLAlchemy engine connected to target database
        patient_ids: List of patient IDs to initialize
        feature_types: List of feature type names to track

    """
    if not patient_ids or not feature_types:
        logger.debug("No patients or features to initialize, skipping")
        return

    now = datetime.utcnow()
    completed_at = datetime.utcnow()

    with engine.begin() as conn:
        records = []
        for patient_id in patient_ids:
            for feature_type in feature_types:
                records.append(
                    {
                        "patient_id": str(patient_id),
                        "feature_type": feature_type,
                        "status": "completed",
                        "created_at": now,
                        "updated_at": now,
                        "completed_at": completed_at,
                    },
                )

        if records:
            if engine.name == "sqlite":
                conn.execute(
                    text(
                        """
                        INSERT OR IGNORE INTO processing_state
                        (patient_id, feature_type, status, created_at, updated_at, completed_at)
  VALUES (:patient_id, :feature_type, :status, :created_at, :updated_at, :completed_at)
                    """,
                    ),
                    records,
                )
            else:
                conn.execute(
                    text(
                        """
                        INSERT INTO processing_state
                        (patient_id, feature_type, status, created_at, updated_at, completed_at)
  VALUES (:patient_id, :feature_type, :status, :created_at, :updated_at, :completed_at)
                        ON CONFLICT (patient_id, feature_type) DO NOTHING
                    """,
                    ),
                    records,
                )
            logger.info(
                f"Initialized {len(records)} processing state records for {len(patient_ids)} patients and {len(feature_types)} feature types",
            )


def get_processing_summary(engine: Engine) -> dict:
    """Get a comprehensive summary of processing state across all patients.

    This is the primary user-facing function for monitoring project progress.
    It provides a high-level overview without requiring deep database knowledge.

    Args:
        engine: SQLAlchemy engine connected to the pat2vec database

    Returns:
        Dictionary containing:
            - total_patients: Number of unique patients tracked
            - total_features: Number of feature type entries
            - by_status: Count of records for each status (pending, in_progress, completed, failed)
            - by_patient: Dict mapping patient_id to their statuses
            - incomplete_count: Number of patients with any pending/in_progress features

    Example:
        >>> from pat2vec.util.processing_state import get_processing_summary
        >>> summary = get_processing_summary(engine)
        >>> print(f"Total patients: {summary['total_patients']}")
        >>> print(f"Overall progress: {summary['by_status']['completed']} completed")

    """
    result = {
        "total_patients": 0,
        "total_features": 0,
        "by_status": {
            "pending": 0,
            "in_progress": 0,
            "completed": 0,
            "failed": 0,
        },
        "by_patient": {},
        "incomplete_count": 0,
    }

    with engine.connect() as conn:
        # Get total counts
        total = conn.execute(
            text("SELECT COUNT(*) FROM processing_state"),
        ).fetchone()[0]

        result["total_features"] = total

        if total == 0:
            return result

        # Count by status
        for status in result["by_status"]:
            count = conn.execute(
                text(
                    "SELECT COUNT(*) FROM processing_state WHERE status = :status",
                ),
                {"status": status},
            ).fetchone()[0]
            result["by_status"][status] = count

        # Get unique patients
        patients = conn.execute(
            text("SELECT DISTINCT patient_id FROM processing_state"),
        ).fetchall()
        result["total_patients"] = len(patients)

        # Build per-patient breakdown
        for row in patients:
            patient_id = row[0]
            features = get_patient_features_status(engine, patient_id)
            result["by_patient"][patient_id] = features

            # Check if patient has any incomplete features
            if any(s in ["pending", "in_progress"] for s in features.values()):
                result["incomplete_count"] += 1

    logger.info(
        f"Processing summary: {result['total_patients']} patients, "
        f"{result['by_status']['completed']} completed",
    )
    return result
