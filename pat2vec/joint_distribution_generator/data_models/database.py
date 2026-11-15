"""Database configuration models for joint distribution generator."""

from enum import Enum
from pathlib import Path


class DatabaseType(Enum):
    """Types of databases supported by the generator."""

    LEGACY = "legacy"
    EPIC = "epic"


class DatabaseConfig:
    """Configuration for database connections and schema definitions.

    Args:
        db_type: Type of database (LEGACY or EPIC)
        db_path: Path to SQLite database file
        tables: List of table names to include in the analysis
        id_column: Name of the patient ID column (typically 'client_idcode')
        time_columns: Dictionary mapping table names to their timestamp columns
        value_columns: Dictionary mapping table names to value/observation columns

    Attributes:
        db_type: The database type
        db_path: Path to the database file
        tables: Tables to include in analysis
        id_column: Patient ID column name
        time_columns: Mapping of tables to their timestamp columns
        value_columns: Mapping of tables to their value columns

    """

    def __init__(
        self,
        db_type: DatabaseType,
        db_path: str | None = None,
        tables: list[str] | None = None,
        id_column: str = "client_idcode",
        time_columns: dict | None = None,
        value_columns: dict | None = None,
    ):
        self.db_type = db_type
        self.db_path = Path(db_path).resolve() if db_path else None
        self.tables = tables or []
        self.id_column = id_column
        self.time_columns = time_columns or {}
        self.value_columns = value_columns or {}

    @classmethod
    def create_legacy_config(cls, db_path: str) -> "DatabaseConfig":
        """Create a configuration for legacy Elasticsearch-based data.

        Args:
            db_path: Path to the SQLite database file.

        Returns:
            DatabaseConfig instance configured for legacy data.

        """
        return cls(
            db_type=DatabaseType.LEGACY,
            db_path=db_path,
            tables=[
                "epr_documents",
                "basic_observations",
                "observations",
                "order",
                "pims_apps",
            ],
            id_column="client_idcode",
            time_columns={
                "epr_documents": "updatetime",
                "basic_observations": "basicobs_entered",
                "observations": "observationdocument_recordeddtm",
                "order": "updatetime",
                "pims_apps": "appointment_datetime",
            },
            value_columns={
                "basic_observations": [
                    "basicobs_value_numeric",
                    "basicobs_itemname_analysed",
                ],
                "observations": [
                    "observation_valuetext_analysed",
                    "obscatalogmasteritem_displayname",
                ],
                "epr_documents": ["body_analysed", "document_description"],
            },
        )

    @classmethod
    def create_epic_config(cls, db_path: str) -> "DatabaseConfig":
        """Create a configuration for Epic system data.

        Args:
            db_path: Path to the SQLite database file.

        Returns:
            DatabaseConfig instance configured for Epic data.

        """
        return cls(
            db_type=DatabaseType.EPIC,
            db_path=db_path,
            tables=[
                "epic_encounters",
                "epic_orders",
                "epic_lab_results",
                "epic_patients",
                "epic_clinical_notes",
                "epic_imaging_reports",
                "epic_medical_history",
                "epic_appointments",
            ],
            id_column="client_idcode",
            time_columns={
                "epic_encounters": "encounter_datetime",
                "epic_orders": "order_datetime",
                "epic_lab_results": "result_datetime",
                "epic_patients": "patient_start_date",
                "epic_clinical_notes": "note_datetime",
                "epic_imaging_reports": "report_datetime",
                "epic_medical_history": "history_date",
                "epic_appointments": "appointment_datetime",
            },
            value_columns={
                "epic_patients": ["patient_durablekey", "age_at_encounter"],
                "epic_lab_results": [
                    "lab_result_value",
                    "lab_test_name",
                    "lab_test_loinc_code",
                ],
                "epic_orders": ["order_description", "order_type"],
                "epic_clinical_notes": ["note_text", "note_type"],
            },
        )

    def to_dict(self) -> dict:
        """Convert configuration to dictionary representation.

        Returns:
            Dictionary with all configuration parameters.

        """
        return {
            "db_type": self.db_type.value,
            "db_path": str(self.db_path) if self.db_path else None,
            "tables": self.tables,
            "id_column": self.id_column,
            "time_columns": self.time_columns,
            "value_columns": self.value_columns,
        }
