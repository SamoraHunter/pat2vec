"""Patient data models for joint distribution generator."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass
class PatientRecord:
    """Represents a single clinical record for a patient.

    Args:
        record_id: Unique identifier for this record
        client_idcode: Patient's ID code
        source_table: Name of the database table this record came from
        timestamp: When the record was created/entered
        data_fields: Dictionary of field names to values

    Attributes:
        record_id, client_idcode, source_table, timestamp, data_fields

    """

    record_id: str
    client_idcode: str
    source_table: str
    timestamp: datetime
    data_fields: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Convert record to dictionary.

        Returns:
            Dictionary representation of the record.

        """
        return {
            "record_id": self.record_id,
            "client_idcode": self.client_idcode,
            "source_table": self.source_table,
            "timestamp": self.timestamp.isoformat() if self.timestamp else None,
            **self.data_fields,
        }


@dataclass
class PatientData:
    """Container for all records belonging to a single patient.

    Args:
        client_idcode: Patient's ID code
        records: List of PatientRecord objects

    Attributes:
        client_idcode, records

    """

    client_idcode: str
    records: list[PatientRecord] = field(default_factory=list)

    def add_record(self, record: PatientRecord) -> None:
        """Add a record to this patient's data.

        Args:
            record: PatientRecord to add.

        """
        self.records.append(record)

    @property
    def timeline(self) -> list[PatientRecord]:
        """Get all records sorted by timestamp.

        Returns:
            List of records chronologically ordered.

        """
        return sorted(
            self.records,
            key=lambda r: r.timestamp or datetime(1900, 1, 1),
        )

    @property
    def source_tables(self) -> list[str]:
        """Get unique source tables for this patient's records.

        Returns:
            List of distinct table names.

        """
        return list({r.source_table for r in self.records})

    def get_records_by_source(self, source: str) -> list[PatientRecord]:
        """Filter records by source table.

        Args:
            source: Table name to filter by.

        Returns:
            List of records from that table.

        """
        return [r for r in self.records if r.source_table == source]

    def get_latest_record(self, source: str | None = None) -> PatientRecord | None:
        """Get the most recent record.

        Args:
            source: Optional table name to filter by.

        Returns:
            Most recent PatientRecord or None.

        """
        records = self.records if source is None else self.get_records_by_source(source)
        return (
            max(records, key=lambda r: r.timestamp or datetime(1900, 1, 1))
            if records
            else None
        )

    def get_earliest_record(self, source: str | None = None) -> PatientRecord | None:
        """Get the earliest record.

        Args:
            source: Optional table name to filter by.

        Returns:
            Earliest PatientRecord or None.

        """
        records = self.records if source is None else self.get_records_by_source(source)
        return (
            min(records, key=lambda r: r.timestamp or datetime(2100, 1, 1))
            if records
            else None
        )
