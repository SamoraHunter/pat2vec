"""Data models for joint distribution generator."""

from .database import DatabaseConfig, DatabaseType
from .patient_data import PatientData, PatientRecord

__all__ = ["DatabaseConfig", "DatabaseType", "PatientData", "PatientRecord"]
