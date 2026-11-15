"""Joint Distribution Data Generator.

This package provides functionality for generating synthetic patient data that models
the joint distribution of real clinical data. It supports two database types:

1. Legacy data: Traditional Elasticsearch-based indices (epr_documents, observations)
2. Epic data: Epic system databases (epic_encounters, epic_orders, etc.)

The system works in two phases:
- Analysis: Load data from databases and analyze statistical distributions
- Generation: Sample from learned distributions to create synthetic patient records
"""

from .data_models.database import DatabaseConfig, DatabaseType
from .data_models.patient_data import PatientData, PatientRecord
from .generators.main_generator import JointDistributionGenerator

__version__ = "0.1.0"
__all__ = [
    "DatabaseConfig",
    "DatabaseType",
    "JointDistributionGenerator",
    "PatientData",
    "PatientRecord",
]
