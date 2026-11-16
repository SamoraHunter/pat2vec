"""Joint Distribution Data Generator.

This package provides functionality for generating synthetic patient data that models
the joint distribution of real clinical data. It supports two database types:

1. Legacy data: Traditional Elasticsearch-based indices (epr_documents, observations)
2. Epic data: Epic system databases (epic_encounters, epic_orders, etc.)

The system works in two phases:
- Analysis: Load data from databases and analyze statistical distributions
- Generation: Sample from learned distributions to create synthetic patient records

## Important: pat2vec Database Table Naming

Pat2vec creates database tables with the prefix `raw_data_raw_*`, for example:
- `raw_data_raw_epr_docs` (not `epr_documents`)
- `raw_data_raw_bmi` (not `observations`, `basic_observations`)
- `raw_data_raw_demographics`
- `raw_data_raw_bloods`

Use helper functions to automatically discover and configure these tables:

```python
from pat2vec.joint_distribution_generator.database.helpers import get_pat2vec_config

config = get_pat2vec_config("patmaker_output.db")
generator = JointDistributionGenerator(config)
```
"""

from .data_models.database import DatabaseConfig, DatabaseType
from .data_models.patient_data import PatientData, PatientRecord
from .database import (
    BaseDataLoader,
    EpicDataLoader,
    LegacyDataLoader,
    get_pat2vec_config,
    get_pat2vec_tables,
    get_table_info,
)
from .generators.main_generator import JointDistributionGenerator

__version__ = "0.1.0"
__all__ = [
    "BaseDataLoader",
    "DatabaseConfig",
    "DatabaseType",
    "EpicDataLoader",
    "JointDistributionGenerator",
    "LegacyDataLoader",
    "PatientData",
    "PatientRecord",
    "get_pat2vec_config",
    "get_pat2vec_tables",
    "get_table_info",
]
