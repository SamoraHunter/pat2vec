# CSV Processor - User Guide

This module provides tools for processing EHR CSV files to add deterministic primary keys and generate SQL schemas.

## Features

- ✅ **Deterministic PK Generation**: Create unique, reproducible primary keys from column combinations
- ✅ **Auto-Detection**: Automatically detect best PK strategy based on column names
- ✅ **Row Deduplication**: Remove fully identical duplicate rows with rank-based uniqueness
- ✅ **Schema Generation**: Generate SQL DDL and JSON schema documentation
- ✅ **Flexible Configuration**: Support for manual strategy overrides via config files

## Installation

The module is part of the `pat2vec` package. No additional installation required.

```bash
# Already included in pat2vec
pip install pat2vec[all]
```

## Usage

### Quick Start (CLI)

```bash
# Process all CSV files in input folder
pat2vec csv-processor /path/to/csv/folder

# Specify output location
pat2vec csv-processor input/ -o output/

# Process specific files only
pat2vec csv-processor input/ -f bloods.csv covid.csv

# Verbose mode
pat2vec csv-processor input/ -v
```

### Python API

```python
from pat2vec.util.csv_processor import CSVProcessor, ConcatHashStrategy

# Basic usage (auto-detect)
processor = CSVProcessor(input_folder="data/", output_folder="processed/")
schema_info = processor.process_all()

# Custom strategy
processor = CSVProcessor(
    input_folder="data/", pk_strategies={"my_file.csv": DirectPKStrategy("id_column")}
)

# Process individual file
df, schema = processor.process_file("my_file.csv")
```

## PK Generation Strategies

| Strategy | Use Case | Example |
|----------|----------|---------|
| DirectPKStrategy | Single unique column (e.g., visit ID) | `DirectPKStrategy('visit_id')` |
| ConcatHashStrategy | Composite columns, hash together | `ConcatHashStrategy(['col1', 'col2'])` |
| GUIDHashStrategy | Parent-child relationships with rank | `GUIDHashStrategy([guid_cols], group_by='parent')` |
| PatientTimeStrategy | Event logs - patient + timestamp with rank | `PatientTimeStrategy('patient_id', 'timestamp')` |

## Auto-Detection

The processor automatically selects the best PK strategy based on column names:

- **Bloods**: `clientvisit_serviceguid` + `basicobs_itemname_analysed`
- **COVID**: `clientvisit_visitidcode` (direct)
- **Documents**: GUID columns with rank within `document_guid` group
- **Translog**: `client_idcode` + `logdatetime` with rank

## Configuration

### JSON Config Example

```json
{
  "pk_strategies": {
    "bloods.csv": {
      "type": "concat_hash",
      "columns": ["service_guid", "test_name"],
      "delimiter": "|"
    }
  },
  "time_column_overrides": {
    "covid.csv": "entry_date"
  }
}
```

Run with:
```bash
pat2vec csv-processor input/ --strategy-file config.json
```

## Output Files

### schema.sql
SQL DDL for creating tables with all column types and constraints.

### schema.json  
Detailed metadata including row counts, duplicate counts, and column definitions.

## Implementation Summary

**File Location**: `pat2vec/util/csv_processor.py` (687 lines)

**Tests**: `pat2vec/tests/test_csv_processor.py` - 16 functional tests, all passing

**Examples**:
- Jupyter Notebook: `notebooks/util/csv_processor_example.ipynb`
- Python Script: `notebooks/util/csv_processor_example.py`

**Test Results**:
```
16 passed, 2 warnings in 0.22s
```

---

## Quick Migration

**Before: Hardcoded paths and logic**
```bash
# Had to manually edit code for each file with specific column names
df['pk'] = df['clientvisit_serviceguid'].astype(str) + '|' + ...
```

**After: Simple folder-based processing**
```bash
# Just point at a folder - auto-detects everything
pat2vec csv-processor /path/to/your/csv/folder

# Or in Python:
processor = CSVProcessor(input_folder='data/')
processor.process_all()  # Handles all .csv files with auto-detection
```
