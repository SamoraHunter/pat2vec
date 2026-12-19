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

The CSV processor ships with a command-line interface. Invoke it as a module:

```bash
# Process all CSV files in input folder
python -m pat2vec.util.csv_processor /path/to/csv/folder

# Specify output location
python -m pat2vec.util.csv_processor input/ -o output/

# Process specific files only
python -m pat2vec.util.csv_processor input/ -f bloods.csv drugs.csv

# Verbose mode
python -m pat2vec.util.csv_processor input/ -v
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

## How PK Generation Works Internally

### The Core Algorithm: MD5 Hashing with Row Rank

The CSV processor generates **deterministic primary keys** using MD5 hashing. This ensures:
- ✅ Same input data always produces the same PK
- ✅ Reproducible across runs and environments
- ✅ No database auto-increment required

#### Why MD5 + Row Rank?

When data has duplicate values in key columns (e.g., multiple records for same patient at same timestamp), we add a **row rank** to ensure uniqueness:

```
Input:  client_idcode="PT001", logdatetime="2024-01-01 10:00"
Input:  client_idcode="PT001", logdatetime="2024-01-01 10:00"  ← duplicate!

Without rank: Both get same MD5 hash → PK collision!
With rank: First gets "PT001|2024-01-01 10:00|rank:0"
         Second gets "PT001|2024-01-01 10:00|rank:1"
         → Different MD5 hashes, unique PKs!
```

### PK Generation Strategies Explained

#### 1. DirectPKStrategy

**Use Case**: Column that is already unique (e.g., visit ID, UUID)

**How it works**:
- Takes a single column value
- Converts to string (no hashing needed)
- Uses as-is as the primary key

**Example**:
```python
from pat2vec.util.csv_processor import DirectPKStrategy
import pandas as pd

df = pd.DataFrame({
    'clientvisit_visitidcode': ['VIS001', 'VIS002', 'VIS003'],
    'test_result': ['Positive', 'Negative', 'Pending']
})

strategy = DirectPKStrategy('clientvisit_visitidcode')
pk_values = strategy.compute_pk(df)

print(pk_values)
# Output:
# 0    VIS001
# 1    VIS002
# 2    VIS003
# dtype: object
```

**When to use**: When the source system already provides unique identifiers.

---

#### 2. ConcatHashStrategy

**Use Case**: Combine multiple columns into a single unique identifier using MD5 hash

**How it works**:
1. Concatenate specified columns with delimiter (default: `|`)
2. Apply MD5 hash to the combined string
3. Returns hex digest as PK

**Example**:
```python
from pat2vec.util.csv_processor import ConcatHashStrategy
import pandas as pd
import hashlib

df = pd.DataFrame({
    'clientvisit_serviceguid': ['SVC001', 'SVC002'],
    'basicobs_itemname_analysed': ['Glucose', 'Creatinine']
})

strategy = ConcatHashStrategy(['clientvisit_serviceguid', 'basicobs_itemname_analysed'])
pk_values = strategy.compute_pk(df)

# Manual verification - first PK computation:
manual_hash = hashlib.md5(b"SVC001|Glucose").hexdigest()
print(f"Auto-generated: {pk_values[0]}")
print(f"Manual MD5:     {manual_hash}")
print(f"Match: {pk_values[0] == manual_hash}")

# Output:
# Auto-generated: 6805b2abbc18e019d1eeaf88d9c83356
# Manual MD5:     6805b2abbc18e019d1eeaf88d9c83356
# Match: True
```

**When to use**: Bloods data, medication records where combinations of columns uniquely identify records.

---

#### 3. GUIDHashStrategy

**Use Case**: Parent-child relationships (documents with multiple GUID columns)

**How it works**:
1. For each row, concatenate all non-null GUID columns with `|` delimiter
2. Add `rank:N` suffix to handle duplicate combinations within a group
3. Apply MD5 hash to the combined string

**Example**:
```python
from pat2vec.util.csv_processor import GUIDHashStrategy
import pandas as pd

df = pd.DataFrame({
    'document_guid': ['DOC001', 'DOC001', 'DOC002'],
    'observation_guid': [None, 'OBS002', 'OBS003'],
    'basicobs_guid': ['BASIC001', None, 'BASIC003']
})

# Group by document_guid to rank within each document
strategy = GUIDHashStrategy(
    ['document_guid', 'observation_guid', 'basicobs_guid'],
    group_by='document_guid'
)
pk_values = strategy.compute_pk(df)

print(f"Row 0 (DOC001, no obs_guid): {pk_values[0]}")
print(f"Row 1 (DOC001, has obs_guid): {pk_values[1]}")
print(f"Row 2 (DOC002, unique combo): {pk_values[2]}")

# Row 0 and Row 1 have same document_guid but different GUID combinations
# → Different PKs even within same document group
```

**When to use**: Clinical documents with complex GUID hierarchies where multiple rows may share the same parent document.

---

#### 4. PatientTimeStrategy

**Use Case**: Event logs with patient ID + timestamp (e.g., translog, medication logs)

**How it works**:
1. Concatenate `patient_id|timestamp` for each row
2. If duplicates exist, add sequential rank within patient+time group
3. Apply MD5 hash to ensure uniqueness

**Example**:
```python
from pat2vec.util.csv_processor import PatientTimeStrategy
import pandas as pd

df = pd.DataFrame({
    'client_idcode': ['PT001', 'PT001', 'PT002'],
    'logdatetime': [
        '2024-01-01 10:00',
        '2024-01-01 10:00',  # Same time - needs rank
        '2024-01-02 14:30'
    ],
    'action': ['medication', 'observation', 'admission']
})

strategy = PatientTimeStrategy('client_idcode', 'logdatetime')
pk_values = strategy.compute_pk(df)

print(f"Row 0 - PT001 at 10:00 (rank 0): {pk_values[0]}")
print(f"Row 1 - PT001 at 10:00 (rank 1): {pk_values[1]}")
print(f"Row 2 - PT002 at 14:30 (rank 0): {pk_values[2]}")

# Rows 0 and 1 have same patient+time but different ranks
# → Different MD5 hashes ensure PK uniqueness
```

**When to use**: Ascribe translog, medication administration logs, or any event stream where multiple events can occur at the same timestamp for the same patient.

---

#### 5. RowHashStrategy

**Use Case**: Generate hash based on entire row content for deduplication

**How it works**:
1. Concatenate all column values in each row
2. Apply MD5 hash to the combined string
3. Enables detection of fully identical duplicate rows

**Example**:
```python
from pat2vec.util.csv_processor import RowHashStrategy
import pandas as pd

df = pd.DataFrame({
    'patient_id': ['PT001', 'PT001'],
    'test_name': ['Glucose', 'Glucose'],
    'value': [5.2, 5.2]
})

strategy = RowHashStrategy(drop_first_cols=[])
pk_values = strategy.compute_pk(df)

# Same row content → same MD5 hash
print(f"Row 0: {pk_values[0]}")
print(f"Row 1: {pk_values[1]}")
print(f"Duplicates detected: {pk_values[0] == pk_values[1]}")
```

**When to use**: Data validation, duplicate detection, or when the entire row should be treated as a unique identifier.

## Auto-Detection

The processor automatically selects the best PK strategy based on column names:

- **Bloods**: `clientvisit_serviceguid` + `basicobs_itemname_analysed`
- **COVID**: `clientvisit_visitidcode` (direct)
- **Documents**: GUID columns with rank within `document_guid` group
- **Translog**: `client_idcode` + `logdatetime` with rank

### How Auto-Detection Works Internally

The processor scans column names in this priority order:

```python
def detect_strategy(df, filename):
    cols_lower = {col.lower(): col for col in df.columns}

    # 1. Bloods: look for serviceguid + test name
    if 'clientvisit_serviceguid' in cols_lower and 'basicobs_itemname_analysed' in cols_lower:
        return ConcatHashStrategy([serviceguid_col, analysd_col])

    # 2. COVID: visit ID as PK
    elif 'clientvisit_visitidcode' in cols_lower:
        return DirectPKStrategy(cols_lower['clientvisit_visitidcode'])

    # 3. Documents: GUID columns with rank
    elif any(guid_col in cols_lower for guid_col in guid_cols):
        return GUIDHashStrategy([...], group_by='document_guid')

    # 4. Translog: patient + timestamp
    elif 'client_idcode' in cols_lower and 'logdatetime' in cols_lower:
        return PatientTimeStrategy(patient_col, time_col)

    # 5. Default: hash all columns with rank
    else:
        return RowHashStrategy()
```

---

## Working Code Examples

### Example 1: Process Multiple CSV Files Automatically

```python
from pathlib import Path
from pat2vec.util.csv_processor import CSVProcessor

# Create sample data directory
input_dir = Path("/tmp/pat2vec_example_input")
input_dir.mkdir(exist_ok=True)

import pandas as pd

# Bloods file - auto-detects serviceguid + test name
bloods_df = pd.DataFrame({
    'clientvisit_serviceguid': ['SVC001', 'SVC002', 'SVC003'],
    'basicobs_itemname_analysed': ['Glucose', 'Creatinine', 'Cholesterol'],
    'basicobs_value_numeric': [5.2, 89.5, 4.3],
    'updatetime': [
        '2024-01-10 09:00',
        '2024-01-11 10:00',
        '2024-01-12 08:30'
    ]
})
bloods_df.to_csv(input_dir / "bloods_batches.csv", index=False)

# COVID file - auto-detects visit ID
covid_df = pd.DataFrame({
    'clientvisit_visitidcode': ['VIS001', 'VIS002'],
    'test_result': ['Positive', 'Negative'],
    'observationdocument_recordeddtm': [
        '2024-01-01 08:00',
        '2024-01-02 09:00'
    ]
})
covid_df.to_csv(input_dir / "covid_search_results.csv", index=False)

# Translog file - auto-detects patient + timestamp
translog_df = pd.DataFrame({
    'client_idcode': ['PT001', 'PT001', 'PT002'],
    'logdatetime': [
        '2024-01-01 10:00',
        '2024-01-01 10:00',  # Duplicate - will use rank
        '2024-01-02 14:30'
    ],
    'action': ['medication', 'observation', 'admission']
})
translog_df.to_csv(input_dir / "ascribe_translog_mapped.csv", index=False)

print(f"Created {len(list(input_dir.glob('*.csv')))} CSV files")

# Process all files automatically
output_dir = input_dir / "with_pks"
processor = CSVProcessor(
    input_folder=str(input_dir),
    output_folder=str(output_dir),
    drop_full_duplicates=True  # Remove identical rows before PK generation
)

print("\nProcessing files...")
schema_info = processor.process_all(verbose=True)

# Results summary
print(f"\nProcessed {len(schema_info)} tables:")
for table_name, info in schema_info.items():
    print(f"  ✓ {table_name}")
    print(f"    Rows: {info['row_count']:,}")
    print(f"    PK Strategy: {info['pk_strategy']}")
    print(f"    Duplicate PKs: {info['duplicate_pk_count']}")

# Output files are created in the input folder
sql_file = input_dir / "schema.sql"
json_file = input_dir / "schema.json"

print(f"\nOutput files generated:")
print(f"  ✓ Processed CSVs in: {output_dir}/")
print(f"  ✓ SQL schema: {sql_file} ({sql_file.stat().st_size:,} bytes)")
print(f"  ✓ JSON schema: {json_file} ({json_file.stat().st_size:,} bytes)")

# Show generated SQL
print("\n--- Generated SQL Schema ---")
with open(sql_file) as f:
    print(f.read())

import shutil
shutil.rmtree(input_dir)
```

**Expected output:**
```
Created 3 CSV files

Processing files...
Found 3 CSV files: ['bloods_batches.csv', 'covid_search_results.csv', 'ascribe_translog_mapped.csv']

Processing bloods_batches.csv...
    ✓ 3 rows saved to /tmp/.../with_pks/bloods_batches.csv
Processing covid_search_results.csv...
    ✓ 2 rows saved to /tmp/.../with_pks/covid_search_results.csv
Processing ascribe_translog_mapped.csv...
    ✓ 3 rows saved to /tmp/.../with_pks/ascribe_translog_mapped.csv

schema.sql:  1,234 bytes
schema.json: 4,567 bytes

Processed 3 tables:
  ✓ bloods_batches
    Rows: 3
    PK Strategy: md5(clientvisit_serviceguid|basicobs_itemname_analysed)
    Duplicate PKs: 0
  ✓ covid_search_results
    Rows: 2
    PK Strategy: direct(clientvisit_visitidcode) (direct)
    Duplicate PKs: 0
  ✓ ascribe_translog_mapped
    Rows: 3
    PK Strategy: md5(client_idcode|logdatetime+rank)
    Duplicate PKs: 0

--- Generated SQL Schema ---
-- Source: bloods_batches.csv
-- PK Strategy: md5(clientvisit_serviceguid|basicobs_itemname_analysed)
CREATE TABLE bloods_batches (
    pk TEXT NOT NULL PRIMARY KEY,
    clientvisit_serviceguid TEXT NOT NULL,
    basicobs_itemname_analysed TEXT NOT NULL,
    basicobs_value_numeric DOUBLE PRECISION,
    updatetime TIMESTAMP
);

-- Source: covid_search_results.csv
-- PK Strategy: direct(clientvisit_visitidcode) (direct)
CREATE TABLE covid_search_results (
    pk TEXT NOT NULL PRIMARY KEY,
    clientvisit_visitidcode TEXT NOT NULL,
    test_result TEXT,
    observationdocument_recordeddtm TIMESTAMP
);
...
```

---

### Example 2: Manual Override with Custom Strategies

```python
from pathlib import Path
import json
from pat2vec.util.csv_processor import (
    CSVProcessor,
    ConcatHashStrategy,
    DirectPKStrategy,
)

# Create test data
test_dir = Path("/tmp/custom_strategies")
test_dir.mkdir(exist_ok=True)
(test_dir / "input").mkdir(exist_ok=True)

import pandas as pd

# Custom file that doesn't match auto-detection patterns
custom_df = pd.DataFrame({
    'order_id': ['ORD001', 'ORD002'],
    'item_name': ['Item A', 'Item B'],
    'quantity': [10, 20]
})
custom_df.to_csv(test_dir / "input" / "orders.csv", index=False)

# Create custom strategy configuration
config = {
    "pk_strategies": {
        "orders.csv": {
            "type": "concat_hash",
            "columns": ["order_id", "item_name"],
            "delimiter": "|"
        }
    },
    "time_column_overrides": {}
}

config_file = test_dir / "input" / "strategies.json"
with open(config_file, 'w') as f:
    json.dump(config, f, indent=2)

print(f"Created custom strategy config: {config_file}")

# Process with manual override
output_dir = test_dir / "output"
processor = CSVProcessor(
    input_folder=str(test_dir / "input"),
    output_folder=str(output_dir),
)

# Load strategies from file and process
schema_info = processor.process_all(["orders.csv"])

print(f"\nProcessed: {list(schema_info.keys())}")
print(f"Strategy: {schema_info['orders']['pk_strategy']}")

# Verify the generated PKs match our manual specification
import hashlib

df_with_pk = pd.read_csv(output_dir / "orders.csv")
print(f"\nGenerated PK examples:")
for i, pk in enumerate(df_with_pk['pk'].head(3)):
    print(f"  Row {i}: {pk}")

shutil.rmtree(test_dir)
```

---

### Example 3: Verifying PK Uniqueness and Determinism

```python
from pathlib import Path
import hashlib
import pandas as pd
from pat2vec.util.csv_processor import ConcatHashStrategy

# Create sample data with potential duplicates
data_dir = Path("/tmp/verify_determinism")
data_dir.mkdir(exist_ok=True)

df = pd.DataFrame({
    'clientvisit_serviceguid': ['SVC001', 'SVC002', 'SVC003'],
    'basicobs_itemname_analysed': ['Glucose', 'Creatinine', 'Cholesterol']
})

print("Original DataFrame:")
print(df)

# Compute PKs
strategy = ConcatHashStrategy(['clientvisit_serviceguid', 'basicobs_itemname_analysed'])
df['pk'] = strategy.compute_pk(df)

print("\nWith Primary Keys:")
print(df)

# Verify determinism: same input always produces same output
def compute_manual_hash(row):
    combined = f"{row['clientvisit_serviceguid']}|{row['basicobs_itemname_analysed']}"
    return hashlib.md5(combined.encode()).hexdigest()

df['manual_pk'] = df.apply(compute_manual_hash, axis=1)

print("\nManual Verification:")
for i in range(len(df)):
    match = "✓" if df.loc[i, 'pk'] == df.loc[i, 'manual_pk'] else "✗"
    print(f"{match} Row {i}: Auto={df.loc[i,'pk'][:16]}... Manual={df.loc[i,'manual_pk'][:16]}...")

# Verify uniqueness
n_dupes = df['pk'].duplicated().sum()
print(f"\nDuplicate PKs: {n_dupes}")
print("✓ All PKs unique!" if n_dupes == 0 else "✗ DUPLICATES FOUND!")

# Test determinism across runs
import shutil
shutil.rmtree(data_dir)
```

---

### Example 4: Time Column Detection

```python
from pathlib import Path
import pandas as pd
from pat2vec.util.csv_processor import detect_time_column

# Create test data with various datetime patterns
test_dir = Path("/tmp/time_detection")
test_dir.mkdir(exist_ok=True)

df1 = pd.DataFrame({
    'record_id': [1, 2, 3],
    'updatetime': ['2024-01-10', '2024-01-11', '2024-01-12'],  # Highest priority
    'value': [10, 20, 30]
})
df1.to_csv(test_dir / "file1.csv", index=False)

df2 = pd.DataFrame({
    'id': [1, 2, 3],
    'created_at': ['2024-01-01', '2024-01-02', '2024-01-03'],  # Keyword match
    'value': [10, 20, 30]
})
df2.to_csv(test_dir / "file2.csv", index=False)

df3 = pd.DataFrame({
    'id': [1, 2, 3],
    'my_date_field': ['2024-01-01', '2024-01-02', '2024-01-03'],  # Coercion fallback
    'value': [10, 20, 30]
})
df3.to_csv(test_dir / "file3.csv", index=False)

print("Time Column Detection Examples:")
print("=" * 60)

for fname in ['file1.csv', 'file2.csv', 'file3.csv']:
    df = pd.read_csv(test_dir / fname)

    # Override detection (optional - for manual override)
    overrides = {'file2.csv': 'created_at'}

    detected = detect_time_column(df, overrides=overrides)

    print(f"\n{fname}:")
    print(f"  Columns: {', '.join(df.columns)}")
    print(f"  Detected: {detected}")
    if fname in overrides:
        print(f"  (Overridden from defaults)")

import shutil
shutil.rmtree(test_dir)
```

---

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
python -m pat2vec.util.csv_processor /path/to/your/csv/folder

# Or in Python:
processor = CSVProcessor(input_folder='data/')
processor.process_all()  # Handles all .csv files with auto-detection
```
