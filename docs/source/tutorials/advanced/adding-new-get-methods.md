# Adding New Get Methods to pat2vec

This guide walks through the complete process of adding a new data type to pat2vec, from initial setup to integration with batch processing.

## Learning Objectives

By the end of this guide, you will be able to:

1. Create new `get_<data_type>()` methods for feature extraction
2. Implement corresponding `calculate_<data_type>_features()` functions
3. Set up Elasticsearch field configurations
4. Integrate new methods with batch processing pipeline
5. Add tests and documentation

---

## Overview: The New Method Journey

```
1. Plan Your Data Type
   - Determine data source (Elasticsearch index)
   - Define required fields
   - Specify feature calculations needed
              ↓
2. Create get_method_<new_type>.py
   - search_<type>() function
   - calculate_<type>_features() function
   - get_<type>_features() entry point
              ↓
3. Configure Elasticsearch Fields
   - Add to elasticsearch_index_config.py
   - Define field mappings
              ↓
4. Export in __init__.py
   - Import new methods
   - Add to __all__ list
              ↓
5. Create Batch Method (Optional)
   - main_get_pat_batch_<new_type>.py
   - Register in get_prefetch_batches.py
              ↓
6. Update main_batch Integration
   - Import new method
   - Add to processing pipeline
              ↓
7. Test and Document
   - Create test file
   - Update documentation
```

---

## Part 1: Plan Your Data Type

### Step 1: Identify the Data Source

Determine where your data comes from:

**Option A - Elasticsearch Index (Most Common):**
```python
# Check existing indices
indices = ["epr_documents", "epic_clinical_notes", "pims_apps*", ...]

# Your new data might be in:
# - A new index (create Elasticsearch mapping first)
# - An existing index (add to query fields list)
```

**Option B - File-based Data (e.g., CSV):**
- Some features read from local files (e.g., deprivation indices)
- Users provide file paths via config (e.g., `config_obj.deprivation_path`)
- No Elasticsearch setup required

### Step 2: Define Required Fields

List all fields you need to extract:

```python
NEW_TYPE_FIELDS = [
    "client_idcode",  # Patient identifier (MUST be included)
    "observedwhen",  # Timestamp for time-based filtering
    "result_value",  # Main measurement value
    "test_name",  # Type of observation
    "unit",  # Measurement unit
]
```

### Step 3: Specify Feature Calculations

Decide what statistical features you need:

```python
# For a numeric measurement type:
calculate_<type>_features should output:
- mean, median, std (central tendency)
- max, min (range)
- count (number of observations)
- Any domain-specific metrics
```

---

## Part 2: Create get_method_<new_type>.py

### File Location

Create the file in `pat2vec/pat2vec_get_methods/`:

```bash
pat2vec/
└── pat2vec_get_methods/
    └── get_method_deprivation_index.py      # Example for deprivation index
```

### Complete Template

See `get_method_deprivation_index.py` for a complete example of a file-based method,
or any existing get_method_*.py for Elasticsearch-based methods.

Use the following pattern as a starting point:

```python
import logging
from typing import Any
import pandas as pd

logger = logging.getLogger(__name__)

def search_<type>(config_obj=None) -> pd.DataFrame:
    """Load data from source (CSV, file path, or Elasticsearch query)."""
    pass

def get_current_pat_<type>(current_pat_client_id_code, target_date_range, pat_batch, config_obj) -> pd.DataFrame:
    """Main entry point - extract features for a single patient."""
    pass

# Export wrapper
from .get_method_deprivation_index import get_deprivation_index as get_deprivation_index
```

---

## Working Example: Deprivation Index Feature

The `get_method_deprivation_index.py` module demonstrates a file-based approach (no Elasticsearch required).

### Key Characteristics:

**Source Data**: UK Indices of Deprivation 2025 (CSV files)
- Location: User-provided via configuration (`deprivation_path`)
- Format: LSOA code + IMD rank/decile columns

**Postcode Mapping**: Uses ONS postcode-to-LSOA mappings
- Location: Configurable via `postcode_to_lsoa_path`
- Supports area-specific ONSPD files or generic lookup CSVs

### Configuration:

```python
config = config_class(
    # ... other options ...
    main_options={
        "deprivation_index": True,
    },
    deprivation_path="/path/to/imd/files",
    postcode_to_lsoa_path="/path/to/postcode/maps",
)
```

### Usage Example:

```python
from pat2vec import get_deprivation_index

result = get_deprivation_index(
    current_pat_client_id_code="patient_001",
    target_date_range=("2020-01-01", "2021-01-01"),
    pat_batch=pat_batch,
    config_obj=config,
)

# Returns DataFrame with columns:
# - client_idcode: Patient identifier
# - lsoa_code: Most recent LSOA code
# - imd_rank: IMD rank (1 = most deprived)
# - imd_decile: IMD decile (1-10)
# - deprivation_num-records, mean, std, etc.
```

### Expected CSV Format:

**IMD File** (`File_1_IoD2025 Index of Multiple Deprivation.csv`):
| LSOA code (2021) | Index of Multiple Deprivation (IMD) Rank (where 1 is most deprived) | Index of Multiple Deprivation (IMD) Decile (where 1 is most deprived 10% of LSOAs) |
|------------------|-------------------------------------------------------------------|---------------------------------------------------------------------------------|
| E01012345        | 1523                                                              | 2                                                                               |

**Postcode-to-LSOA Map** (any filename matching patterns):
| pcds   | lsoa21cd |
|--------|----------|
| SE59RS | E01012345 |
| SW1A1AA| E01012346 |

### Output Features:

```python
{
    "client_idcode": "patient_001",
    "lsoa_code": "E01012345",
    "imd_rank": 1523.0,
    "imd_decile": 2.0,
    "deprivation_num-records": 3,
    "deprivation_unique-lsoas": 2,
    "lsoa_code_mode": "E01012345",
    "imd_decile_mean": 2.33,
    "imd_decile_std": 0.47,
    "imd_rank_mean": 2100.67,
    "imd_rank_std": 892.15,
    # ... additional temporal statistics
}
```

---

## Part 3: Configure Elasticsearch Fields (If Applicable)

### Update elasticsearch_index_config.py

**Only needed if using Elasticsearch index data.**

Add your field configuration to `pat2vec/util/elasticsearch_index_config.py`.

See full pattern at existing fields like `BLOODS_FIELDS`, `BMI_FIELDS`.

### Key Points:

1. **Always include `client_idcode`** - Used for patient matching
2. **Include time field** - For timestamp-based filtering
3. **Add type-specific fields** - Based on your data structure

---

## Part 3b: File Path Configuration (If Using CSV/Files)

### Configure User-Provided Paths

Some methods read from local files rather than Elasticsearch:

1. Add a configuration attribute in `config_pat2vec.py`:
   ```python
   deprivation_path: str | None = None  # Path to deprivation index CSV files
   ```

2. Access via config_obj in your get method:
   ```python
   if not hasattr(config_obj, "deprivation_path"):
       logger.warning("deprivation_path not configured")

   path = getattr(config_obj, "deprivation_path")
   df = pd.read_csv(os.path.join(path, "data.csv"))
   ```

3. Document in your module docstring that users must provide the file path.

---

## Part 4: Export in __init__.py

### Update pat2vec/pat2vec_get_methods/__init__.py

```python
from .get_method_new_type import (
    calculate_new_type_features,
    get_current_pat_new_type,
    search_new_type,
)

__all__ = [
    "calculate_height_features",
    "calculate_weight_features",
    # ... existing exports ...
    # NEW: Your new methods
    "calculate_new_type_features",
    "get_current_pat_new_type",
    "search_new_type",
]
```

---

## Part 5: Create Batch Method (Optional)

### When to Use Batch Mode

**Use batch mode when:**
- Processing large cohorts (>100 patients)
- Need reusable intermediate files
- Want better performance

**Skip batch mode when:**
- Debugging individual patient issues
- Working with small datasets (<10 patients)
- Testing new method logic

---

## Part 6: Update main_batch Integration

### Modify pat2vec/pat2vec_main_methods/main_batch.py

Import and integrate your new method in the processing loop.

---

## Part 7: Testing

### Create Test File

Create `pat2vec/tests/test_get_methods/test_new_type_get.py` with tests for:

- Search function returns DataFrame
- Feature calculation handles valid data
- Feature calculation handles empty data
- negate_biochem flag behavior
- End-to-end integration

### Run Tests

```bash
cd /workspaces/pat2vec
pytest pat2vec/tests/test_get_methods/test_new_type_get.py -v
```

---

## Part 8: Checklist for New Method Development

**Planning Phase:**
- [ ] Identified data source (Elasticsearch index OR local file/CSV)
- [ ] Defined required fields (must include `client_idcode`)
- [ ] Decided feature calculations needed
- [ ] Chose batch vs non-batch approach
- [ ]

**Implementation Phase:**
- [ ] Created `pat2vec_get_methods/get_method_<type>.py`
- [ ] Implemented `search_<type>()` function (for CSV/files) or Elasticsearch query
- [ ] Implemented `get_current_pat_<type>()` or `get_<type>_features()` entry point
- [ ] Added proper logging with `_logger`
- [ ] Handled empty DataFrames
- [ ] For file-based methods: added config attribute for user-provided path

**Elasticsearch Integration Phase (if using ES):**
- [ ] If the patient ID field is a `keyword` type, use `<field>.keyword` in term queries (e.g., `"HospitalID.keyword"`)
- [ ] Add to `pat2vec/util/elasticsearch_index_config.py` with correct field mappings
- [ ] Created batch method (optional)
- [ ] Added to `get_prefetch_batches.py` (if applicable)
- [ ] Integrated into `main_batch.py`

**Testing Phase:**
- [ ] Created test file `tests/test_get_methods/test_<type>_get.py`
- [ ] Tests cover search, calculate, and integration
- [ ] All tests pass

---

## Summary

The key principles for adding new get methods:

1. **Follow existing patterns** - Copy from similar methods in the codebase
2. **Use `_logger` consistently** - Enables debugging and monitoring
3. **Handle edge cases** - Empty DataFrames, NaN values, missing fields
4. **Test thoroughly** - Cover both happy path and error conditions
5. **Document everything** - Docstrings, doc files, and usage examples

---

## Related Resources

- [Customizing Feature Engineering](./customizing-feature-engineering.md)
- [Feature Engineering Tutorial](../data-extraction/02-feature-engineering.md)
- [Architecture Overview](../../Architecture-and-Pipeline.md)
