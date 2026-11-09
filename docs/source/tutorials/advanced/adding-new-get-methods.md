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

Determine which Elasticsearch index contains your data:

```python
# Check existing indices
indices = ["epr_documents", "epic_clinical_notes", "pat_obs", ...]

# Your new data might be in:
# - A new index (create Elasticsearch mapping first)
# - An existing index (add to query fields list)
```

### Step 2: Define Required Fields

List all fields you need to extract:

```python
NEW_TYPE_FIELDS = [
    "client_idcode",      # Patient identifier (MUST be included)
    "observedwhen",       # Timestamp for time-based filtering
    "result_value",       # Main measurement value
    "test_name",          # Type of observation
    "unit",               # Measurement unit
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
    └── get_method_<new_type>.py      # Your new method
```

### Complete Template

See full template at: `/workspaces/pat2vec/docs/source/tutorials/advanced/get-method-template.py`

Then extract the key sections and write to `/workspaces/pat2vec/docs/source/tutorials/advanced/get-method-template.py` as a reference file.

---

## Part 3: Configure Elasticsearch Fields

### Update elasticsearch_index_config.py

Add your field configuration to `pat2vec/util/elasticsearch_index_config.py`.

See full pattern at existing fields like `BLOODS_FIELDS`, `BMI_FIELDS`.

### Key Points:

1. **Always include `client_idcode`** - Used for patient matching
2. **Include time field** - For timestamp-based filtering
3. **Add type-specific fields** - Based on your data structure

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
- [ ] Identified Elasticsearch index/source
- [ ] Defined required fields (must include `client_idcode`)
- [ ] Decided feature calculations needed
- [ ] Chose batch vs non-batch approach

**Implementation Phase:**
- [ ] Created `pat2vec_get_methods/get_method_<type>.py`
- [ ] Implemented `search_<type>()` function
- [ ] Implemented `calculate_<type>_features()` function
- [ ] Implemented `get_<type>_features()` entry point
- [ ] Added proper logging with `_logger`
- [ ] Handled empty DataFrames

**Integration Phase:**
- [ ] Updated `elasticsearch_index_config.py` with field config
- [ ] Exported functions in `pat2vec_get_methods/__init__.py`
- [ ] Created batch method (optional)
- [ ] Added to `get_prefetch_batches.py`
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
