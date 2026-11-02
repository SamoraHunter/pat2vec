# Configuration Validation Guide

This guide shows common invalid configuration combinations and how to fix them.

## Overview

Pat2vec has many configurable parameters across different modules. This page documents common misconfigurations and their solutions.

## Common Invalid Combinations

### 1. Date Range Conflicts

#### ❌ Invalid: End date before start date
```python
from pat2vec.util.config_pat2vec import config_class

# INVALID: global_end_year is BEFORE global_start_year
config = config_class(
    proj_name="invalid_dates",
    global_start_year=2023,
    global_start_month=1,
    global_start_day=1,
    global_end_year=2020,  # ❌ Before start year!
    global_end_month=12,
    global_end_day=31,
)
```

**Error:** `ValueError: End date must be after start date`

#### ✅ Fix:
```python
config = config_class(
    proj_name="valid_dates",
    global_start_year=2020,
    global_start_month=1,
    global_start_day=1,
    global_end_year=2023,  # ✅ After start year
    global_end_month=12,
    global_end_day=31,
)
```

---

### 2. Missing Required Paths

#### ❌ Invalid: No credentials file
```python
# INVALID: credentials_path doesn't exist or isn't specified
config = config_class(
    proj_name="no_credentials",
    # credentials_path missing!
    db_connection_string=None,  # Also missing alternative
)
```

**Error:** `FileNotFoundError: Credentials file not found` or connection errors

#### ✅ Fix Options:

**Option A: Explicit credentials path**
```python
config = config_class(
    proj_name="with_credentials",
    credentials_path="/path/to/credentials.py",  # ✅ Valid path
)
```

**Option B: Direct connection string**
```python
# For database backend with direct connection
config = config_class(
    proj_name="direct_db",
    storage_backend="database",
    db_connection_string="postgresql://user:pass@localhost/dbname",  # ✅ Direct credentials
)
```

---

### 3. Invalid Feature Selection

#### ❌ Invalid: Non-existent feature type
```python
# INVALID: 'nonexistent_feature' is not a valid method
config = config_class(
    proj_name="invalid_features",
    features=["nonexistent_feature", "demo"],  # ❌ First feature doesn't exist
)
```

**Error:** `AttributeError: Module has no attribute for nonexistent_feature`

#### ✅ Valid Feature List:
```python
# Check available features in the package
from pat2vec import GET_METHOD_INDEX_MAP

print("Available features:", list(GET_METHOD_INDEX_MAP.keys()))

# Then use valid values
config = config_class(
    proj_name="valid_features",
    features=[
        "demo",  # Demographics
        "bloods",  # Blood tests
        "bmi",  # BMI measurements
        "news",  # NEWS scores
        "drugs",  # Medications
        "diagnostics",  # Diagnostic orders
    ],  # ✅ All valid feature names
)
```

---

### 4. Conflicting Storage Backends

#### ❌ Invalid: Both database and file storage path specified without backend type
```python
# INVALID: Ambiguous about which storage to use
config = config_class(
    proj_name="ambiguous_storage",
    db_connection_string="postgresql://localhost/mydb",  # Database
    output_dir="/path/to/output",  # File-based (conflict!)
)
```

**Warning:** Behavior undefined - may use either backend unexpectedly

#### ✅ Fix: Specify storage_backend explicitly
```python
# Option A: Database only
config = config_class(
    proj_name="database_only",
    storage_backend="database",  # ✅ Explicitly database
    db_connection_string="postgresql://localhost/mydb",
)

# Option B: File-based only
config = config_class(
    proj_name="file_based",
    storage_backend="filesystem",  # ✅ Explicitly filesystem
    output_dir="/path/to/output",
)
```

---

### 5. Elasticsearch Configuration Issues

#### ❌ Invalid: Empty or unreachable host
```python
# INVALID: Empty host list
config = config_class(
    proj_name="invalid_es",
    elastic_hosts="",  # ❌ Empty string
)

# OR: Host not reachable
config = config_class(
    proj_name="unreachable_es",
    elastic_hosts="http://localhost:9200",  # ❌ But ES is on different port
)
```

**Error:** `ConnectionError` or timeout

#### ✅ Fix: Valid Elasticsearch configuration
```python
config = config_class(
    proj_name="valid_es",
    elastic_hosts=["http://localhost:9200"],  # ✅ List format
    elastic_user="your_username",
    elastic_password="your_password",
)

# Test connection before full run:
from pat2vec.util.credential import validate_credentials

if validate_credentials(config):
    print("✅ Elasticsearch connection validated")
    # Proceed with pipeline
else:
    print("❌ Check your Elasticsearch configuration")
```

---

### 6. Anonymization Configuration Conflicts

#### ❌ Invalid: DeID model path doesn't exist
```python
# INVALID: Model file doesn't exist at specified path
config = config_class(
    proj_name="missing_deid",
    processing=ConfigProcessing(
        anonymize_documents=True,
        anonymization_model_path="/path/to/nonexistent_model.zip",  # ❌ File not found
    ),
)
```

**Error:** `FileNotFoundError: DeID model not found`

#### ✅ Valid: Check file exists before setting
```python
import os

deid_model_path = "/path/to/actual_model.zip"

if not os.path.exists(deid_model_path):
    raise FileNotFoundError(f"Model not found at {deid_model_path}")

config = config_class(
    proj_name="valid_deid",
    processing=ConfigProcessing(
        anonymize_documents=True,
        anonymization_model_path=deid_model_path,  # ✅ File exists
    ),
)
```

---

## Configuration Validation Patterns

### Pattern 1: Pre-flight Check Function
```python
def validate_config_before_run(config):
    """Check common configuration issues before full pipeline execution."""

    errors = []

    # Date validation
    if config.global_end_year < config.global_start_year:
        errors.append("End date is before start date")

    # Path validation
    if config.credentials_path and not os.path.exists(config.credentials_path):
        errors.append(f"Credentials file not found: {config.credentials_path}")

    # Feature validation
    from pat2vec import GET_METHOD_INDEX_MAP
    for feature in config.features:
        if feature not in GET_METHOD_INDEX_MAP:
            errors.append(f"Unknown feature: {feature}")

    if errors:
        raise ValueError("Configuration errors:\n" + "\n".join(errors))

    return True

# Use it before running
try:
    validate_config_before_run(config)
    print("✅ Configuration validated")
except ValueError as e:
    print(f"❌ Configuration errors:\n{e}")
```

### Pattern 2: Minimal Valid Configuration Template
```python
from pat2vec.util.config_pat2vec import config_class

def get_minimal_valid_config(project_name="my_project"):
    """Return a minimally valid configuration that can be modified."""

    return config_class(
        proj_name=project_name,

        # Required: Either credentials_path OR direct db_connection_string
        credentials_path="/path/to/credentials.py",  # Set to your path

        # Date range (required)
        global_start_year=2020,
        global_start_month=1,
        global_start_day=1,
        global_end_year=2023,
        global_end_month=12,
        global_end_day=31,

        # At least one feature (required)
        features=["demo"],

        # Output location
        output_dir="/path/to/output",
    )

# Modify as needed
config = get_minimal_valid_config("my_analysis")
config.features = ["demo", "bloods", "bmi"]  # Add more features
```

## Recommended Workflow

1. **Start with validation** - Use a pre-flight checker before running
2. **Use templates** - Start from working configurations (see Cookbook)
3. **Test incrementally** - Validate configuration at each modification step
4. **Read error messages carefully** - Pat2vec's errors often indicate missing parameters directly

## Getting Help with Configuration

- Check logs for specific error messages
- Review the [Configuration Guide](Configuration-Guide.md) for detailed parameter descriptions
- See [Frequently Asked Questions](Frequently-Asked-Questions.md) for common issues
