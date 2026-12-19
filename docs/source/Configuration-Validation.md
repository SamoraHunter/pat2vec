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

**Behaviour:** pat2vec does not raise for inverted dates — `config_class` swaps them and logs a warning (`_validate_and_fix_global_dates`). Verify the resulting window matches your intent.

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

**Behaviour:** a missing credentials file does not raise `FileNotFoundError` — pat2vec logs a warning and attempts to auto-create a template credentials file (`create_credentials_file()`); the run then fails with connection errors until real values are provided.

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
# INVALID: config_class has no `features` parameter — features are enabled
# through the `main_options` dictionary of boolean flags.
config = config_class(
    proj_name="invalid_features",
    features=["nonexistent_feature", "demo"],  # ❌ Unexpected keyword argument
)
```

**Error:** `TypeError: __init__() got an unexpected keyword argument 'features'`

#### ✅ Valid Feature List:
```python
# Features are enabled via main_options. Unknown keys raise a
# ConfigValidationError that lists the invalid and valid option names.
config = config_class(
    proj_name="valid_features",
    main_options={
        "demo": True,  # Demographics
        "bloods": True,  # Blood tests
        "bmi": True,  # BMI measurements
        "news": True,  # NEWS scores
        "drugs": True,  # Medications
        "diagnostics": True,  # Diagnostic orders
    },  # ✅ All valid main_options keys
)
```

---

### 4. Conflicting Storage Backends

#### ❌ Invalid: Database connection string with a non-database backend (or a non-existent parameter)
```python
# INVALID: db_connection_string is only used when storage_backend="database";
# output_dir is not a config_class parameter at all.
config = config_class(
    proj_name="ambiguous_storage",
    storage_backend="filesystem",
    db_connection_string="postgresql://localhost/mydb",  # ❌ Ignored by this backend
    output_dir="/path/to/output",  # ❌ Unexpected keyword argument
)
```

**Result:** `output_dir` raises `TypeError`; the `db_connection_string` is silently ignored when `storage_backend="filesystem"`.

#### ✅ Fix: Specify storage_backend explicitly
```python
# Option A: Database only
config = config_class(
    proj_name="database_only",
    storage_backend="database",  # ✅ Explicitly database
    db_connection_string="postgresql://localhost/mydb",
)

# Option B: File-based only (project output location is controlled by root_path)
config = config_class(
    proj_name="file_based",
    storage_backend="filesystem",  # ✅ Explicitly filesystem
    root_path="/path/to/project/",
)
```

---

### 5. Elasticsearch Configuration Issues

#### ❌ Invalid: Passing Elasticsearch settings as config_class parameters
```python
# INVALID: config_class has no elastic_* parameters. Elasticsearch
# connection details live in credentials.py (or environment variables).
config = config_class(
    proj_name="invalid_es",
    elastic_hosts="",  # ❌ Unexpected keyword argument
)
```

**Error:** `TypeError: __init__() got an unexpected keyword argument 'elastic_hosts'`

#### ✅ Fix: Valid Elasticsearch configuration
```python
# Define connection details in credentials.py:
#   hosts = ["http://localhost:9200"]   # list of URLs
#   api_key = "..."                     # or username/password below:
#   # username = "your_username"
#   # password = "your_password"

# Validate credentials before a full run:
from pat2vec.util.credentials import validate_credentials

ok, problems = validate_credentials(
    hosts_arg=["http://localhost:9200"],
    username_arg="your_username",
    password_arg="your_password",
)

if ok:
    print("✅ Elasticsearch credentials validated")
    # Proceed with pipeline
else:
    print("❌ Problems:", problems)
```

---

### 6. Anonymization Configuration Conflicts

#### ❌ Invalid: DeID model path doesn't exist
```python
# INVALID: Model file doesn't exist at specified path
# (anonymize_documents / anonymization_model_path are top-level config_class
# parameters — there is no ConfigProcessing wrapper.)
config = config_class(
    proj_name="missing_deid",
    anonymize_documents=True,
    anonymization_model_path="/path/to/nonexistent_model.zip",  # ❌ File not found
)
```

**Result:** the pipeline fails when it tries to load the missing DeID model.

#### ✅ Valid: Check file exists before setting
```python
import os

deid_model_path = "/path/to/actual_model.zip"

if not os.path.exists(deid_model_path):
    raise FileNotFoundError(f"Model not found at {deid_model_path}")

config = config_class(
    proj_name="valid_deid",
    anonymize_documents=True,
    anonymization_model_path=deid_model_path,  # ✅ File exists
)
```

---

## Configuration Validation Patterns

### Pattern 1: Pre-flight Check Function

pat2vec ships a built-in pre-flight validator. Call it before running the
pipeline: it raises `ConfigValidationError` listing critical errors, and
returns `(errors, warnings)` otherwise.

```python
from pat2vec import ConfigValidationError, validate_config_before_run


# Use it before running
try:
    errors, warnings = validate_config_before_run(config)
    print("✅ Configuration validated")
    for warning in warnings:
        print(f"⚠️  {warning}")
except ConfigValidationError as e:
    print(f"❌ Configuration errors:\n{e}")
```

The built-in validator checks paths, the deprivation index configuration,
temporal settings, feature conflicts, and batch compatibility. For custom
checks, inspect `config.main_options` (feature flags map to booleans; see the
Configuration Guide for the supported keys):

```python
def validate_feature_flags(config):
    """Custom check: every main_options value must be a boolean."""
    errors = []
    for feature, enabled in (config.main_options or {}).items():
        if not isinstance(enabled, bool):
            errors.append(
                f"main_options['{feature}'] must be a bool, "
                f"got {type(enabled).__name__}"
            )
    if errors:
        raise ValueError("Configuration errors:\n" + "\n".join(errors))
    return True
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
