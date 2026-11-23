# Testing Best Practices

## Overview

This guide covers testing patterns and best practices for use with pat2vec, including testing with dummy data, integration testing, and production-ready configurations.

## Quick Start - Test Mode

```python
from pat2vec import config_class

config = config_class(
    proj_name="quick_test",
    testing=True,
    verbosity=5,
)

# Uses synthetic patient data, no Elasticsearch required
```

## Testing Patterns

### 1. Unit Testing with ConfigSchema

```python
from pat2vec.util.config_schema import ConfigSchema, validate_config_dict
import pytest


def test_valid_config():
    config = ConfigSchema(
        proj_name="test_project",
        testing=True,
        start_date=(2023, 1, 1),
        years=1,
    )
    assert config.proj_name == "test_project"
    assert config.testing is True


def test_invalid_storage_backend():
    with pytest.raises(Exception):
        ConfigSchema(
            proj_name="test",
            storage_backend="invalid_value",
        )


def test_ipw_missing_dataframe():
    with pytest.raises(Exception):
        ConfigSchema(
            proj_name="test",
            individual_patient_window=True,
        )
```

### 2. Integration Testing with Test DB

```python
from pat2vec import config_class
import tempfile
import os


def test_with_test_database():
    # Create temporary directory and database
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = os.path.join(tmpdir, "test.db")

        config = config_class(
            proj_name="integration_test",
            testing=True,
            testing_elastic=False,
            storage_backend="database",
            db_connection_string=f"sqlite:///{db_path}",
            sample_treatment_docs=10,
        )

        # Pipeline will use test dummy data with the temp DB
```

### 3. Feature Extraction Testing

```python
from pat2vec import config_class
import pandas as pd


def test_demographics_extraction():
    config = config_class(
        proj_name="demo_test",
        testing=True,
        main_options={
            "demo": True,  # Only extract demographics (fastest)
            "bloods": False,
            "drugs": False,
        },
        sample_treatment_docs=5,
    )

    # Quick test to verify feature extraction works
```

### 4. Error Handling Tests

```python
from pat2vec.util.error_handling import ConfigValidationError


def test_remote_dump_with_testing():
    config = config_class(
        proj_name="test",
        testing=True,
        remote_dump=True,  # Should raise error
    )

    # When run, this should fail with specific error message and URL
```

## Testing Best Practices

### Use Minimal Feature Set for Fast Tests

```python
config = config_class(
    testing=True,
    main_options={"demo": True},  # Quickest feature
    sample_treatment_docs=3,  # Small batch
)
```

### Verify Configuration Errors Include Documentation Links

```python
from pat2vec.util.error_handling import ConfigValidationError

try:
    # This will raise an error with documentation URL
    config = config_class(mode="invalid_mode")
except ConfigValidationError as e:
    assert "DeploymentModeError.html" in str(e)
    assert e.url.endswith("DeploymentModeError.html")
```

### Clean Up Test Artifacts

```python
import shutil
from pathlib import Path


def test_cleanup():
    try:
        # Run tests...
        pass
    finally:
        # Clean up any generated files/directories
        if Path("test_project").exists():
            shutil.rmtree("test_project")
```

## Related Documentation

- [Configuration Guide](../Configuration-Guide.md) - Full configuration reference
- [Testing Mode Troubleshooting](./TestModeError.html)
- [Deployment Mode Configuration](./DeploymentModeError.html)
