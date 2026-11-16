# Deployment Mode Configuration

## Overview

The `mode` parameter in pat2vec configuration controls the deployment environment and determines which data sources and configurations are used.

## Valid Values

| Value | Description | Use Case |
|-------|-------------|----------|
| `development` | Uses dummy data generators, no Elasticsearch | Local development, testing, learning |
| `staging` | Uses test database with mock Elasticsearch | Integration testing |
| `production` | Uses real clinical data from Elasticsearch | Actual patient data processing |

## Common Errors

### Invalid Mode Value

**Error:**
```
[PAT2VEC_CONFIG_VALIDATION_ERROR] Invalid mode value 'invalid'. Must be one of: development, staging, production
```

**Cause:** You provided a string that doesn't match any valid deployment mode.

**Solution:**
```python
# ❌ WRONG - Invalid mode value
config = config_class(
    mode="prod",  # Should be "production"
)

# ✅ CORRECT - Valid mode values
config = config_class(mode="development")  # For local development
config = config_class(mode="staging")      # For testing with mock data
config = config_class(mode="production")   # For production use
```

### Testing Mode Incompatible with Production Features

**Error:**
```
[PAT2VEC_CONFIG_VALIDATION_ERROR] Testing mode and remote_dump cannot be enabled simultaneously.
```

**Cause:** When `mode="development"` is set, pat2vec automatically enables `testing=True`, which uses dummy data generators. These don't support SFTP remote dumping.

**Solution:**
```python
# ❌ WRONG - Testing mode doesn't support SFTP
config = config_class(
    mode="development",
    remote_dump=True,  # Cannot use with testing mode
)

# ✅ CORRECT - Disable testing for production features
config = config_class(
    mode="production",  # or explicitly: testing=False
    remote_dump=True,
)
```

## Configuration Examples

### Development Environment

```python
from pat2vec import config_class

config = config_class(
    proj_name="my_dev_project",
    mode="development",  # Uses dummy data
    main_options={
        "demo": True,
        "bloods": False,  # Disable features you don't need
    },
)
```

### Staging/Integration Testing

```python
config = config_class(
    proj_name="staging_test",
    mode="staging",  # Uses test database with Elasticsearch
    main_options={
        "demo": True,
        "bloods": True,
    },
)
```

### Production Environment

```python
config = config_class(
    proj_name="production_run",
    mode="production",  # Uses real clinical data
    start_date=datetime(2023, 1, 1),
    years=1,
    main_options={
        "demo": True,
        "bloods": True,
        "drugs": True,
        "annotations": True,
    },
)
```

## Related Documentation

- [Configuration Guide](../Configuration-Guide.md) - Complete configuration reference
- [Testing Mode Troubleshooting](./TestModeError.md) - Testing-specific issues
- [Storage Backend Selection](./StorageBackendError.md) - Database vs file storage
