# Test Mode Configuration and Troubleshooting

## Overview

Pat2vec's test mode uses dummy data generators instead of extracting real patient data from Elasticsearch. This allows for rapid iteration during development without requiring a running Elasticsearch instance.

## When to Use Test Mode

| Scenario | Recommended Setting |
|----------|---------------------|
| Development and learning | `mode="development"` or `testing=True` |
| Testing new features locally | `testing=True`, `testing_elastic=False` |
| Integration testing | `mode="staging"` (test DB) |
| Production runs | `mode="production"` or `testing=False` |

## Common Errors

### Testing and Remote Dump Incompatibility

**Error:**
```
[PAT2VEC_CONFIG_VALIDATION_ERROR] Testing mode and remote_dump cannot be enabled simultaneously.
```

**Cause:** When test mode is active, pat2vec uses dummy data generators which don't support SFTP remote dumping. This restriction applies to:
- `mode="development"` (automatically enables testing)
- Explicitly setting `testing=True`
- Any usage of dummy data generators

**Solution:**
```python
# ❌ WRONG - Cannot use remote_dump with test mode
config = config_class(
    proj_name="test_remote",
    testing=True,  # or mode="development"
    remote_dump=True,
)

# ✅ CORRECT - Use production mode for SFTP
config = config_class(
    proj_name="prod_remote",
    testing=False,  # Must be False for remote_dump
    remote_dump=True,
)
```

### Testing Mode Benefits

When test mode is enabled, you get:
- **Instant startup** - No Elasticsearch connection needed
- **Synthetic patient data** - Realistic but fictional patients
- **Zero side effects** - No real data modified
- **Consistent results** - Same seed produces same output

## Configuration Examples

### Basic Test Mode

```python
from pat2vec import config_class

config = config_class(
    proj_name="quick_test",
    testing=True,  # Use dummy data generators
    verbosity=5,   # See what's happening
)

# This will:
# - Generate synthetic patients automatically
# - Skip Elasticsearch entirely
# - Process features using generated data
```

### Test Mode with Specific Patients

```python
config = config_class(
    proj_name="test_batch",
    testing=True,
    sample_treatment_docs=10,  # Only process 10 synthetic patients
)

# Fast iteration: generate 10 patients and extract features
```

## Testing vs Production Checklist

| Task | Test Mode | Production Mode |
|------|-----------|-----------------|
| Elasticsearch needed? | No | Yes |
| SFTP/remote_dump supported? | ❌ No | ✅ Yes |
| Real patient data used? | ❌ Dummy data only | ✅ Real clinical data |
| Data written to DB/files? | ✅ Yes (to test paths) | ✅ Yes (to production paths) |
| MedCAT loading required? | ❌ Optional (`dummy_medcat_model=True`) | ✅ Required |

## Debugging Test Mode Issues

### Issue: "Dummy MedCAT model not available"

**Error:** MedCAT operations fail when `dummy_medcat_model=False` but no real model is loaded.

**Solution:**
```python
# Option 1: Use dummy model (default in test mode)
config = config_class(testing=True, dummy_medcat_model=True)

# Option 2: Provide real model path (not recommended for testing)
config = config_class(
    testing=True,
    override_medcat_model_path="/path/to/real/model.zip",
)
```

### Issue: Slow test runs

**Cause:** Some features still perform processing even in test mode.

**Solution:**
```python
# Minimal configuration for fastest tests
config = config_class(
    proj_name="fast_test",
    testing=True,
    main_options={
        "demo": True,  # Quickest feature to extract
        "bloods": False,
        "drugs": False,
        "annotations": False,  # Skip slow annotation steps
    },
)
```

## Related Documentation

- [Configuration Guide](../Configuration-Guide.md) - Complete configuration reference
- [Deployment Mode Configuration](./DeploymentModeError.md) - Understanding development/staging/production modes
- [Storage Backend Selection](./StorageBackendError.md) - Database vs file storage options
