# Configuration Validation

## Overview

Configuration validation ensures that your pat2vec configuration is valid before running a pipeline. This page provides common validation patterns and how to use the ConfigSchema from config_schema.py.

## Quick Start

```python
from pat2vec.util.config_schema import ConfigSchema, validate_config_dict

# Method 1: Direct instantiation (recommended for new code)
config = ConfigSchema(
    proj_name="my_project",
    start_date=(2023, 1, 1),
    years=1,
)

# Method 2: From dictionary
config_dict = {
    "proj_name": "my_project",
    "start_date": (2023, 1, 1),
    "years": 1,
}
config = validate_config_dict(config_dict)
```

## Validation Errors

### Configuration Error Format

All configuration errors include:
- **Error code**: e.g., \`PAT2VEC_CONFIG_VALIDATION_ERROR\`
- **Context**: Details about what failed (field name, provided value)
- **Documentation URL**: Link to specific error page
- **Human-readable message**: Explanation of the problem and solution

### Example Error Output

```
[PAT2VEC_CONFIG_VALIDATION_ERROR] Invalid storage_backend value 'postgres'.
Context: config_field=storage_backend, provided_value=postgres, valid_values=['database', 'filesystem']
Docs: https://samorahunter.github.io/pat2vec/errors/StorageBackendError.html
```

## Common Validation Scenarios

### Validating Before Pipeline Start

```python
from pat2vec.util.config_schema import validate_config_dict

try:
    validated = validate_config_dict(my_config)
    extractor = FeatureExtractionPipeline(validated)
except Exception as e:
    print(f"Configuration error: {e}")
    print(f"Check: {e.url}")
```

### Validating Individual Parameters

```python
from pat2vec.util.config_schema import ConfigSchema
import pandas as pd

config = ConfigSchema(
    proj_name="valid_test",
    start_date=(2023, 1, 1),
    years=1,

    individual_patient_window=True,
    individual_patient_window_df=pd.DataFrame({
        "patient_id": ["PAT001"],
        "start_date": [pd.Timestamp("2020-06-15")]
    }),
    individual_patient_id_column_name="patient_id",
)
```

### Testing Mode Validation

```python
# Valid - testing mode compatible settings
config = ConfigSchema(
    proj_name="test_valid",
    testing=True,
    remote_dump=False,  # Must be False in test mode
    dummy_medcat_model=True,
)

# Invalid - incompatible settings
try:
    config = ConfigSchema(
        proj_name="test_invalid",
        testing=True,
        remote_dump=True,
    )
except Exception as e:
    print(f"Validation failed: {e.message}")
```

## Migration from Legacy Config

If you're using the legacy `config_class`, migrate to validated schema:

```python
from pat2vec.util.config_schema import migrate_config_to_schema

old_config = config_class(proj_name="legacy", start_date=(2023, 1, 1))
new_schema = migrate_config_to_schema(old_config)
```

## Validation Best Practices

### Always Validate Before Running

```python
try:
    config = validate_config_dict(config_dict)
    pipeline = FeatureExtractionPipeline(config)
    pipeline.run()
except Exception as e:
    print(f"Error: {e.message}")
    print(f"Documentation: {e.url}")
```

## Related Documentation

- [Configuration Guide](../Configuration-Guide.md) - Complete configuration reference
- [Deployment Mode Configuration](./DeploymentModeError.html)
- [Test Mode Troubleshooting](./TestModeError.html)
- [IPW Configuration](./IPWConfigurationError.html)
