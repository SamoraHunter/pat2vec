# Configuration Validation

## Overview

Configuration validation ensures that your pat2vec configuration is valid before running a pipeline. This page provides common validation patterns and how to use the ConfigSchema from config_schema.py.

## Quick Start

```python
from datetime import datetime

from pat2vec.util.config_schema import (
    ConfigSchema,
    TimeWindowConfig,
    validate_config,
)

# Method 1: Direct instantiation (recommended for new code)
config = ConfigSchema(
    proj_name="my_project",
    time_windows=TimeWindowConfig(start_date=datetime(2023, 1, 1), years=1),
)

# Method 2: From dictionary (nested sections are validated and coerced)
config_dict = {
    "proj_name": "my_project",
    "time_windows": {"start_date": datetime(2023, 1, 1), "years": 1},
}
config = validate_config(config_dict)
```

> **Note:** `ConfigSchema` accepts these top-level fields: `proj_name`,
> `remote_dump`, `suffix`, `treatment_doc_filename`,
> `treatment_control_ratio_n`, and `main_options` - plus nested sub-configuration
> sections (`paths`, `time_windows`, `backend`, `patient_config`, `medcat`,
> `operational`, `processing`, `time_fields`, `elasticsearch`, `log_rotation`).
> Unknown top-level keys are **silently ignored** by pydantic, so put time
> window settings under `time_windows`, operational flags under `operational`,
> and so on.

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
from pat2vec.util.config_schema import validate_config

try:
    validated = validate_config(my_config)
    print(f"Configuration valid for project '{validated.proj_name}'")
except Exception as e:
    print(f"Configuration error: {e}")
    print(f"Check: {getattr(e, 'url', None)}")
```

> **Note:** The pipeline entry point (`main`) consumes `config_class`
> instances. `ConfigSchema`/`validate_config` provide strict validation of
> configuration dictionaries (used by the CLI and new code); use
> `migrate_config_to_schema()` to check a legacy `config_class` instance
> against the schema.

### Validating Individual Parameters

```python
from datetime import datetime

import pandas as pd

from pat2vec.util.config_schema import (
    ConfigSchema,
    PatientConfig,
    TimeWindowConfig,
)

config = ConfigSchema(
    proj_name="valid_test",
    time_windows=TimeWindowConfig(start_date=datetime(2023, 1, 1), years=1),
    patient_config=PatientConfig(
        individual_patient_window=True,
        individual_patient_window_df=pd.DataFrame(
            {"patient_id": ["PAT001"], "start_date": [pd.Timestamp("2020-06-15")]}
        ),
        individual_patient_id_column_name="patient_id",
        individual_patient_window_start_column_name="start_date",
    ),
)
```

### Testing Mode Validation

```python
from pat2vec.util.config_schema import (
    ConfigSchema,
    MedCATConfig,
    OperationalConfig,
)

# Valid - testing mode compatible settings
config = ConfigSchema(
    proj_name="test_valid",
    remote_dump=False,  # Must be False in test mode
    operational=OperationalConfig(testing=True),
    medcat=MedCATConfig(dummy_medcat_model=True),
)

# Invalid - incompatible settings
try:
    config = ConfigSchema(
        proj_name="test_invalid",
        remote_dump=True,
        operational=OperationalConfig(testing=True),
    )
except Exception as e:
    # ConfigSchema is a pydantic model: conflicts surface as validation
    # errors when the object is constructed.
    print(f"Validation failed: {e}")
```

## Migration from Legacy Config

If you're using the legacy `config_class`, migrate to validated schema:

```python
from datetime import datetime

from pat2vec import config_class
from pat2vec.util.config_schema import migrate_config_to_schema

old_config = config_class(proj_name="legacy", start_date=datetime(2023, 1, 1))
new_schema = migrate_config_to_schema(old_config)
```

## Validation Best Practices

### Always Validate Before Running

```python
try:
    config = validate_config(config_dict)
    print(f"✅ Valid configuration for project '{config.proj_name}'")
except Exception as e:
    print(f"Error: {e}")
    print(f"Documentation: {getattr(e, 'url', None)}")
```

## Related Documentation

- [Configuration Guide](../Configuration-Guide.md) - Complete configuration reference
- [Deployment Mode Configuration](./DeploymentModeError.md)
- [Test Mode Troubleshooting](./TestModeError.md)
- [IPW Configuration](./IPWConfigurationError.md)
