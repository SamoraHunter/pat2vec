# Storage Backend Configuration

## Overview

Pat2vec supports two storage backends for intermediate data during processing:

| Backend | Description | Use Case |
|---------|-------------|----------|
| `database` (default) | SQLite or PostgreSQL database | Production, large cohorts, concurrent access |
| `file` | Local directory structure | Development, small cohorts, file-based workflow |

## Storage Backends

### Database Backend (Default)

Data is stored in a database (SQLite by default, configurable for PostgreSQL).

**Advantages:**
- Supports concurrent access from multiple processes
- Better performance with very large cohorts
- Easier to query intermediate results
- Automatic data versioning

**Configuration:**
```python
from pat2vec import config_class

config = config_class(
    proj_name="db_backend",
    storage_backend="database",  # Default, can be omitted
    db_connection_string="sqlite:////path/to/database.db",
)
```

### File Backend

Data is stored as files in a directory structure.

**Advantages:**
- Simple to inspect and debug
- No database required
- Direct file access for custom processing

**Configuration:**
```python
config = config_class(
    proj_name="file_backend",
    storage_backend="file",  # Use file system instead of database
)
```

## Common Errors

### Invalid Storage Backend Value

**Error:**
```
[PAT2VEC_CONFIG_VALIDATION_ERROR] Invalid storage_backend value 'postgres'. Must be one of: database, file (or filesystem). (database) - Uses SQLite or PostgreSQL. (file) - Uses local directory structure.
Context: config_field=storage_backend, provided_value=postgres, valid_values=['database', 'filesystem']
```

**Cause:** You specified a storage backend that isn't supported. Valid values are:
- `database` - Uses SQLite or PostgreSQL
- `file` / `filesystem` - Uses local directory structure

**Solution:**
```python
# ❌ WRONG - Invalid backend value
config = config_class(
    proj_name="invalid_backend",
    storage_backend="postgres",  # Not valid!
)

# ✅ CORRECT - Valid values
config = config_class(proj_name="db", storage_backend="database")
config = config_class(proj_name="file", storage_backend="file")
```

### Database Backend Without Connection String

**Warning/Behavior:**
If you use `storage_backend="database"` without specifying a `db_connection_string`, pat2vec will automatically create a SQLite database in your project folder.

**Solution:** Explicitly set the connection string for better control:
```python
config = config_class(
    proj_name="explicit_db",
    storage_backend="database",
    db_connection_string="sqlite:////path/to/your/project/database.db",
)
```

## Migration Guide

### From File to Database Backend

If you have existing file-based data and want to migrate:

1. Run your pipeline with `storage_backend="file"` as usual
2. When finished, consider processing results into a database for analysis
3. For future runs, use `storage_backend="database"`

Note: There's no automatic migration tool between backends. You'll need to re-run the extraction.

## Performance Comparison

| Metric | File Backend | Database Backend |
|--------|--------------|------------------|
| Setup time | Fast (mkdir) | Medium (DB initialization) |
| I/O performance | Good for small data | Better for large data |
| Concurrent access | ❌ No | ✅ Yes |
| Query flexibility | ❌ Limited to files | ✅ SQL queries |
| Storage efficiency | Similar | Similar |

## Related Documentation

- [Configuration Guide](../Configuration-Guide.md) - Complete configuration reference
- [Deployment Mode Configuration](./DeploymentModeError.md) - Production vs development storage considerations
- [Testing Mode Troubleshooting](./TestModeError.md) - Testing with different backends
