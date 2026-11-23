# FileNotFoundError Configuration

## Overview

Pat2vec processes files and directories throughout its pipeline. When file or directory operations fail, you'll encounter FileNotFoundError or similar errors.

## Common Scenarios

### Patient Cohort File Not Found

**Error:**
```
[PAT2VEC_CONFIG_VALIDATION_ERROR] treatment_doc_filename 'path/to/patients.csv' does not exist.
Context: provided_path=path/to/patients.csv, working_directory=/current/working/dir, file_exists=False
```

**Cause:** The input CSV file containing your patient cohort list cannot be found.

**Solution:**
```python
# Check current directory:
import os

print(os.getcwd())
print(os.listdir("."))

# Verify the file exists and path is correct:
config = config_class(
    proj_name="study",
    treatment_doc_filename="/absolute/path/to_patients.csv",  # Use absolute path if needed
)
```

### Anonymization Model Path Not Found

**Error:**
```
[PAT2VEC_CONFIG_VALIDATION_ERROR] Anonymization model path does not exist: /path/to/model.zip
Context: provided_path=/path/to/model.zip, working_directory=/current/working/dir
```

**Cause:** The anonymization MedCAT model pack cannot be found.

**Solution:**
```python
# Verify the model exists:
from pathlib import Path

model_path = Path("/path/to/model.zip")
print(f"Model exists: {model_path.exists()}")

# If not, download or move it to the correct location:
config = config_class(
    proj_name="anonymized",
    anonymize_documents=True,
    anonymization_model_path="/correct/path/to/medcat_model_pack.zip",
)
```

## Troubleshooting Steps

1. **Check current working directory:**
   ```python
   import os

   print(f"Current directory: {os.getcwd()}")
   ```

2. **Verify file exists:**
   ```python
   from pathlib import Path

   filepath = Path("your_file.csv")
   print(f"File exists: {filepath.exists()}")

   # List contents of current directory
   for item in filepath.parent.glob("*"):
       print(item)
   ```

3. **Use absolute paths:**
   ```python
   from pathlib import Path

   base_path = Path("/your/project/root")
   filepath = base_path / "data" / "patients.csv"

   config = config_class(
       treatment_doc_filename=str(filepath),
   )
   ```

4. **For development/testing, use dummy data:**
   ```python
   config = config_class(
       testing=True,
       # No need for real file - uses synthetic patients
   )
   ```

## File Path Best Practices

### Use Absolute Paths in Production
```python
# ✅ Good - absolute path
config = config_class(
    treatment_doc_filename="/home/user/projects/study/patients.csv",
)
```

### Verify Paths Before Running
```python
from pathlib import Path

input_file = "patients.csv"
filepath = Path(input_file)

if not filepath.exists():
    raise FileNotFoundError(f"Input file not found: {filepath}")

config = config_class(treatment_doc_filename=input_file)
```

## Related Documentation

- [Configuration Guide](../Configuration-Guide.md) - Complete path configuration reference
- [Deployment Mode Configuration](./DeploymentModeError.md) - Development vs production path handling
- [Test Mode Troubleshooting](./TestModeError.md) - Using dummy data without real files
