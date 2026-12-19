# Tutorial 3: Batch Processing and Optimization

## Learning Objectives

By the end of this tutorial, you will be able to:

1. Understand how batch processing works internally in pat2vec
2. Choose between standard vs merged batches for your use case
3. Configure batch size and memory settings for large cohorts
4. Monitor batch processing progress and recover from interruptions

**Prerequisites:**
- Complete [Tutorial 2](02-feature-engineering.md) or have working feature extraction
- Understanding of database storage backends

---

## Overview: Batch Processing Architecture

pat2vec processes patients through three stages:

```
Patient Data → Individual Batches → Merged Batches → Aggregated Features
```

### What is a "Batch"?

A **batch** is a collection of clinical records for one patient, stored as
one CSV per data type under the project root:
- `{proj_name}/current_pat_bloods_batches/{patient_id}.csv`
- `{proj_name}/current_pat_drugs_batches/{patient_id}.csv`
- `{proj_name}/current_pat_documents_annotations_batches/{patient_id}.csv` (MedCAT annotations)

### Why Batch Processing?

| Benefit | Explanation |
|---------|-------------|
| **Memory Efficiency** | Process one patient at a time (vs loading all into RAM) |
| **Recovery** | Resume from where processing stopped |
| **Parallelization** | Distribute patients across multiple processes/machines |
| **Database Optimization** | Bulk insert with minimal I/O operations |

---

## Part 1: Understanding Batch Types

### Standard Batches (`get_pat_batch_*`)

Each patient's data is stored in separate CSV files:

```
project_folder/
├── current_pat_bloods_batches/
│   ├── PAT001.csv
│   └── PAT002.csv
├── current_pat_drugs_batches/
│   ├── PAT001.csv
│   └── PAT002.csv
├── current_pat_documents_annotations_batches/
│   ├── PAT001.csv
│   └── ...
```

**Use Cases**:
- Small to medium cohorts (<1000 patients)
- Detailed debugging required
- Per-patient analysis

### Merged Batches (`get_merged_pat_batch_*`)

Multiple patients' data are combined into single files. With the file
backend, merged files are written under `config.pre_merged_input_batches_path`
(`{root_path}/merged_input_pat_batches{suffix}/`):

```
project_folder/
├── merged_input_pat_batches/
│   ├── merged_bloods_batches.csv       # All patients' blood tests
│   ├── merged_drugs_batches.csv        # All patients' medications
│   ├── merged_diagnostics_batches.csv
│   ├── merged_mct_docs_batches.csv
│   └── merged_epr_docs_batches.csv
```

With `storage_backend="database"`, merged data is stored in the database and
the `get_merged_pat_batch_*` functions return the merged `pd.DataFrame`
directly.

**Use Cases**:
- Large cohorts (1000+ patients)
- Memory-constrained environments
- Cross-patient analysis

---

## Part 2: Configuration Options

### Batch Processing Mode

```python
from pat2vec import config_class

config = config_class(
    proj_name="batch_processing_demo",
    # Required for batch processing
    batch_mode=True,  # Enable batch mode (required)
    storage_backend="database",  # Database storage for large cohorts
    # Patient list options
    strip_list=True,  # Skip already processed patients (enables recovery)
    shuffle_pat_list=False,  # Randomize patient order (for load balancing)
    # Memory optimization
    prefetch_pat_batches=False,  # Avoid loading all batches into memory
    # Processing controls
    verbosity=5,  # Log level: 0-9 (higher = more verbose)
)
```

### Monitoring Progress

```python
from pat2vec import main
from tqdm import trange

pat2vec_obj = main(config_obj=config)

# Monitor processing progress
for i in trange(len(pat2vec_obj.all_patient_list), desc="Processing patients"):
    try:
        pat2vec_obj.pat_maker(i)
    except Exception as e:
        print(f"Error at patient {i}: {e}")
        continue

print("✅ Processing complete!")
```

---

## Part 3: Standard Batch Processing (Step-by-Step)

### Step 1: Initialize Pipeline

```python
from pat2vec import config_class, main

config = config_class(
    proj_name="standard_batches",
    batch_mode=True,
    main_options={
        "demo": True,
        "bloods": True,
        "drugs": True,
    },
)

pat2vec_obj = main(
    config_obj=config,
    cogstack=True,
)
```

### Step 2: Extract Individual Patient Batches

Each call to `pat_maker(i)` creates batch files:

```python
patient_id = pat2vec_obj.all_patient_list[0]

print(f"Processing patient: {patient_id}")
pat2vec_obj.pat_maker(0)

# Check what files were created. Each data type has its own batch directory
# under the project root, with one CSV file per patient.
import os

for batch_dir in (
    config.pre_bloods_batch_path,
    config.pre_drugs_batch_path,
):
    print(f"\nBatch directory: {batch_dir}")
    for file in os.listdir(batch_dir):
        print(f"  - {file}")
```

### Step 3: Inspect Batch Contents

```python
import os

import pandas as pd

# Read the bloods batch for inspection (one CSV per patient)
bloods_batch = pd.read_csv(
    os.path.join(config.pre_bloods_batch_path, f"{patient_id}.csv")
)

print("Bloods batch structure:")
print(bloods_batch.head())
print(f"\nShape: {bloods_batch.shape}")
```

### Step 4: Extract Features from Batches

```python
import os

import pandas as pd

from pat2vec import calculate_drug_features

# Read raw batch data (one CSV per patient, per data type)
drugs_df = pd.read_csv(
    os.path.join(config.pre_drugs_batch_path, f"{patient_id}.csv")
)

# calculate_drug_features works on per-medication DataFrames and needs a
# parsed `datetime` column
drugs_df["datetime"] = pd.to_datetime(drugs_df["order_createdwhen"], errors="coerce")
order_name_list = sorted(drugs_df["order_name"].dropna().unique().tolist())
order_name_df_dict = {
    name: drugs_df[drugs_df["order_name"] == name] for name in order_name_list
}
drugs_arg_dict = config.feature_engineering_arg_dict.get("drugs", {})

# Calculate features
drug_stats = calculate_drug_features(
    order_name_df_dict=order_name_df_dict,
    order_name_list=order_name_list,
    drugs_arg_dict=drugs_arg_dict,
)

print("\nDrug Features:")
for k, v in drug_stats.items():
    print(f"  {k}: {v}")
```

---

## Part 4: Merged Batch Processing (Memory Optimization)

### When to Use Merged Batches

| Scenario | Recommended Approach |
|----------|---------------------|
| Cohort size < 500 | Standard batches |
| Cohort size 500-2000 | Merged batches |
| Cohort size > 2000 | Merged batches + parallelization |

### Processing with Merged Batches

```python
from pat2vec import get_merged_pat_batch_bloods, get_merged_pat_batch_drugs

# Process multiple patients into merged batches.
# All four parameters are required; the function returns a merged DataFrame.
merged_bloods = get_merged_pat_batch_bloods(
    client_idcode_list=pat2vec_obj.all_patient_list,
    search_term="",  # currently unused in the query
    config_obj=pat2vec_obj.config_obj,
    cohort_searcher_with_terms_and_search=pat2vec_obj.cohort_searcher_with_terms_and_search,
)

print(f"Merged bloods shape: {merged_bloods.shape}")
```

### Inspecting Merged Batch Structure

```python
# merged_bloods is already a DataFrame — no need to read a file
print("Merged bloods structure:")
print(merged_bloods.head())
print(f"\nShape: {merged_bloods.shape}")
print(f"Unique patients: {merged_bloods['client_idcode'].nunique()}")
```

### Performance Comparison

```python
import time

# Standard batching approach (iterating through all patients)
start = time.time()
for i in range(len(pat2vec_obj.all_patient_list[:10])):  # Test with 10 patients
    pat2vec_obj.pat_maker(i)
standard_time = time.time() - start

print(f"Standard batching (10 patients): {standard_time:.2f}s")

# Merged batch approach (one operation for all)
start = time.time()
get_merged_pat_batch_bloods(
    client_idcode_list=pat2vec_obj.all_patient_list[:10],
    search_term="",
    config_obj=pat2vec_obj.config_obj,
    cohort_searcher_with_terms_and_search=(
        pat2vec_obj.cohort_searcher_with_terms_and_search
    ),
)
merged_time = time.time() - start

print(f"Merged batching (10 patients): {merged_time:.2f}s")
print(f"Speedup: {standard_time / merged_time:.1f}x")
```

---

## Part 5: Configuration for Large Cohorts

### Memory Optimization Settings

```python
config = config_class(
    proj_name="large_cohort",
    # Enable batch mode (required)
    batch_mode=True,
    # Disable pre-fetching (prevents memory overload)
    prefetch_pat_batches=False,  # CRITICAL for large cohorts
    # Enable strip_list for recovery
    strip_list=True,
    # Database backend (better than file storage for large data)
    storage_backend="database",
)
```

### Sampled Processing for Testing

```python
# Process only first N patients for testing
config = config_class(
    sample_treatment_docs=10,  # Only process first 10 patients
    proj_name="test_run",
)

pat2vec_obj = main(config_obj=config)
print(f"Processing {len(pat2vec_obj.all_patient_list)} patients (sampled)")
```

### Monitoring Memory Usage

```python
import psutil


def log_memory_usage():
    process = psutil.Process()
    mem_info = process.memory_info()
    print(f"Memory usage: {mem_info.rss / 1024 / 1024:.1f} MB")


# Monitor during processing
log_memory_usage()

for i in range(len(pat2vec_obj.all_patient_list)):
    pat2vec_obj.pat_maker(i)

    if (i + 1) % 50 == 0:
        log_memory_usage()
```

---

## Part 6: Recovery and Error Handling

### Resuming Interrupted Processing

```python
# First run - processes some patients but gets interrupted
pat2vec_obj = main(config_obj=config)
for i in range(len(pat2vec_obj.all_patient_list)):
    pat2vec_obj.pat_maker(i)  # Interrupted at patient 147

# Second run - skip already processed patients
config.strip_list = True  # CRITICAL for recovery
pat2vec_obj = main(config_obj=config)

for i in range(len(pat2vec_obj.all_patient_list)):
    try:
        pat2vec_obj.pat_maker(i)  # Skips 0-147, processes 148+
    except Exception as e:
        print(f"Error at patient {i}: {e}")
```

### Manually Clearing Patient Data

```python
from pat2vec import remove_file_from_paths

# If a patient causes repeated errors, remove and retry
patient_to_retry = "PAT007"
remove_file_from_paths(patient_to_retry)

print("Removed patient data. Will be reprocessed on next run.")
```

---

## Part 7: Parallel Processing (Advanced)

### Using Python Multiprocessing

```python
from multiprocessing import Pool
import os


def process_patient(i):
    """Process single patient - works with multiprocess"""
    try:
        pat2vec_obj.pat_maker(i)
        return i, "success"
    except Exception as e:
        return i, f"error: {e}"


# Configure for parallel processing
pat2vec_obj = main(config_obj=config)

# Process patients in parallel (adjust 'processes' based on CPU cores)
with Pool(processes=4) as pool:
    results = pool.map(process_patient, range(len(pat2vec_obj.all_patient_list)))

success_count = sum(1 for r in results if "success" in r[1])
error_count = sum(1 for r in results if "error" in r[1])

print(f"Results: {success_count} success, {error_count} errors")
```

### Distributed Processing (Cluster)

For very large cohorts (10000+ patients), distribute across cluster nodes:

```python
# Node 1: Process patients 0-999
node_patients = pat2vec_obj.all_patient_list[0:1000]

for i, patient_id in enumerate(node_patients):
    # Get index from patient list
    idx = pat2vec_obj.all_patient_list.index(patient_id)
    pat2vec_obj.pat_maker(idx)

# Node 2: Process patients 1000-1999
node_patients = pat2vec_obj.all_patient_list[1000:2000]
# ... same processing pattern ...
```

---

## Troubleshooting

### Issue 1: "Out of Memory" Error

**Solution**: Use merged batches + reduce batch size
```python
config.prefetch_pat_batches = False
config.sample_treatment_docs = 500  # Process in chunks
```

### Issue 2: Processing Stalls

**Solutions**:
1. Check network connectivity to Elasticsearch
2. Verify database connections haven't timed out
3. Increase verbosity (`verbosity=9`) for debugging

### Issue 3: Duplicate Files

**Solution**: Set `overwrite_stored_pat_observations=True` in the config, or remove the patient's batch files first
```python
import os

patient_id = "PAT001"
for batch_dir in (
    config.pre_bloods_batch_path,
    config.pre_drugs_batch_path,
):
    batch_file = os.path.join(batch_dir, f"{patient_id}.csv")
    if os.path.exists(batch_file):
        os.remove(batch_file)
```

---

## Next Steps

After mastering batch processing:

- **Tutorial 4**: Longitudinal Data Construction
- [pat2vec README](https://github.com/SamoraHunter/pat2vec/blob/main/README.md) - Overview, examples and API reference

### Key Commands Reference

```python
# Standard batches (one patient at a time)
pat2vec_obj.pat_maker(i)

# Merged batches (all patients in a single search)
from pat2vec import get_merged_pat_batch_bloods

merged_bloods_df = get_merged_pat_batch_bloods(
    client_idcode_list=pat2vec_obj.all_patient_list,
    search_term="",
    config_obj=config,
    cohort_searcher_with_terms_and_search=(
        pat2vec_obj.cohort_searcher_with_terms_and_search
    ),
)

# Database-backed aggregation
feature_df = get_all_features(config)

# Recovery mode
config.strip_list = True  # Skip already processed patients
```
