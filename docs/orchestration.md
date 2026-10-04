# Orchestration Integration

pat2vec supports external workflow orchestration through its `pat2vec.orchestration` module.

## Architecture Overview

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│   Orchestrator  │────▶│ pat2vec Module   │────▶│  EHR Data       │
│ (Airflow/       │     │   orchestration  │     │  Elasticsearch  │
│  Prefect)       │←────│   wrapper        │←────│                 │
└─────────────────┘     └──────────────────┘     └─────────────────┘
```

## Quick Start

```python
from pat2vec.orchestration import run_pat2vec, export_result_json

# Basic single-batch execution
result = run_pat2vec(config_obj)
print(f"Processed: {result['processed_count']} patients")

# Export for downstream tasks
export_result_json(result, "/tmp/result.json")
```

## Structured Output

The `run_pat2vec()` function returns:

```python
{
    "success": True,
    "processed_count": 50,
    "error_count": 0,
    "stats": {"total_patients": 50, "patients_processed": 50},
    "output_path": "/path/to/output",
    "patient_ids": ["pat1", "pat2", ...],
}
```

## Batch Processing

For large cohorts, split into batches:

```python
from pat2vec.orchestration import run_batch

batches = [["pat1", "pat2", "pat3"], ["pat4", "pat5", "pat6"]]

result = run_batch(config_obj=config, patient_batches=batches)
print(f"Total processed: {result['total_processed']}")
```

## Airflow Integration

See `notebooks/orchestration/airflow_dag_example.py` for a complete example.

### Basic Pattern:

```python
from pat2vec.orchestration import run_pat2vec, export_result_json


@task
def process_cohort(patient_ids: list[str], config: dict):
    result = run_pat2vec(config_obj=config, patient_subset=patient_ids)
    export_result_json(result, "/tmp/pat2vec_output.json")
    return result["processed_count"]
```

### Resumption Pattern:

```python
# Load previously processed patients
processed_df = pd.read_csv("/tmp/processed_patients.csv")
previously_processed = set(processed_df["patient_id"])

# Filter new cohort
new_cohort = [p for p in full_cohort if p not in previously_processed]

# Process only new patients
result = run_pat2vec(config, patient_subset=new_cohort)
```

## Prefect Integration

```python
from prefect import flow, task
from pat2vec.orchestration import run_pat2vec


@task
def process_batch(patient_ids: list[str], config: dict):
    return run_pat2vec(config_obj=config, patient_subset=patient_ids)


@flow
def orchestrate_extraction(cohort_file: str, batch_size: int = 100):
    patients = pd.read_csv(cohort_file)["patient_id"].tolist()

    batches = [
        patients[i : i + batch_size] for i in range(0, len(patients), batch_size)
    ]

    results = process_batch.map(patient_ids=batches, config=[config] * len(batches))
    return sum(r["processed_count"] for r in results)
```

## Best Practices

1. **Batch Size**: Start with 10-50 patients per batch
2. **Resumption**: Always filter previously processed patients
3. **Error Handling**: Check `result["success"]` before proceeding
4. **Idempotency**: Use deterministic output paths based on patient ID + config hash

## Scaling Guidelines

| Cohort Size | Batch Size | Suggestion              |
|-------------|------------|-------------------------|
| < 100       | All        | Single batch            |
| 100-1k      | 50         | Parallel: 2-4 workers   |
| 1k-10k      | 100        | Parallel: 4-8 workers   |
| > 10k       | 200+       | Parallel: 8+ workers    |

## API Reference

### `run_pat2vec(config_obj, patient_subset=None)`

Execute pat2vec extraction with structured output.

**Args:**
- `config_obj`: Configuration object (config_class instance or dict-like)
- `patient_subset`: Optional list of patient IDs to process

**Returns:**
```python
dict with keys:
  - success (bool): Full execution status
  - processed_count (int): Successfully processed patients
  - error_count (int): Failed patients
  - stats (dict): Processing metrics
  - output_path (str | None): Output directory path
  - patient_ids (list): IDs of processed patients
```

### `run_batch(config_obj, patient_batches)`

Process multiple batches with aggregation.

**Args:**
- `config_obj`: Configuration object
- `patient_batches`: List of patient ID lists

**Returns:**
```python
dict with keys:
  - success (bool): All batches completed successfully
  - total_processed (int): Sum across all batches
  - total_errors (int): Sum across all batches
  - batch_results (list): Individual result for each batch
```

### `export_result_json(result, output_path)`

Export orchestration result to JSON.

**Args:**
- `result`: Dictionary from `run_pat2vec()` or `run_batch()`
- `output_path`: Path to output JSON file

### `load_result_json(output_path)`

Load previously exported orchestration result.

**Args:**
- `output_path`: Path to JSON file created by `export_result_json()`

**Returns:**
```python
dict with orchestration results
```
