# Orchestration Examples

This directory contains examples for integrating pat2vec with external workflow orchestration tools.

## Available Examples

### Apache Airflow
- **airflow_dag_example.py**: Complete DAG template showing:
  - Batch processing with parallel execution
  - Patient list management from database
  - Resumption support (skips already processed patients)
  - Email notifications on completion/failure
  - XCom-based result passing

### Prefect (coming soon)
-prefect_flow_example.py: Task flow showing
- Parallel task mapping
- Context-aware error handling
- Result aggregation

## Using with pat2vec.orchestration Module

```python
from pat2vec.orchestration import run_pat2vec, run_batch, export_result_json

# Single batch (all patients or subset)
result = run_pat2vec(config_obj, patient_subset=["pat1", "pat2"])

# Multiple batches with aggregation
batches = [["pat1", "pat2"], ["pat3", "pat4"]]
result = run_batch(config_obj, patient_batches=batches)

# Export for external tool consumption
export_result_json(result, "/tmp/pat2vec_output.json")
```

## Integration Points

### From Airflow/Prefect to pat2vec:
1. Load/configure `config_class` object
2. Call `run_pat2vec()` or `run_batch()`
3. Export results via JSON (`export_result_json()`)
4. Use output path for next DAG tasks

### From pat2vec to external tools:
- Structured result dictionaries with keys:
  - `success`: Boolean completion status
  - `processed_count`: Number of patients processed
  - `error_count`: Number of failures
  - `stats`: Processing metrics (timing, throughput)
  - `output_path`: Where results were saved

## Best Practices

1. **Batch Size**: Start with 10-50 patients per batch, adjust based on memory/Timing
2. **Resumption**: Always filter already processed patients before starting
3. **Error Handling**: Check `result["success"]` and log errors for review
4. **Idempotency**: Use output path + patient ID combination to enable retries

## Scaling Guidance

| Cohort Size | Batch Size | Parallel Workers |
|------------|-----------:|-----------------:|
| < 100      | All        | 1                |
| 100-1k     | 50         | 2-4              |
| 1k-10k     | 100        | 4-8              |
| > 10k      | 200+       | 8+               |

Adjust based on your infrastructure's memory limits and Elasticsearch capacity.
