# Pat2vec Troubleshooting Guide

This guide covers common errors encountered when using pat2vec, including root cause analysis and solutions. pat2vec uses a structured error handling system with custom exception types to provide meaningful error messages with context.

## Error Categories

pat2vec defines the following error categories:

- **CONFIG** - Configuration validation failures
- **VALIDATION** - Input data validation errors
- **ELASTICSEARCH** - Elasticsearch operations failures
- **DATABASE** - Database connection/query failures
- **DATA_NOT_AVAILABLE** - Requested data not found in sources
- **EXTERNAL_SERVICE** - Third-party service call failures
- **TIMEOUT** - Operations exceeding time limits

---

## PAT2VECCUSTOMERROR

The base exception class for all pat2vec custom errors. Provides structured error handling with support for error codes, context information, and documentation URLs.

### Common Causes

1. Generic error wrapping when no specific exception type matches
2. Custom error creation without proper context
3. Missing error code definitions in derived classes

### How to Diagnose

Check the error message format which includes:
- Error code (e.g., `PAT2VEC_PAT2VECCUSTOMERROR_ERROR`)
- Original message
- Context fields (patient_id, batch_type, stage)
- Documentation URL if provided

```python
try:
    # Your pat2vec operation
    process_patients(config)
except PAT2VECCUSTOMERROR as e:
    print(e.error_code)  # e.g., "PAT2VEC_CONFIG_VALIDATION_ERROR"
    print(e.message)  # Human-readable message
    print(e.context)  # Additional context dict
```

### Solution

Use the specific exception types instead of the base class when possible. The base class should only be used for unknown error scenarios.

---

## ConfigValidationError

Raised when configuration validation fails during pipeline initialization or runtime parameter checks.

### Common Causes

1. **Invalid time window configuration** - Conflicting `testing` and `remote_dump` flags
2. **Missing required dataframes** - When `individual_patient_window=True` but no dataframe provided
3. **Incompatible settings** - e.g., `prefetch_pat_batches` with `individual_patient_window`
4. **Invalid path configurations** - Malformed paths or missing files

### How to Diagnose

1. Check the error message for specific field names in context
2. Review the stack trace for validation failures in `validate_config()`
3. Examine the config schema documentation for valid parameter combinations

Error format:
```
[PAT2VEC_CONFIG_VALIDATION_ERROR] <message> | Context: config_field: <field_name>, ...
```

### Solution Examples

**Invalid configuration (testing + remote_dump):**

```python
# ❌ WRONG - These are incompatible
config = ConfigSchema(operational={"testing": True}, remote_dump=True)

# ✅ CORRECT - Only enable one at a time
config = ConfigSchema(
    operational={"testing": False},  # Disable testing for production
    remote_dump=True,
)
```

**Missing patient window dataframe:**

```python
# ❌ WRONG - IPW requires dataframe
from pat2vec.util.config_schema import PatientConfig

patient_config = PatientConfig(individual_patient_window=True)

# ✅ CORRECT - Provide the required dataframe
import pandas as pd

df = pd.DataFrame(
    {
        "patient_id": ["P001", "P002"],
        "start_date": [datetime(2023, 1, 1), datetime(2023, 6, 1)],
    }
)

patient_config = PatientConfig(
    individual_patient_window=True, individual_patient_window_df=df
)
```

**Incompatible prefetch_batches with IPW:**

```python
# ❌ WRONG - Cannot use both
config = ConfigSchema(
    processing={"prefetch_pat_batches": True},
    patient_config={
        "individual_patient_window": True,
        "individual_patient_window_df": df,
    },
)

# ✅ CORRECT - Choose one approach
config = ConfigSchema(
    processing={"prefetch_pat_batches": False},  # Disable prefetch for IPW
    patient_config={
        "individual_patient_window": True,
        "individual_patient_window_df": df,
    },
)
```

---

## DataNotAvailableError

Raised when requested data cannot be found in Elasticsearch or other data sources.

### Common Causes

1. **Patient ID doesn't exist** - Requested patient not found in Elasticsearch index
2. **Date range outside available data** - Query requests data beyond retention period
3. **Index not configured** - Requested data type (e.g., "bloods") has no Elasticsearch mapping
4. **Data source connection issues** - Cannot reach the data source

### How to Diagnose

1. Check `patient_id` in error context
2. Verify `data_source` matches configured indices
3. Confirm date ranges align with available data
4. Test Elasticsearch connectivity independently

Error format:
```
[PAT2VEC_DATA_NOT_AVAILABLE_ERROR] <message> | Context: patient_id: <id>, data_source: <source>, index_name: <index>
```

### Solution Examples

**Index or patient not found:**

```python
# ❌ WRONG - Inspecting fields of an index that does not exist
from pat2vec.pat2vec_search.cogstack_search_methods import CogStack
from pat2vec.util.error_handling import DataNotAvailableError

cs = CogStack(hosts=hosts, api_key=api_key, api=True)
try:
    fields = cs.get_index_fields("patients_data_2024")
except DataNotAvailableError as e:
    print(f"Index '{e.context.get('index_name')}' is not available")
    for tip in e.context.get("solutions", []):
        print(f"  - {tip}")

# ✅ CORRECT - Verify the patient exists first, against a configured index
from pat2vec.util.elasticsearch_methods import check_patients_existence

existing = check_patients_existence(
    ["PAT_999"], index_name="epr_documents", config_obj=config_obj
)
if existing:
    ...
else:
    print("Patient PAT_999 not found, skipping...")
```

**Date range exceeds available data:**

```python
# ❌ WRONG - Expecting rows from a window with no data
df = search_bloods_data(
    client_id_codes=["P001"],
    start_year=1990,  # Before the configured global start date
    end_year=1991,
    config_obj=config_obj,
)
# Returns an empty DataFrame - no exception is raised

# ✅ CORRECT - Constrain the window to the configured global boundaries
from datetime import datetime

from pat2vec.util.config_schema import ConfigSchema

config = ConfigSchema(
    proj_name="my_project",
    time_windows={"start_date": datetime(2020, 1, 1), "years": 5},
)
df = search_bloods_data(
    client_id_codes=["P001"],
    start_year=2020,
    end_year=2025,
    config_obj=config,
)
```

---

## ElasticsearchError

Raised when Elasticsearch operations fail (queries, indexing, connection issues).

### Common Causes

1. **Connection refused** - Elasticsearch cluster unreachable
2. **Index not found** - Requested index doesn't exist
3. **Authentication failed** - Invalid credentials or expired tokens
4. **Query syntax errors** - Malformed Elasticsearch queries
5. **Rate limiting** - Too many requests, request rejected

### How to Diagnose

1. Check `patient_id` in context for batch operations
2. Inspect query in error message (truncated to 500 chars)
3. Verify cluster health and connectivity
4. Check Elasticsearch logs for detailed error messages

Error format:
```
[PAT2VEC_ELASTICSEARCH_ERROR] <message> | Context: patient_id: <id>, query: <query>
```

### Solution Examples

**Connection issues:**

```python
# ✅ CORRECT - Verify connection before operations
from pat2vec.pat2vec_search.cogstack_search_methods import CogStack
from pat2vec.util.error_handling import ElasticsearchError

# CogStack methods wrap transport failures (connection refused, auth
# errors) as ElasticsearchError, unlike raw elasticsearch-py calls
cs = CogStack(hosts=hosts, api_key=api_key, api=True)
try:
    available = cs.get_available_indices()
except ElasticsearchError as e:
    print(f"Connection failed: {e.message}")
    print("Hint: Check Elasticsearch credentials (credentials.py) and cluster status")
```

**Testing connection independently:**

```bash
# Test Elasticsearch connectivity from command line
curl -X GET "localhost:9200/_cluster/health?pretty" \
  -u username:password

# List all indices
curl -X GET "localhost:9200/_cat/indices?v" \
  -u username:password

# Check index exists
curl -X HEAD "localhost:9200/epr_documents?pretty" \
  -u username:password
```

**Handling index not found:**

```python
# ❌ WRONG - Raw client calls bypass pat2vec error wrapping and credentials;
# failures surface as raw elasticsearch exceptions

# ✅ CORRECT - Use CogStack methods and check the configured patterns
from pat2vec.pat2vec_search.cogstack_search_methods import CogStack
from pat2vec.util.elasticsearch_index_config import get_all_index_configs
from pat2vec.util.error_handling import DataNotAvailableError

cs = CogStack(hosts=hosts, api_key=api_key, api=True)

try:
    fields = cs.get_index_fields("patients_data_2024")
except DataNotAvailableError as e:
    print(f"Index '{e.context.get('index_name')}' not found")

configured_patterns = {cfg.index_pattern for cfg in get_all_index_configs().values()}
print(f"Configured index patterns: {sorted(configured_patterns)}")
# e.g. pims_apps*, observations, basic_observations, epr_documents, order
```

---

## DatabaseError

Raised when database operations fail (connection, queries, transactions).

### Common Causes

1. **Connection refused** - Database server unreachable
2. **Authentication failed** - Invalid credentials
3. **Table not found** - Requested table doesn't exist
4. **Query syntax errors** - SQL syntax issues
5. **Timeout** - Query taking too long

### How to Diagnose

1. Check `patient_id` in context for patient-specific operations
2. Look at `table` field to identify which table failed
3. Review database connection string and credentials
4. Examine database server logs

Error format:
```
[PAT2VEC_DATABASE_ERROR] <message> | Context: patient_id: <id>, table: <table_name>
```

### Solution Examples

**Connection timeout:**

```python
# ✅ CORRECT - Handle with exponential backoff retry
import time
from pat2vec.util.error_handling import DatabaseError, retry_with_exponential_backoff


@retry_with_exponential_backoff(max_retries=3, base_delay=1.0)
def connect_with_retry():
    try:
        return create_database_connection(config.db_config)
    except Exception as e:
        raise DatabaseError(
            "Database connection failed", table="patients", patient_id=None
        )


try:
    conn = connect_with_retry()
except DatabaseError as e:
    print(f"Connection failed after retries: {e.message}")
    print(f"Hint: Check database server status and network connectivity")
```

**Table not found:**

```python
# ✅ CORRECT - get_df_from_db checks table existence for you (works on
# SQLite and PostgreSQL) and logs a warning instead of crashing
from pat2vec.util.helper_functions import get_df_from_db

df = get_df_from_db(
    config_obj=config_obj,
    schema="features",
    table="features",
    warn_on_missing=True,
)
# Returns an empty DataFrame if the table does not exist

if df.empty:
    raise DatabaseError(
        "Table 'features.features' does not exist - run the pipeline first",
        patient_id=None,
        table="features",
    )
```

---

## ExternalServiceError

Raised when third-party service calls fail (API endpoints, external systems).

### Common Causes

1. **Rate limiting** - Too many requests to the external service
2. **Authentication expired** - API token or key invalid/expired
3. **Service unavailable** - External service temporarily down
4. **Invalid request parameters** - Bad request body or headers

### How to Diagnose

1. Check `patient_id` in context for patient-specific services
2. Look at `service` field (e.g., "elasticsearch", "medcat", "sftp")
3. Review HTTP status code in error message
4. Check service-specific error messages or logs

Error format:
```
[PAT2VEC_EXTERNAL_SERVICE_ERROR] <message> | Context: patient_id: <id>, service: <service_name>
```

### Solution Examples

**API rate limiting with exponential backoff:**

```python
# ✅ CORRECT - Use retry_with_exponential_backoff decorator
from pat2vec.util.error_handling import (
    ExternalServiceError,
    retry_with_exponential_backoff,
)


@retry_with_exponential_backoff(
    max_retries=5,
    base_delay=2.0,
    max_delay=60.0,
    jitter=True,
    retryable_exceptions=(ExternalServiceError,),
)
def call_external_api(endpoint, params):
    """Wrapper for external service calls with automatic retries."""
    try:
        response = make_api_call(endpoint, params)

        if response.status_code == 429:  # Too many requests
            raise ExternalServiceError(
                "Rate limit exceeded",
                patient_id=params.get("patient_id"),
                service="external_api",
            )

        return response.json()

    except Exception as e:
        raise ExternalServiceError(
            str(e), patient_id=params.get("patient_id"), service="external_api"
        )


# Usage
try:
    data = call_external_api("/patients", {"id": "P001"})
except ExternalServiceError as e:
    print(f"External API error after retries: {e.message}")
```

**Authentication expired:**

```python
# ✅ CORRECT - Check authentication before making calls
from pat2vec.util.error_handling import ExternalServiceError


def validate_credentials():
    """Validate credentials before making authenticated requests."""
    try:
        # Test connection with current credentials
        result = sftp_client.listdir(".")
        return True
    except Exception as e:
        if "Authentication" in str(e) or "Invalid credentials" in str(e):
            raise ExternalServiceError(
                "SFTP authentication failed. Credentials may be expired.",
                patient_id=None,
                service="sftp",
            )
        raise


# Use it before SFTP operations
try:
    validate_credentials()
    sftp_client.put(local_path, remote_path)
except ExternalServiceError as e:
    print(f"Authentication error: {e.message}")
    print("Hint: Update credentials.py with valid credentials")
```

---

## Pat2VecTimeoutError

Raised when operations exceed their time limits. Import it as `Pat2VecTimeoutError` — the bare built-in `TimeoutError` is a different (unrelated) exception.

### Common Causes

1. **Slow Elasticsearch queries** - Complex queries on large datasets
2. **Network latency** - Slow connections to remote services
3. **Large batch processing** - Too many patients per batch
4. **Resource constraints** - Insufficient CPU/memory

### How to Diagnose

1. Check `operation` field in context (e.g., "patient_search", "data_extraction")
2. Look at `timeout_seconds` to see what limit was exceeded
3. Review operation complexity and data volume
4. Monitor system resources during execution

Error format:
```
[PAT2VEC_TIMEOUT_ERROR] <message> | Context: patient_id: <id>, operation: <op_name>, timeout_seconds: <seconds>
```

### Solution Examples

**Query timeout with circuit breaker:**

```python
# ✅ CORRECT - Use CircuitBreaker for resilient operations
from pat2vec.util.error_handling import (
    Pat2VecTimeoutError,
    ExternalServiceError,
    CircuitBreaker,
)

cb = CircuitBreaker(failure_threshold=3, recovery_timeout=30.0, half_open_max_calls=2)


@cb
def patient_search_with_timeout(patient_id, search_params):
    """Search with timeout and circuit breaker protection."""
    try:
        results = execute_query_with_timeout(
            query=search_params["query"],
            timeout_seconds=30.0,  # Per-operation timeout
        )

        if results is None:  # Timed out
            raise Pat2VecTimeoutError(
                "Query execution exceeded time limit",
                patient_id=patient_id,
                operation="patient_search",
                timeout_seconds=30.0,
            )

        return results

    except Pat2VecTimeoutError:
        cb.record_failure()
        raise


# Usage
try:
    results = patient_search_with_timeout("P001", search_params)
except (Pat2VecTimeoutError, ExternalServiceError) as e:
    print(f"Operation failed: {e.message}")

    if cb.state == "OPEN":
        print("Circuit breaker OPEN - waiting for recovery timeout")
        print(f"Hint: Consider increasing timeout_seconds or reducing query complexity")
```

**Tuning retry settings and handling timeouts:**

```python
# ✅ CORRECT - Tune pat2vec's real retry settings and handle Pat2VecTimeoutError
from pat2vec.util.config_schema import ConfigSchema
from pat2vec.util.error_handling import Pat2VecTimeoutError

# Elasticsearch retry policy for transient failures
config = ConfigSchema(
    proj_name="my_project",
    elasticsearch={"retry": {"max_retries": 5, "base_delay": 2.0, "max_delay": 120.0}},
)

try:
    result = extract_patient_data(patient_list, timeout_seconds=300)
except Pat2VecTimeoutError as e:
    print(f"Extraction timed out after {e.context['timeout_seconds']}s")
    print("Solutions:")
    print("  1. Increase timeout_seconds for the operation")
    print(f"  2. Reduce batch size: process {len(patient_list) // 2} patients at a time")
    print("  3. Narrow the date range to reduce data volume")
    raise
```

**Using multiprocessing for parallel processing:**

```python
# ✅ CORRECT - Process batches in parallel instead of increasing timeouts
import multiprocessing as mp

from pat2vec.util.error_handling import Pat2VecTimeoutError
from pat2vec.pat2vec_pat_list.get_patient_treatment_list import get_all_patients_list


def process_patient_batch(patient_ids):
    """Process a single batch with reasonable timeout."""
    results = []
    try:
        for pid in patient_ids:
            # Each extraction has its own 30s timeout
            data = extract_patient_data(pid, timeout_seconds=30)
            results.append(data)
    except Pat2VecTimeoutError:
        print(
            f"Batch {patient_ids} partially processed: {len(results)}/{len(patient_ids)} succeeded"
        )
    return results


# Split large cohort into batches
all_patients = get_all_patients_list(config_obj)
batch_size = 10
batches = [
    all_patients[i : i + batch_size] for i in range(0, len(all_patients), batch_size)
]

# Process in parallel with multiprocessing pool
pool = mp.Pool(processes=4)
results_list = pool.map(process_patient_batch, batches)
pool.close()
pool.join()

# Combine results
all_results = [item for batch in results_list for item in batch]
```

---

## Debugging Best Practices

### 1. Enable Verbose Logging

```python
from pat2vec.util.config_schema import ConfigSchema

config = ConfigSchema(
    proj_name="my_project",
    operational={"verbosity": 5, "testing": False},  # default verbosity is 3
)
```

### 2. Catch Specific Exceptions

```python
from pat2vec.util.error_handling import (
    PAT2VECCUSTOMERROR,
    ConfigValidationError,
    DataNotAvailableError,
    ElasticsearchError,
)

try:
    process_patients(config)
except ConfigValidationError as e:
    print(f"Configuration error: {e.message}")
    print(f"Field: {e.context.get('config_field')}")
except DataNotAvailableError as e:
    print(f"Data unavailable for patient: {e.context.get('patient_id')}")
    print(f"Source: {e.context.get('data_source')}")
except ElasticsearchError as e:
    print(f"Elasticsearch error: {e.message}")
    print(f"Query (truncated): {e.context.get('query', 'N/A')[:200]}...")
except PAT2VECCUSTOMERROR as e:
    print(f"General pat2vec error: {e.message}")
    print(f"Code: {e.error_code}")
```

### 3. Use FailedPatientsLogger

The library provides a `FailedPatientsLogger` for tracking processing failures:

```python
from pat2vec.util.error_handling import (
    PAT2VECCUSTOMERROR,
    FailedPatientsLogger,
    _pat2vec_error_context,
)

logger = FailedPatientsLogger(output_path="failed_patients.csv")


def process_patient_batch(patient_list):
    for patient_id in patient_list:
        try:
            with _pat2vec_error_context(
                patient_id=patient_id,
                batch_type="cohort_extract",
                stage="data_extraction",
                logger_instance=logger,
            ):
                extract_patient_data(patient_id)

        except PAT2VECCUSTOMERROR:
            # Already logged by context manager, continue with next patient
            pass

    # Export failures to CSV for analysis
    csv_path = logger.export_to_csv()
    print(f"Failed patients exported to: {csv_path}")
```

### 4. Check Failed Patients CSV

After a batch run, review `failed_patients.csv` (or your custom output path):

```bash
# View failed patient records
cat failed_patients.csv

# Count failures by error type
awk -F',' 'NR>1 {print $4}' failed_patients.csv | sort | uniq -c
```

### 5. Use Retry Decorators

Wrap potentially flaky operations with automatic retry:

```python
from pat2vec.util.error_handling import (
    retry_with_exponential_backoff,
    ExternalServiceError,
    Pat2VecTimeoutError,
)


@retry_with_exponential_backoff(
    max_retries=3,
    base_delay=2.0,
    jitter=True,
    retryable_exceptions=(ExternalServiceError, Pat2VecTimeoutError),
)
def reliable_es_query(index, query):
    """Elasticsearch query with automatic retries."""
    return es.search(index=index, body=query)


# Will automatically retry if ES temporarily unavailable
results = reliable_es_query("epr_documents", search_body)
```

### 6. Implement Circuit Breakers

Protect against cascading failures:

```python
from pat2vec.util.error_handling import CircuitBreaker, ExternalServiceError

cb = CircuitBreaker(failure_threshold=3, recovery_timeout=30)


@cb
def call_medcat_service(text):
    """MedCAT service with circuit breaker."""
    return medcat.annotate(text)


try:
    annotations = call_medcat_service(patient_text)
except ExternalServiceError as e:
    if cb.state == "OPEN":
        print("Circuit breaker OPEN due to repeated failures")
        print("Waiting for recovery timeout before retrying...")
```

---

## Common Scenarios

### Scenario 1: Pipeline Stalls During Data Extraction

**Symptoms:** Processing stops without clear error message

**Possible causes and solutions:**

```python
# Check if timeouts are the issue
from pat2vec.util.error_handling import Pat2VecTimeoutError

try:
    extracted_data = extract_patient_features(config_obj)
except Pat2VecTimeoutError as e:
    print(f"Timeout while extracting data for patient {e.context.get('patient_id')}")
    # Solution 1: Narrow the configured time window (config.time_windows)
    # Solution 2: Process fewer patients per batch by chunking the patient list
    # Solution 3: Raise the retry budget (config.elasticsearch.retry.max_retries)

# Check failed patients log
from pat2vec.util.error_handling import FailedPatientsLogger

logger = FailedPatientsLogger("failed_patients.csv")
if logger.records:
    print(f"Found {len(logger.records)} failures in last run")
```

### Scenario 2: ConfigValidationError on Pipeline Start

**Symptoms:** Error at initialization before any processing

```python
try:
    config = validate_config(config_dict)
except Exception as e:
    error_str = str(e).lower()

    if "testing" in error_str and "remote_dump" in error_str:
        print("ERROR: testing and remote_dump cannot be True simultaneously")
        # Fix: Set one to False

    elif "individual_patient_window" in error_str and "df" in error_str:
        print("ERROR: individual_patient_window requires a dataframe")
        # Fix: Provide individual_patient_window_df

    elif "prefetch" in error_str and "ipw" in error_str:
        print("ERROR: prefetch_pat_batches incompatible with IPW")
        # Fix: Disable prefetch_pat_batches for IPW mode
```

### Scenario 3: Intermittent Elasticsearch Errors

**Symptoms:** Random failures during bulk processing

```python
# Use retry with exponential backoff
from pat2vec.util.error_handling import (
    ElasticsearchError,
    retry_with_exponential_backoff,
)


@retry_with_exponential_backoff(
    max_retries=5,
    base_delay=3.0,
    jitter=True,
    retryable_exceptions=(ElasticsearchError,),
)
def robust_es_search(index, query):
    """Search with automatic recovery from transient failures."""
    try:
        return es.search(index=index, body=query)
    except Exception as e:
        raise ElasticsearchError(str(e), patient_id=None, query=query)


# Also consider CircuitBreaker for persistent issues
from pat2vec.util.error_handling import CircuitBreaker

es_cb = CircuitBreaker(failure_threshold=5, recovery_timeout=60)


@es_cb
def es_with_circuit_breaker(query):
    return robust_es_search("epr_documents", query)
```

---

## Getting Help

If you encounter an error not covered in this guide:

1. **Check the error message carefully** - All pat2vec errors include structured context
2. **Review failed_patients.csv** - Contains detailed failure information for batch runs
3. **Enable verbose logging** - Set `operational.verbosity=5` in config for maximum detail
4. **Search existing issues** - Check GitHub Issues for similar problems
5. **Create a minimal reproducible example** - Isolate the error in a small script

### Error Message Analysis Template

When reporting an issue, include:

```markdown
## Error Details

**Error Type:** [e.g., ConfigValidationError, ElasticsearchError]

**Full Error Message:**
```
[ error_code ] <message> | Context: ...
```

**Error Code:** `<error_code from error.error_code>`

## Context Information

- **Patient ID:** `<patient_id if available>`
- **Operation:** `<operation being performed>`
- **Stage:** `<stage of pipeline where it failed>`
- **Timestamp:** When the error occurred

## Configuration

```python
# Include your config_dict
config_dict = {
    "proj_name": "...",
    # ... your configuration
}
```

## Steps to Reproduce

1.
2.
3.

## Expected Behavior vs Actual Behavior

...
```
