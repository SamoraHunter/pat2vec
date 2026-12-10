import os
import time
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd

try:
    from .credentials import api_key, host_name, password, port, scheme, username
except ImportError:
    from .credentials import host_name, password, port, scheme, username

    api_key = None

import logging

from elasticsearch import Elasticsearch, helpers
from elasticsearch.helpers import BulkIndexError
from tqdm import tqdm

from .dummy_data_generation.generator_helpers import (
    TEST_CLUSTER_PREFIX,
    is_safe_host,
)

logger = logging.getLogger(__name__)


def ingest_data_to_elasticsearch(
    temp_df: pd.DataFrame,
    index_name: str,
    index_mapping: dict[str, Any] | None = None,
    replace_index: bool = False,
    es_client: Elasticsearch | None = None,
) -> dict[str, int]:
    """Ingests data from a DataFrame into Elasticsearch with error handling.

    Args:
    ----
        temp_df: The DataFrame containing the data to be ingested.
        index_name: Name of the Elasticsearch index.
        index_mapping: Optional mapping for the index.
        replace_index: Whether to replace the index if it exists.
        es_client: Optional Elasticsearch client instance.

    Returns:
    -------
        A summary containing the number of successful and failed operations.

    Raises:
    ------
        ConnectionError: If the Elasticsearch server is not reachable.

    """
    # Set default index mapping if none is provided
    index_mapping = index_mapping or {  # type: ignore
        "settings": {
            "number_of_shards": 1,
            "number_of_replicas": 0,
            "index.mapping.ignore_malformed": True,
            "index.mapping.total_fields.limit": 100000,
        },
    }

    es = es_client

    if es is None:
        # Safeguard: Block ingestion to non-local/test hosts using shared helper
        if not is_safe_host(host_name):
            msg = f"Safety Block: Ingestion to '{host_name}' denied. Only local/test clusters allowed."
            raise ConnectionError(
                msg,
            )

        # Safeguard: Block ingestion with non-test users
        safe_users = ["elastic", "test_user"]
        if not api_key and username not in safe_users:
            msg = f"Safety Block: Ingestion with user '{username}' denied. Only test users {safe_users} allowed."
            raise ConnectionError(
                msg,
            )

        # Initialize Elasticsearch client
        # Clear proxy environment variables to prevent requests from going through
        # corporate proxies when connecting to local Elasticsearch (common in dev environments)
        logger.info(
            f"Initializing ES client: host={host_name}, port={port}, scheme={scheme}",
        )
        original_http_proxy = os.environ.pop("http_proxy", None)
        original_https_proxy = os.environ.pop("https_proxy", None)
        try:
            if api_key:
                es = Elasticsearch(
                    [{"host": host_name, "port": int(port), "scheme": scheme}],
                    api_key=api_key,
                    request_timeout=60,
                )
            else:
                es = Elasticsearch(
                    [{"host": host_name, "port": int(port), "scheme": scheme}],
                    basic_auth=(username, password),
                    request_timeout=60,
                )
        finally:
            # Restore proxy environment variables
            if original_http_proxy is not None:
                os.environ["http_proxy"] = original_http_proxy
            if original_https_proxy is not None:
                os.environ["https_proxy"] = original_https_proxy

        # Check connection with retry logic for transient failures
        max_retries = 5  # Up to 5 retries (1 minute total with 10s interval)
        retry_interval = 12.0  # Wait 12 seconds between retries (Elasticsearch can take time to fully start)

        es_ping_success = False
        for attempt in range(1, max_retries + 1):
            try:
                if es.ping():
                    es_ping_success = True
                    break
                if attempt < max_retries:
                    logger.warning(
                        f"Elasticsearch ping failed (attempt {attempt}/{max_retries}). "
                        f"Retrying in {retry_interval}s...",
                    )
                    time.sleep(retry_interval)
            except Exception as e:
                if attempt < max_retries:
                    logger.warning(
                        f"Elasticsearch connection error (attempt {attempt}/{max_retries}): {e}. "
                        f"Retrying in {retry_interval}s...",
                    )
                    time.sleep(retry_interval)
                else:
                    msg_0 = (
                        f"Elasticsearch connection failed after {max_retries} attempts. "
                        f"Please ensure the Elasticsearch service is running and accessible."
                    )
                    raise ConnectionError(
                        msg_0,
                    ) from e

        if not es_ping_success:
            msg = "Elasticsearch server not reachable."
            raise ConnectionError(msg)

        # Disable disk watermarks for local/test environments to prevent RED status on low disk
        # This is necessary because 91% disk usage (your current state) triggers a write block.
        safe_hosts = ["localhost", "127.0.0.1", "0.0.0.0", "elasticsearch", "es01"]
        if host_name in safe_hosts:
            es.cluster.put_settings(
                body={
                    "persistent": {
                        "cluster.routing.allocation.disk.threshold_enabled": False,
                    },
                },
            )

    # Replace index if requested
    if es.indices.exists(index=index_name) and replace_index:
        cluster_info = es.info()
        cluster_name = cluster_info.get("cluster_name", "")
        if not cluster_name.startswith(TEST_CLUSTER_PREFIX):
            msg = f"Refusing to delete index {index_name!r} on cluster {cluster_name!r}: not a pat2vec test container."
            raise RuntimeError(msg)
        response = es.indices.delete(index=index_name)
        logger.info(f"Index {index_name} deleted successfully.")
        logger.info(response)

    # Create the index if it does not exist
    if not es.indices.exists(index=index_name):
        try:
            es.indices.create(index=index_name, body=index_mapping)
            logger.info(f"Index {index_name} created successfully.")
        except Exception as e:
            logger.error(f"Error creating index: {e}")
            raise

    # Prepare documents for bulk indexing
    # Clean up DataFrame: replace NaN with None and drop metadata columns
    temp_df = temp_df.replace({np.nan: None})
    cols_to_drop = [c for c in ["_id", "_index", "_score"] if c in temp_df.columns]
    if cols_to_drop:
        temp_df = temp_df.drop(columns=cols_to_drop)

    docs = temp_df.to_dict(orient="records")
    actions = [
        {"_op_type": "index", "_index": index_name, "_source": doc} for doc in docs
    ]

    success_count = 0
    failed_docs = []
    problematic_fields = {}

    try:
        for ok, result in helpers.streaming_bulk(es, actions):
            if not ok:
                failed_docs.append(result)

                # Extract error details
                error_info = result.get("index", {}).get("error", {})
                doc_id = result.get("index", {}).get("_id", "N/A")
                field_name = (
                    error_info.get("reason", "").split("field [")[1].split("]")[0]
                    if "field [" in error_info.get("reason", "")
                    else "Unknown"
                )

                # Log problematic field
                if field_name not in problematic_fields:
                    problematic_fields[field_name] = []
                problematic_fields[field_name].append(
                    error_info.get("reason", "Unknown"),
                )

            else:
                success_count += 1

        logger.info(f"Successfully ingested {success_count} documents.")
        if failed_docs:
            logger.warning(f"Failed to ingest {len(failed_docs)} documents.")
        else:
            logger.info("No documents failed to ingest.")

        # Log details of failed documents
        if failed_docs:
            logger.warning("\nDetails of failed documents:")
            for fail in failed_docs:
                error_info = fail.get("index", {}).get("error", {})
                doc_id = fail.get("index", {}).get("_id", "N/A")
                logger.warning(f"Failed Document ID: {doc_id}")
                logger.warning(f"Error Type: {error_info.get('type', 'Unknown')}")
                logger.warning(f"Error Reason: {error_info.get('reason', 'Unknown')}")

            # Log problematic fields summary
            logger.warning("\nProblematic fields summary:")
            for field, issues in problematic_fields.items():
                logger.warning(f"Field: {field}")
                for issue in set(issues):
                    logger.warning(f"  - {issue}")

        return {"success": success_count, "failed": len(failed_docs)}

    except BulkIndexError as bulk_error:
        # Handle BulkIndexError and log detailed information
        logger.error(f"BulkIndexError: {bulk_error}")
        failed_docs = bulk_error.errors

        # Log failed documents
        logger.error("\nDetailed failure report:")
        for error in failed_docs:
            error_info = error.get("index", {}).get("error", {})
            doc_id = error.get("index", {}).get("_id", "N/A")
            logger.warning(f"Failed Document ID: {doc_id}")
            logger.warning(f"Error Type: {error_info.get('type', 'Unknown')}")
            logger.warning(f"Error Reason: {error_info.get('reason', 'Unknown')}")

        return {"success": success_count, "failed": len(failed_docs)}

    except Exception as e:
        logger.critical(f"Unexpected error during bulk ingestion: {e}")
        raise


# Example usage:
# ingest_data_to_elasticsearch(temp_df, "annotations_myeloma")


def handle_inconsistent_dtypes(df: pd.DataFrame) -> pd.DataFrame:
    """Handles inconsistent data types in a DataFrame's columns.

    Iterates through each column, determines the majority data type (datetime,
    string, int, or float), and casts the entire column to that type. This is
    useful for cleaning data before ingestion into systems with strict schemas
    like Elasticsearch.

    Args:
    ----
        df: The DataFrame to process.

    Returns:
    -------
        The DataFrame with columns cast to their majority data type.

    """
    for column in tqdm(df.columns, desc="Processing columns"):
        non_null_values = df[column].dropna()
        if non_null_values.empty:
            continue

        # Count types mutually exclusively to prevent integers being misidentified as datetimes
        is_dt = 0
        is_str = 0
        is_int = 0
        is_float = 0

        for val in non_null_values:
            if isinstance(val, (pd.Timestamp, datetime)):
                is_dt += 1
            elif isinstance(val, (int, np.integer)):
                is_int += 1
            elif isinstance(val, (float, np.floating)):
                is_float += 1
            elif isinstance(val, str):
                # Heuristic: only strings with date separators are likely intended as dates
                if any(sep in val for sep in ["-", "/", "."]):
                    try:
                        pd.to_datetime(val, errors="raise")
                        is_dt += 1
                        continue
                    except Exception:
                        pass
                is_str += 1

        total_valid = is_dt + is_str + is_int + is_float
        if total_valid == 0:
            logger.warning(f"No valid data types found in column '{column}'")
            continue

        dt_percent = is_dt / total_valid
        str_percent = is_str / total_valid
        int_percent = is_int / total_valid
        float_percent = is_float / total_valid

        majority_dtype = max(dt_percent, str_percent, int_percent, float_percent)
        if dt_percent > 0.5:
            logger.info(f"Casting column '{column}' to datetime...")
            df[column] = pd.to_datetime(df[column], errors="coerce")
        else:
            logger.info(f"Casting column '{column}' to majority datatype...")
            if majority_dtype == dt_percent:
                df[column] = pd.to_datetime(df[column], errors="coerce")
            elif majority_dtype == str_percent:
                df[column] = df[column].astype(str, errors="ignore")
            elif majority_dtype == int_percent:
                df[column] = df[column].astype(int, errors="ignore")
            elif majority_dtype == float_percent:
                df[column] = df[column].astype(float, errors="ignore")

    return df


def guess_datetime_columns(df: pd.DataFrame, threshold: float = 0.5) -> list[str]:
    """Guesses which columns in a DataFrame are datetime columns.

    It iterates through each column and attempts to parse its values as datetimes.
    If the percentage of parsable values exceeds a given threshold, the column
    is considered a datetime column.

    Args:
    ----
        df: The DataFrame to analyze.
        threshold: The minimum percentage of values in a column that must be
            parsable as datetime for it to be considered a datetime column.
            Defaults to 0.5.

    Returns:
    -------
        A list of column names that are likely to be datetime columns.

    """
    datetime_columns = []
    for column in tqdm(df.columns, desc="Processing Columns"):
        parse_count = 0
        total_count = 0
        for value in df[column]:
            total_count += 1
            # Skip parsing if the value is NaN
            if pd.isna(value):
                continue
            # Check if the value is a string, int, or float before attempting to parse as datetime
            if isinstance(value, str):
                try:
                    pd.to_datetime(value)
                    parse_count += 1
                except ValueError:
                    continue
        if parse_count / total_count >= threshold:
            datetime_columns.append(column)
    return datetime_columns


def get_guess_datetime_column(df: pd.DataFrame, threshold: float = 0.2) -> str | None:
    """Finds the single column most likely to be a datetime column.

    This function iterates through all columns and calculates the ratio of values
    that can be parsed as a datetime. It returns the name of the column with the
    highest ratio, provided that ratio is above the specified threshold.

    Args:
    ----
        df: The DataFrame to analyze.
        threshold: The minimum percentage of values that must be parsable as
            datetime for a column to be considered. Defaults to 0.2.

    Returns:
    -------
        The name of the column most likely to contain datetimes, or None if no
        column meets the threshold.

    """
    highest_ratio = 0
    highest_column = None

    for column in tqdm(df.columns, desc="Processing Columns"):
        parse_count = 0
        total_count = 0
        for value in df[column]:
            total_count += 1
            # Skip parsing if the value is NaN
            if pd.isna(value):
                continue
            # Check if the value is a string, int, or float before attempting to parse as datetime
            if isinstance(value, str):
                try:
                    pd.to_datetime(value)
                    parse_count += 1
                except ValueError:
                    continue
        if total_count > 0:
            parse_ratio = parse_count / total_count
            if parse_ratio >= threshold and parse_ratio > highest_ratio:
                highest_ratio = parse_ratio
                highest_column = column

    return highest_column


def check_patients_existence(
    patient_ids: list[str],
    index_name: str | list[tuple[str, str]] = "epr_documents",
    id_field: str = "client_idcode.keyword",
    config_obj: Any | None = None,
) -> list[str]:
    """Checks which patient IDs exist in Elasticsearch using terms aggregation.
    Supports checking multiple indices in a fallback manner.

    Args:
    ----
        patient_ids: List of patient IDs to check.
        index_name: The Elasticsearch index to search against. Can be a string
            (single index) or a list of tuples [(index_name, id_field), ...].
        id_field: The field in the index containing the patient ID.
        config_obj: Configuration object containing credentials path.

    Returns:
    -------
        A list of patient IDs that were found in the index.

    """
    if (
        config_obj
        and getattr(config_obj, "testing", False)
        and not getattr(config_obj, "testing_elastic", False)
    ):
        # Bypassing ES check during non-elastic testing to allow dummy data generators to work.
        # This fixes the "invalid codes" warning and prevents patient filtering in tests.
        return patient_ids

    from pat2vec.pat2vec_search.cogstack_search_methods import (
        check_patients_existence as real_check,
    )

    return real_check(patient_ids, index_name, id_field, config_obj)
