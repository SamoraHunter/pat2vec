"""Structured error handling and exception hierarchy for pat2vec.

This module defines a comprehensive exception hierarchy for structured error
handling throughout the pat2vec package. It includes custom exceptions with
error codes, context information, documentation URLs, and retry mechanisms.

Usage:
    from pat2vec.util.error_handling import (
        PAT2VECCUSTOMERROR,
        ConfigValidationError,
        ElasticsearchError,
        retry_with_exponential_backoff,
    )

Exception Hierarchy:
    Exception
    ├── PAT2VECCUSTOMERROR (base)
    │   ├── ConfigValidationError
    │   ├── DataNotAvailableError
    │   ├── ElasticsearchError
    │   ├── DatabaseError
    │   ├── ExternalServiceError
    │   └── Pat2VecTimeoutError

Key Features:
    - Structured error codes for programmatic handling
    - Context information for debugging
    - Documentation URL generation for help resources
    - Retry with exponential backoff decorator
    - Circuit breaker pattern implementation

Example:
    @retry_with_exponential_backoff(max_retries=3)
    def es_query(client, query):
        try:
            return client.search(index="patients", body=query)
        except elasticsearch.exceptions.ElasticsearchException as e:
            raise ElasticsearchError("Query failed", context={"query": query})

Main Classes:
    ErrorCategory: Enum of error types for structured categorization
    PAT2VECCUSTOMERROR: Base exception class with structured fields
    ConfigValidationError: Configuration validation failures
    DataNotAvailableError: Required data not found in storage
    ElasticsearchError: Elasticsearch-specific errors
    DatabaseError: Database operation failures
    ExternalServiceError: Third-party service errors
    Pat2VecTimeoutError: Timeout-related failures

Main Functions:
    retry_with_exponential_backoff: Retry decorator with exponential backoff
    CircuitBreaker: Circuit breaker pattern implementation
    create_error_with_url: Helper to add documentation URLs to errors
    log_and_continue: Graceful error handling for batch processing

External Dependencies:
    - logging: Module-logger integration

"""

import logging
import os
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from functools import wraps
from typing import Any

logger = logging.getLogger(__name__)


class ErrorCategory(Enum):
    """Categories of errors for structured error handling."""

    CONFIGURATION = "CONFIG"
    VALIDATION = "VALIDATION"
    ELASTICSEARCH = "ELASTICSEARCH"
    DATABASE = "DATABASE"
    DATA_NOT_AVAILABLE = "DATA_NOT_AVAILABLE"
    EXTERNAL_SERVICE = "EXTERNAL_SERVICE"
    TIMEOUT = "TIMEOUT"
    UNKNOWN = "UNKNOWN"


class PAT2VECCUSTOMERROR(Exception):
    """Base class for all pat2vec custom exceptions.

    Provides structured error handling with support for error codes,
    context information, and documentation URLs.

    Examples:
        >>> error = PAT2VECCUSTOMERROR(
        ...     "Database connection failed",
        ...     error_code="DB_CONN_001",
        ...     context={"host": "localhost", "port": 5432}
        ... )
        >>> print(error)
        [PAT2VEC_PAT2VECCUSTOMERROR_ERROR] Database connection failed | Context: host: localhost, port: 5432 | Docs: https://samorahunter.github.io/pat2vec/TROUBLESHOOTING.html

    """

    def __init__(
        self,
        message: str,
        error_code: str | None = None,
        context: dict[str, Any] | None = None,
        url: str | None = None,
    ):
        self.message = message
        self.error_code = error_code or self._generate_error_code()
        self.context = context or {}
        self.url = url
        super().__init__(self._format_message())

    def _generate_error_code(self) -> str:
        """Generate structured error code based on category."""
        return f"PAT2VEC_{self.__class__.__name__.upper()}_ERROR"

    def _format_message(self) -> str:
        """Format comprehensive error message with all context."""
        parts = [f"[{self.error_code}] {self.message}"]

        if self.context:
            context_str = ", ".join(f"{k}: {v}" for k, v in self.context.items())
            parts.append(f"Context: {context_str}")

        if self.url:
            parts.append(f" Docs: {self.url}")

        return " | ".join(parts)

    def to_dict(self) -> dict[str, Any]:
        """Convert error to dictionary for logging/serialization."""
        return {
            "error_code": self.error_code,
            "message": self.message,
            "context": self.context,
            "url": self.url,
            "timestamp": datetime.now().isoformat(),
        }


class ConfigValidationError(PAT2VECCUSTOMERROR):
    """Raised when configuration validation fails."""

    def _generate_error_code(self) -> str:
        return "PAT2VEC_CONFIG_VALIDATION_ERROR"

    def __init__(self, message: str, config_field: str | None = None, **kwargs):
        context = kwargs.pop("context", {}) or {}
        if config_field:
            context["config_field"] = config_field
        super().__init__(message, context=context, **kwargs)


class DataNotAvailableError(PAT2VECCUSTOMERROR):
    """Raised when requested data is not available.

    Examples:
        >>> raise DataNotAvailableError(
        ...     "Patient data not found",
        ...     patient_id="PAT_123",
        ...     data_source="Elasticsearch"
        ... )
        Traceback (most recent call last):
            ...
        pat2vec.util.error_handling.DataNotAvailableError: [PAT2VEC_DATA_NOT_AVAILABLE_ERROR] Patient data not found | Context: patient_id: PAT_123, data_source: Elasticsearch

    """

    def _generate_error_code(self) -> str:
        return "PAT2VEC_DATA_NOT_AVAILABLE_ERROR"

    def __init__(
        self,
        message: str,
        patient_id: str | None = None,
        data_source: str | None = None,
        **kwargs,
    ):
        context = kwargs.pop("context", {}) or {}
        if patient_id:
            context["patient_id"] = patient_id
        if data_source:
            context["data_source"] = data_source
        super().__init__(message, context=context, **kwargs)


class ElasticsearchError(PAT2VECCUSTOMERROR):
    """Raised when Elasticsearch operations fail.

    Examples:
        >>> raise ElasticsearchError(
        ...     "Index not found",
        ...     patient_id="PAT_123",
        ...     query="SELECT * FROM patients"
        ... )
        Traceback (most recent call last):
            ...
        pat2vec.util.error_handling.ElasticsearchError: [PAT2VEC_ELASTICSEARCH_ERROR] Index not found | Context: patient_id: PAT_123, query: SELECT

    """

    def _generate_error_code(self) -> str:
        return "PAT2VEC_ELASTICSEARCH_ERROR"

    def __init__(
        self,
        message: str,
        patient_id: str | None = None,
        query: str | None = None,
        **kwargs,
    ):
        context = kwargs.pop("context", {}) or {}
        if patient_id:
            context["patient_id"] = patient_id
        if query:
            context["query"] = query[:500]
        super().__init__(message, context=context, **kwargs)


class DatabaseError(PAT2VECCUSTOMERROR):
    """Raised when database operations fail.

    Examples:
        >>> raise DatabaseError(
        ...     "Connection refused",
        ...     patient_id="PAT_123",
        ...     table="patients"
        ... )
        Traceback (most recent call last):
            ...
        pat2vec.util.error_handling.DatabaseError: [PAT2VEC_DATABASE_ERROR] Connection refused | Context: patient_id: PAT_123, table: patients

    """

    def _generate_error_code(self) -> str:
        return "PAT2VEC_DATABASE_ERROR"

    def __init__(
        self,
        message: str,
        patient_id: str | None = None,
        table: str | None = None,
        **kwargs,
    ):
        context = kwargs.pop("context", {}) or {}
        if patient_id:
            context["patient_id"] = patient_id
        if table:
            context["table"] = table
        super().__init__(message, context=context, **kwargs)


class ExternalServiceError(PAT2VECCUSTOMERROR):
    """Raised when external service calls fail.

    Examples:
        >>> raise ExternalServiceError(
        ...     "API rate limit exceeded",
        ...     patient_id="PAT_123",
        ...     service="elasticsearch"
        ... )
        Traceback (most recent call last):
            ...
        pat2vec.util.error_handling.ExternalServiceError: [PAT2VEC_EXTERNAL_SERVICE_ERROR] API rate limit exceeded | Context: patient_id: PAT_123, service: elasticsearch

    """

    def _generate_error_code(self) -> str:
        return "PAT2VEC_EXTERNAL_SERVICE_ERROR"

    def __init__(
        self,
        message: str,
        patient_id: str | None = None,
        service: str | None = None,
        **kwargs,
    ):
        context = kwargs.pop("context", {}) or {}
        if patient_id:
            context["patient_id"] = patient_id
        if service:
            context["service"] = service
        super().__init__(message, context=context, **kwargs)


class Pat2VecTimeoutError(PAT2VECCUSTOMERROR):
    """Raised when operations exceed time limits.

    Examples:
        >>> raise Pat2VecTimeoutError(
        ...     "Query timed out",
        ...     patient_id="PAT_123",
        ...     operation="patient_search",
        ...     timeout_seconds=30.0
        ... )
        Traceback (most recent call last):
            ...
        pat2vec.util.error_handling.Pat2VecTimeoutError: [PAT2VEC_TIMEOUT_ERROR] Query timed out | Context: patient_id: PAT_123, operation: patient_search, timeout_seconds: 30.0

    """

    def _generate_error_code(self) -> str:
        return "PAT2VEC_TIMEOUT_ERROR"

    def __init__(
        self,
        message: str,
        patient_id: str | None = None,
        operation: str | None = None,
        timeout_seconds: float | None = None,
        **kwargs,
    ):
        context = kwargs.pop("context", {}) or {}
        if patient_id:
            context["patient_id"] = patient_id
        if operation:
            context["operation"] = operation
        if timeout_seconds:
            context["timeout_seconds"] = timeout_seconds
        super().__init__(message, context=context, **kwargs)


@dataclass
class FailedPatientRecord:
    """Record of a failed patient processing attempt."""

    patient_id: str
    batch_type: str
    stage: str
    error_code: str
    message: str
    context: dict[str, Any]
    timestamp: str = field(default_factory=lambda: datetime.now().isoformat())
    retry_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for CSV export."""
        return {
            "patient_id": self.patient_id,
            "batch_type": self.batch_type,
            "stage": self.stage,
            "error_code": self.error_code,
            "message": self.message,
            "context": str(self.context),
            "timestamp": self.timestamp,
            "retry_count": self.retry_count,
        }


class FailedPatientsLogger:
    """Logger for tracking failed patient processing attempts."""

    def __init__(self, output_path: str | None = None):
        self.output_path = output_path or os.path.join(
            os.getcwd(),
            "failed_patients.csv",
        )
        self.records: list[FailedPatientRecord] = []
        self._initialized = False

    def log_failure(
        self,
        patient_id: str,
        batch_type: str,
        stage: str,
        error: PAT2VECCUSTOMERROR,
        retry_count: int = 0,
    ) -> None:
        """Log a failed patient processing attempt."""
        record = FailedPatientRecord(
            patient_id=patient_id,
            batch_type=batch_type,
            stage=stage,
            error_code=error.error_code,
            message=error.message,
            context=error.context,
            retry_count=retry_count,
        )
        self.records.append(record)
        logger.error(f"Failed patient: {record.to_dict()}")

    def export_to_csv(self) -> str:
        """Export all failed patient records to CSV."""
        import csv

        if not self.records:
            return self.output_path

        fieldnames = [
            "patient_id",
            "batch_type",
            "stage",
            "error_code",
            "message",
            "context",
            "timestamp",
            "retry_count",
        ]

        with open(self.output_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for record in self.records:
                writer.writerow(record.to_dict())

        logger.info(f"Failed patients exported to: {self.output_path}")
        return self.output_path

    def reset(self) -> None:
        """Clear all recorded failures."""
        self.records = []


@contextmanager
def _pat2vec_error_context(
    patient_id: str | None = None,
    batch_type: str | None = None,
    stage: str | None = None,
    logger_instance: FailedPatientsLogger | None = None,
):
    """Context manager for structured error handling with automatic context."""
    if logger_instance is None:
        logger_instance = FailedPatientsLogger()

    try:
        yield logger_instance
    except PAT2VECCUSTOMERROR as e:
        e.context["patient_id"] = patient_id or e.context.get("patient_id")
        e.context["batch_type"] = batch_type or e.context.get("batch_type")
        e.context["stage"] = stage or e.context.get("stage")

        if logger_instance:
            logger_instance.log_failure(
                patient_id=patient_id or "unknown",
                batch_type=batch_type or "unknown",
                stage=stage or "unknown",
                error=e,
            )
        raise
    except Exception as e:
        wrapped_error = PAT2VECCUSTOMERROR(
            message=str(e),
            context={
                "patient_id": patient_id,
                "batch_type": batch_type,
                "stage": stage,
                "original_exception": type(e).__name__,
            },
        )

        if logger_instance:
            logger_instance.log_failure(
                patient_id=patient_id or "unknown",
                batch_type=batch_type or "unknown",
                stage=stage or "unknown",
                error=wrapped_error,
            )
        raise wrapped_error from e


def retry_with_exponential_backoff(
    max_retries: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: bool = True,
    retryable_exceptions: tuple[type[Exception], ...] = (
        ExternalServiceError,
        TimeoutError,
    ),
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator for retrying operations with exponential backoff.

    Args:
        max_retries: Maximum number of retry attempts (default: 3)
        base_delay: Initial delay between retries in seconds (default: 1.0)
        max_delay: Maximum delay between retries in seconds (default: 60.0)
        jitter: Add randomness to delays to prevent thundering herd (default: True)
        retryable_exceptions: Tuple of exception types that should trigger a retry

    Examples:
        >>> @retry_with_exponential_backoff(max_retries=3)
        ... def fail_once():
        ...     if not hasattr(fail_once, 'called'):
        ...         fail_once.called = True
        ...         raise ExternalServiceError("Temporarily unavailable")
        ...     return "success"
        >>> result = fail_once()
        >>> print(result)
        success

    """

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            last_exception = None

            for attempt in range(max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except retryable_exceptions as e:
                    last_exception = e

                    if attempt < max_retries:
                        delay = min(base_delay * (2**attempt), max_delay)
                        if jitter:
                            import random

                            delay *= 0.5 + random.random()

                        logger.warning(
                            f"Attempt {attempt + 1}/{max_retries + 1} failed for {func.__name__}: "
                            f"{e}. Retrying in {delay:.2f}s...",
                        )
                        time.sleep(delay)
                    else:
                        logger.error(
                            f"All {max_retries + 1} attempts failed for {func.__name__}: {e}",
                        )
                        raise

            raise last_exception

        return wrapper

    return decorator


class CircuitBreaker:
    """Circuit breaker pattern implementation for resilience.

    Provides protection against cascading failures by tracking service health
    and temporarily stopping requests when failure thresholds are exceeded.
    Supports both count-based and rate-based failure thresholding with
    configurable recovery timeouts and half-open state behavior.

    Examples:
        >>> cb = CircuitBreaker(failure_threshold=2)
        >>> @cb
        ... def unreliable_service():
        ...     raise ExternalServiceError("Service unavailable")
        >>> try:
        ...     unreliable_service()
        ... except ExternalServiceError as e:
        ...     print(e.error_code)
        PAT2VEC_EXTERNAL_SERVICE_ERROR

    """

    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        half_open_max_calls: int = 3,
        failure_rate_threshold: float | None = None,
        min_request_volume: int = 10,
        window_size_seconds: float = 60.0,
    ):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.half_open_max_calls = half_open_max_calls

        # Rate-based configuration
        self.failure_rate_threshold = failure_rate_threshold
        """Failure rate threshold (0.0-1.0) that triggers circuit open.
        If None, uses count-based thresholds only."""

        self.min_request_volume = min_request_volume
        """Minimum requests required before evaluating failure rate."""

        self.window_size_seconds = window_size_seconds
        """Time window in seconds for calculating failure rates."""

        self._state = "CLOSED"
        self._failure_count = 0
        self._last_failure_time: float | None = None
        self._success_in_half_open = 0

        # Rolling window for rate-based failure tracking
        self._call_timestamps: list[float] = []
        self._failure_timestamps: list[float] = []

    @property
    def state(self) -> str:
        """Get current circuit breaker state."""
        if self._state == "OPEN":
            if self._last_failure_time is not None:
                elapsed = time.time() - self._last_failure_time
                if elapsed >= self.recovery_timeout:
                    self._state = "HALF_OPEN"
                    self._success_in_half_open = 0
        return self._state

    def record_call(self) -> None:
        """Record a call timestamp for rolling window calculations."""
        current_time = time.time()
        self._call_timestamps.append(current_time)

        # Clean old timestamps outside window
        cutoff = current_time - self.window_size_seconds
        self._call_timestamps = [ts for ts in self._call_timestamps if ts > cutoff]

    def record_failure(self) -> None:
        """Record a failed call."""
        self._failure_count += 1
        self._last_failure_time = time.time()
        self._failure_timestamps.append(time.time())

        # Clean old failure timestamps outside window
        current_time = time.time()
        cutoff = current_time - self.window_size_seconds
        self._failure_timestamps = [
            ts for ts in self._failure_timestamps if ts > cutoff
        ]

        # Check rate-based threshold first if configured
        if self.failure_rate_threshold is not None:
            failure_rate = self._calculate_failure_rate()
            if (
                len(self._call_timestamps) >= self.min_request_volume
                and failure_rate >= self.failure_rate_threshold
            ):
                self._state = "OPEN"
                return

        # Use count-based threshold as fallback
        if self._state == "HALF_OPEN" or self._failure_count >= self.failure_threshold:
            self._state = "OPEN"

    def _calculate_failure_rate(self) -> float:
        """Calculate current failure rate within the time window.

        Returns:
            Failure rate as proportion (0.0 to 1.0), or 0.0 if no calls recorded.

        """
        if not self._call_timestamps:
            return 0.0

        total_calls = len(self._call_timestamps)
        failure_count = len(self._failure_timestamps)

        return failure_count / total_calls if total_calls > 0 else 0.0

    def is_available(self) -> bool:
        """Check if operation can proceed."""
        return self.state != "OPEN"

    def record_success(self) -> None:
        """Record a successful call, potentially closing the circuit from half-open state."""
        if self._state == "HALF_OPEN":
            self._success_in_half_open += 1
            if self._success_in_half_open >= self.half_open_max_calls:
                self._state = "CLOSED"
                self._failure_count = 0

    def __call__(self, func: Callable[..., Any]) -> Callable[..., Any]:
        """Decorator to wrap function with circuit breaker."""

        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            if not self.is_available():
                raise ExternalServiceError(
                    message=f"Circuit breaker is OPEN for {func.__name__}",
                    context={"state": self.state},
                )

            try:
                result = func(*args, **kwargs)
                self.record_success()
                return result
            except Exception:
                self.record_failure()
                raise

        return wrapper


def log_and_continue(decorated_func: Callable | None = None) -> Callable:
    """Decorator to catch errors and continue execution with logging."""

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any | None:
            try:
                return func(*args, **kwargs)
            except PAT2VECCUSTOMERROR as e:
                logger.error(f"(pat2vec error) {func.__name__}: {e.message}")
                return None
            except Exception as e:
                logger.error(
                    f"(unexpected error) {func.__name__}: {type(e).__name__}: {e}",
                )
                return None

        return wrapper

    if decorated_func is not None:
        return decorator(decorated_func)
    return decorator


def create_error_with_url(
    base_error: type[PAT2VECCUSTOMERROR],
    message: str,
    error_code_prefix: str | None = None,
) -> type[PAT2VECCUSTOMERROR]:
    """Factory function to create errors with default documentation URLs."""

    class DynamicError(base_error):
        def __init__(self, message: str, **kwargs):
            url = kwargs.pop(
                "url",
                f"https://samorahunter.github.io/pat2vec/errors/{error_code_prefix or base_error.__name__.lower()}.html",
            )
            super().__init__(message, url=url, **kwargs)

    return DynamicError
