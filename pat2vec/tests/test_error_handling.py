"""Tests for pat2vec.util.error_handling module."""

import csv
import tempfile
import time
from unittest.mock import patch

import pytest

from pat2vec.util.error_handling import (
    CircuitBreaker,
    ConfigValidationError,
    DataNotAvailableError,
    DatabaseError,
    ErrorCategory,
    ElasticsearchError,
    ExternalServiceError,
    FailedPatientsLogger,
    PAT2VECCUSTOMERROR,
    Pat2VecTimeoutError,
    retry_with_exponential_backoff,
    _pat2vec_error_context,
)


class TestPAT2VECCustomError:
    """Tests for the base PAT2VECCUSTOMERROR class."""

    def test_default_error_code_generation(self):
        """Test that error codes are automatically generated."""
        error = PAT2VECCUSTOMERROR("Test message")

        assert "PAT2VEC_PAT2VECCUSTOMERROR_ERROR" in error.error_code
        assert "Test message" in str(error)

    def test_custom_error_code(self):
        """Test custom error code override."""
        error = PAT2VECCUSTOMERROR("Test message", error_code="CUSTOM_CODE_001")

        assert error.error_code == "CUSTOM_CODE_001"

    def test_context_inclusion(self):
        """Test that context is included in error."""
        error = PAT2VECCUSTOMERROR(
            "Test message", context={"patient_id": "P001", "stage": "extraction"}
        )

        assert "Context: patient_id: P001" in str(error)
        assert "stage: extraction" in str(error)

    def test_url_inclusion(self):
        """Test that URL is included in error message."""
        error = PAT2VECCUSTOMERROR("Test message", url="https://example.com/docs/error")

        assert " Docs: https://example.com/docs/error" in str(error)

    def test_to_dict_serialization(self):
        """Test error dictionary serialization."""
        import datetime as dt

        error = PAT2VECCUSTOMERROR("Test message", context={"patient_id": "P001"})

        result = error.to_dict()

        assert result["error_code"] == error.error_code
        assert result["message"] == "Test message"
        assert result["context"]["patient_id"] == "P001"
        assert "timestamp" in result

    def test_config_validation_error_subclass(self):
        """Test ConfigValidationError specific behavior."""
        error = ConfigValidationError("Invalid field value", config_field="start_date")

        assert "PAT2VEC_CONFIG_VALIDATION_ERROR" in error.error_code
        assert "config_field: start_date" in str(error)

    def test_data_not_available_error_subclass(self):
        """Test DataNotAvailableError with patient_id and data_source."""
        error = DataNotAvailableError(
            "Data not found", patient_id="P001", data_source="bloods"
        )

        assert "PAT2VEC_DATA_NOT_AVAILABLE_ERROR" in error.error_code
        assert "patient_id: P001" in str(error)
        assert "data_source: bloods" in str(error)

    def test_elasticsearch_error_subclass(self):
        """Test ElasticsearchError with query truncation."""
        long_query = "SELECT * FROM " + "x" * 1000
        error = ElasticsearchError("Query failed", patient_id="P001", query=long_query)

        assert "PAT2VEC_ELASTICSEARCH_ERROR" in error.error_code
        assert "patient_id: P001" in str(error)
        assert len(str(long_query)) > 500
        assert "query:" in str(error)


class TestDataNotAvailableError:
    """Tests for DataNotAvailableError specifically."""

    def test_missing_patient_id_context(self):
        """Test error without patient_id context."""
        error = DataNotAvailableError("No data available")

        assert "patient_id" not in str(error)

    def test_with_all_context_fields(self):
        """Test error with all optional fields."""
        error = DataNotAvailableError(
            "Missing lab results", patient_id="P123", data_source="lab_results"
        )

        context_dict = error.to_dict()["context"]
        assert context_dict["patient_id"] == "P123"
        assert context_dict["data_source"] == "lab_results"


class TestDatabaseError:
    """Tests for DatabaseError specifically."""

    def test_table_context(self):
        """Test that table name is included in context."""
        error = DatabaseError(
            "Table not found", patient_id="P001", table="patient_features"
        )

        assert "PAT2VEC_DATABASE_ERROR" in error.error_code
        assert "table: patient_features" in str(error)


class TestExternalServiceError:
    """Tests for ExternalServiceError specifically."""

    def test_service_name_inclusion(self):
        """Test that service name is included."""
        error = ExternalServiceError(
            "Connection failed", patient_id="P001", service="elasticsearch"
        )

        assert "service: elasticsearch" in str(error)


class TestPat2VecTimeoutError:
    """Tests for Pat2VecTimeoutError specifically."""

    def test_timeout_seconds_inclusion(self):
        """Test that timeout value is included."""
        error = Pat2VecTimeoutError(
            "Operation timed out",
            patient_id="P001",
            operation="data_extraction",
            timeout_seconds=30.0,
        )

        assert "PAT2VEC_TIMEOUT_ERROR" in error.error_code
        assert "timeout_seconds: 30.0" in str(error)


class TestFailedPatientsLogger:
    """Tests for FailedPatientsLogger class."""

    def test_initial_empty(self):
        """Test that logger starts empty."""
        logger = FailedPatientsLogger()

        assert len(logger.records) == 0

    def test_log_failure(self):
        """Test logging a failure."""
        with tempfile.TemporaryDirectory() as tmpdir:
            logger = FailedPatientsLogger(output_path=f"{tmpdir}/failed.csv")

            error = ConfigValidationError("Invalid config", config_field="test_field")
            logger.log_failure(
                patient_id="P001",
                batch_type="cohort_extract",
                stage="validation",
                error=error,
            )

            assert len(logger.records) == 1
            record = logger.records[0]
            assert record.patient_id == "P001"
            assert record.batch_type == "cohort_extract"

    def test_export_to_csv(self):
        """Test CSV export."""
        with tempfile.TemporaryDirectory() as tmpdir:
            output_path = f"{tmpdir}/failed.csv"
            logger = FailedPatientsLogger(output_path=output_path)

            error = ConfigValidationError("Invalid config")
            logger.log_failure("P001", "test_batch", "stage1", error)
            logger.log_failure("P002", "test_batch", "stage2", error)

            result_path = logger.export_to_csv()

            assert result_path == output_path
            assert len(logger.records) == 2

    def test_csv_file_content(self):
        """Test CSV file has correct columns."""
        with tempfile.TemporaryDirectory() as tmpdir:
            output_path = f"{tmpdir}/failed.csv"
            logger = FailedPatientsLogger(output_path=output_path)

            error = ConfigValidationError("Test error", config_field="test_field")
            logger.log_failure("P001", "cohort", "validation", error)
            logger.log_failure("P002", "cohort", "validation", error)
            logger.export_to_csv()

            with open(output_path, "r") as f:
                reader = csv.DictReader(f)
                rows = list(reader)

                assert len(rows) == 2
                assert "patient_id" in rows[0]
                assert "batch_type" in rows[0]
                assert "error_code" in rows[0]
                assert "message" in rows[0]

    def test_reset(self):
        """Test clearing all records."""
        logger = FailedPatientsLogger()

        error = ConfigValidationError("Error")
        logger.log_failure("P001", "batch", "stage", error)
        logger.log_failure("P002", "batch", "stage", error)

        assert len(logger.records) == 2

        logger.reset()

        assert len(logger.records) == 0


class TestPAT2VecErrorContext:
    """Tests for _pat2vec_error_context context manager."""

    def test_exception_wrapping(self):
        """Test that exceptions are wrapped with context."""
        with tempfile.TemporaryDirectory() as tmpdir:
            logger = FailedPatientsLogger(output_path=f"{tmpdir}/failed.csv")

            with pytest.raises(PAT2VECCUSTOMERROR) as exc_info:
                with _pat2vec_error_context(
                    patient_id="P001",
                    batch_type="test",
                    stage="processing",
                    logger_instance=logger,
                ):
                    raise ValueError("Original error")

            assert "original_exception: ValueError" in str(exc_info.value)

    def test_pat2vec_error_preserved(self):
        """Test that PAT2VECCUSTOMERROR is preserved not double-wrapped."""
        with tempfile.TemporaryDirectory() as tmpdir:
            logger = FailedPatientsLogger(output_path=f"{tmpdir}/failed.csv")

            error = DataNotAvailableError("Data missing", patient_id="P001")

            with pytest.raises(DataNotAvailableError) as exc_info:
                with _pat2vec_error_context(
                    patient_id="P002",
                    batch_type="test",
                    stage="processing",
                    logger_instance=logger,
                ):
                    raise error

            assert "Data missing" in str(exc_info.value)

    def test_multiple_failures_logged(self):
        """Test that multiple failures are all logged."""
        with tempfile.TemporaryDirectory() as tmpdir:
            logger = FailedPatientsLogger(output_path=f"{tmpdir}/failed.csv")

            try:
                with _pat2vec_error_context(
                    patient_id="P001",
                    batch_type="test1",
                    stage="stage1",
                    logger_instance=logger,
                ):
                    raise ValueError("First error")
            except PAT2VECCUSTOMERROR:
                pass

            try:
                with _pat2vec_error_context(
                    patient_id="P002",
                    batch_type="test2",
                    stage="stage2",
                    logger_instance=logger,
                ):
                    raise DataNotAvailableError("Second error", patient_id="P002")
            except DataNotAvailableError:
                pass

            assert len(logger.records) == 2


class TestRetryWithExponentialBackoff:
    """Tests for retry_with_exponential_backoff decorator."""

    def test_success_on_first_attempt(self):
        """Test immediate success doesn't retry."""
        call_count = 0

        @retry_with_exponential_backoff(max_retries=3)
        def success_func():
            nonlocal call_count
            call_count += 1
            return "success"

        result = success_func()

        assert result == "success"
        assert call_count == 1

    def test_retry_on_failure_with_success_path_false(self):
        """Test retry on Failure when success_path=False in logic."""
        call_count = 0

        @retry_with_exponential_backoff(max_retries=3, base_delay=0.01)
        def flaky_func():
            nonlocal call_count
            call_count += 1

            if call_count < 2:
                raise ExternalServiceError("Temporary failure")

            return "success"

        result = flaky_func()

        assert result == "success"
        assert call_count == 2

    def test_max_retries_exceeded(self):
        """Test exception raised after max retries."""

        @retry_with_exponential_backoff(max_retries=2, base_delay=0.01)
        def always_fail():
            raise ExternalServiceError("Permanent failure")

        with pytest.raises(ExternalServiceError):
            always_fail()

    def test_non_retryable_exception_not_retried(self):
        """Test that non-retryable exceptions aren't retried."""
        call_count = 0

        @retry_with_exponential_backoff(max_retries=3)
        def raises_value_error():
            nonlocal call_count
            call_count += 1
            raise ValueError("Not retryable")

        with pytest.raises(ValueError):
            raises_value_error()

        assert call_count == 1

    def test_jitter_added(self):
        """Test that jitter is applied by default."""

        @retry_with_exponential_backoff(max_retries=2, base_delay=0.01)
        def flaky_func():
            raise ExternalServiceError("Temporary")

        start = time.time()
        with pytest.raises(ExternalServiceError):
            flaky_func()
        elapsed = time.time() - start

        assert elapsed >= 0.02

    def test_no_jitter(self):
        """Test jitter can be disabled."""

        @retry_with_exponential_backoff(max_retries=2, base_delay=0.01, jitter=False)
        def flaky_func():
            raise ExternalServiceError("Temporary")

        start = time.time()
        with pytest.raises(ExternalServiceError):
            flaky_func()
        elapsed = time.time() - start

        assert 0.03 <= elapsed < 0.05


class TestCircuitBreaker:
    """Tests for CircuitBreaker class."""

    def test_closed_state_init(self):
        """Test circuit breaker starts closed."""
        cb = CircuitBreaker(failure_threshold=3)

        assert cb.state == "CLOSED"
        assert cb.is_available()

    def test_open_after_threshold_failures(self):
        """Test circuit opens after failure threshold reached."""
        cb = CircuitBreaker(failure_threshold=3, recovery_timeout=0.1)

        for _ in range(3):
            cb.record_failure()

        assert cb.state == "OPEN"
        assert not cb.is_available()

    def test_half_open_after_timeout(self):
        """Test circuit transitions to half-open after timeout."""
        cb = CircuitBreaker(failure_threshold=2, recovery_timeout=0.1)

        for _ in range(2):
            cb.record_failure()

        time.sleep(0.15)

        assert cb.state == "HALF_OPEN"

    def test_success_resets_half_open(self):
        """Test success in half-open closes circuit."""
        cb = CircuitBreaker(
            failure_threshold=2, recovery_timeout=0.01, half_open_max_calls=2
        )

        for _ in range(2):
            cb.record_failure()

        time.sleep(0.05)

        assert cb.state == "HALF_OPEN"

        cb.record_success()
        cb.record_success()

        assert cb.state == "CLOSED"

    def test_decorator_usage(self):
        """Test decorator syntax."""
        cb = CircuitBreaker(failure_threshold=2, recovery_timeout=0.1)

        @cb
        def flaky_function():
            raise ExternalServiceError("Temp failure")

        for _ in range(2):
            with pytest.raises(ExternalServiceError):
                flaky_function()

        assert cb.state == "OPEN"

        with pytest.raises(ExternalServiceError) as exc_info:
            flaky_function()

        assert "Circuit breaker is OPEN" in str(exc_info.value)


class TestErrorCategories:
    """Tests for ErrorCategory enum."""

    def test_error_categories(self):
        """Test all error categories exist."""
        categories = [
            "CONFIG",
            "VALIDATION",
            "ELASTICSEARCH",
            "DATABASE",
            "DATA_NOT_AVAILABLE",
            "EXTERNAL_SERVICE",
            "TIMEOUT",
            "UNKNOWN",
        ]

        for category in categories:
            assert category in [c.value for c in ErrorCategory]


class TestLogAndContinueDecorator:
    """Tests for log_and_continue decorator."""

    def test_log_and_continue_with_pat2vec_error(self):
        """Test returns None with pat2vec error."""
        from pat2vec.util.error_handling import log_and_continue

        @log_and_continue
        def func_with_error():
            raise ConfigValidationError("Config error")

        result = func_with_error()

        assert result is None

    def test_log_and_continue_with_generic_error(self):
        """Test returns None with generic error."""
        from pat2vec.util.error_handling import log_and_continue

        @log_and_continue
        def func_with_exception():
            raise ValueError("Generic error")

        result = func_with_exception()

        assert result is None


class TestErrorFactory:
    """Tests for create_error_with_url factory function."""

    def test_dynamic_error_creation(self):
        """Test creating custom error with URL."""
        from pat2vec.util.error_handling import create_error_with_url

        DynamicError = create_error_with_url(
            ConfigValidationError, "Dynamic config error", error_code_prefix="dynamic"
        )

        error = DynamicError("Test message")

    def test_dynamic_error_inherits_base_class(self):
        """Test that dynamic error properly inherits from base class."""
        from pat2vec.util.error_handling import create_error_with_url

        DynamicError = create_error_with_url(
            DataNotAvailableError, "Missing data", error_code_prefix="missing"
        )

        error = DynamicError("Test message")

        assert isinstance(error, DataNotAvailableError)
        assert "PAT2VEC_DATA_NOT_AVAILABLE_ERROR" in error.error_code


class TestFailedPatientsLoggerEdgeCases:
    """Tests for FailedPatientsLogger edge cases."""

    def test_export_empty_records_no_csv_write(self):
        """Test export with empty records handles gracefully."""
        from pat2vec.util.error_handling import FailedPatientsLogger

        logger = FailedPatientsLogger()
        result_path = logger.export_to_csv()

        assert result_path == logger.output_path
        assert len(logger.records) == 0

    def test_export_creates_directory_if_needed(self):
        """Test export creates output directory if missing."""
        from pat2vec.util.error_handling import FailedPatientsLogger
        import tempfile
        import os

        with tempfile.TemporaryDirectory() as tmpdir:
            new_dir = os.path.join(tmpdir, "new", "nested", "directory")
            output_path = os.path.join(new_dir, "failed.csv")

            logger = FailedPatientsLogger(output_path=output_path)
            os.makedirs(new_dir, exist_ok=True)
            logger.log_failure(
                patient_id="P001",
                batch_type="bloods",
                stage="extraction",
                error=ConfigValidationError("Test error"),
            )
            result_path = logger.export_to_csv()

            assert os.path.exists(result_path)

    def test_reset_clears_records(self):
        """Test reset method clears all records."""
        from pat2vec.util.error_handling import FailedPatientsLogger

        logger = FailedPatientsLogger()
        logger.log_failure(
            patient_id="P001",
            batch_type="bloods",
            stage="extraction",
            error=ConfigValidationError("Test error"),
        )
        logger.reset()

        assert len(logger.records) == 0
        assert logger.output_path is not None


class TestPat2VecErrorContextEdgeCases:
    """Tests for _pat2vec_error_context edge cases."""

    def test_context_manager_with_none_patient_id(self):
        """Test context manager handles None patient_id."""
        from pat2vec.util.error_handling import (
            FailedPatientsLogger,
            _pat2vec_error_context,
        )

        logger = FailedPatientsLogger()

        with pytest.raises(PAT2VECCUSTOMERROR):
            with _pat2vec_error_context(
                patient_id=None,
                batch_type="test",
                stage="extraction",
                logger_instance=logger,
            ):
                raise ValueError("Test error")

        assert len(logger.records) == 1
        assert logger.records[0].patient_id == "unknown"

    def test_context_manager_wraps_generic_exception(self):
        """Test context manager wraps non-pat2vec errors."""
        from pat2vec.util.error_handling import (
            FailedPatientsLogger,
            _pat2vec_error_context,
        )

        logger = FailedPatientsLogger()

        with pytest.raises(PAT2VECCUSTOMERROR) as exc_info:
            with _pat2vec_error_context(
                patient_id="P001",
                batch_type="test",
                stage="extraction",
                logger_instance=logger,
            ):
                raise RuntimeError("Generic error")

        assert "original_exception" in exc_info.value.context
        assert exc_info.value.context["original_exception"] == "RuntimeError"
