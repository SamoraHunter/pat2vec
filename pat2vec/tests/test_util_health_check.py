"""Tests for health check endpoints and status monitoring."""

import os
from unittest.mock import MagicMock, patch

from pat2vec.util.health_check import (
    DatabaseHealthChecker,
    ElasticsearchHealthChecker,
    HealthCheckManager,
    HealthCheckResult,
    HealthStatus,
    health_endpoint,
)


class TestHealthStatus:
    """Tests for HealthStatus enum."""

    def test_health_status_values(self):
        """Test that all status values are correctly defined."""
        assert HealthStatus.HEALTHY.value == "healthy"
        assert HealthStatus.DEGRADED.value == "degraded"
        assert HealthStatus.UNHEALTHY.value == "unhealthy"


class TestHealthCheckResult:
    """Tests for HealthCheckResult dataclass."""

    def test_initialization(self):
        """Test HealthCheckResult initialization."""
        result = HealthCheckResult(
            service="test-service",
            status=HealthStatus.HEALTHY,
            latency_ms=10.5,
            details={"key": "value"},
        )

        assert result.service == "test-service"
        assert result.status == HealthStatus.HEALTHY
        assert result.latency_ms == 10.5
        assert result.details == {"key": "value"}
        assert result.error_message is None

    def test_to_dict(self):
        """Test HealthCheckResult to_dict conversion."""
        result = HealthCheckResult(
            service="test-service",
            status=HealthStatus.UNHEALTHY,
            error_message="Connection failed",
            details={"timeout_sec": 5},
        )

        result_dict = result.to_dict()

        assert result_dict["service"] == "test-service"
        assert result_dict["status"] == "unhealthy"
        assert result_dict["error_message"] == "Connection failed"
        assert result_dict["details"] == {"timeout_sec": 5}
        assert "timestamp" in result_dict

    def test_is_healthy_positive(self):
        """Test is_healthy returns True for healthy status."""
        result = HealthCheckResult(
            service="test",
            status=HealthStatus.HEALTHY,
            latency_ms=1,
        )
        assert result.is_healthy() is True

    def test_is_healthy_negative(self):
        """Test is_healthy returns False for unhealthy status."""
        result = HealthCheckResult(
            service="test",
            status=HealthStatus.UNHEALTHY,
            error_message="Error",
        )
        assert result.is_healthy() is False

    def test_is_healthy_degraded(self):
        """Test is_healthy returns False for degraded status."""
        result = HealthCheckResult(
            service="test",
            status=HealthStatus.DEGRADED,
            details={"reason": "slow"},
        )
        assert result.is_healthy() is False


class TestElasticsearchHealthChecker:
    """Tests for Elasticsearch health checker."""

    def test_check_with_mocked_client(self):
        """Test health check with mocked Elasticsearch client."""
        mock_client = MagicMock()
        mock_client.ping.return_value = True
        mock_client.cluster.info.return_value = {
            "cluster_name": "test-cluster",
            "version": {"number": "8.17.0"},
            "number_of_nodes": 3,
            "active_primary_shards": 5,
        }

        checker = ElasticsearchHealthChecker(mock_client)
        result = checker.check(timeout=1.0)

        assert result.status == HealthStatus.HEALTHY

    def test_check_returns_healthy_status(self):
        """Test health check returns healthy status on success."""
        mock_client = MagicMock()
        mock_client.ping.return_value = True
        mock_client.cluster.info.return_value = {
            "cluster_name": "test-cluster",
            "version": {"number": "8.17.0"},
            "number_of_nodes": 3,
            "active_primary_shards": 5,
        }

        checker = ElasticsearchHealthChecker(mock_client)
        result = checker.check(timeout=1.0)

        assert result.status == HealthStatus.HEALTHY

    def test_check_returns_unhealthy_on_ping_failure(self):
        """Test health check returns unhealthy when ping fails."""
        mock_client = MagicMock()
        mock_client.ping.return_value = False

        checker = ElasticsearchHealthChecker(mock_client)
        result = checker.check(timeout=1.0)

        assert result.status == HealthStatus.UNHEALTHY
        assert "unreachable" in result.error_message.lower()

    def test_check_returns_unhealthy_on_exception(self):
        """Test health check returns unhealthy on exception."""
        mock_client = MagicMock()
        mock_client.ping.side_effect = ConnectionError("Network error")

        checker = ElasticsearchHealthChecker(mock_client)
        result = checker.check(timeout=1.0)

        assert result.status == HealthStatus.UNHEALTHY
        assert "Network error" in result.error_message

    def test_check_with_index_validation(self):
        """Test health check with index existence validation."""
        mock_client = MagicMock()
        mock_client.ping.return_value = True
        mock_client.cluster.info.return_value = {
            "cluster_name": "test-cluster",
            "version": {"number": "8.17.0"},
            "number_of_nodes": 3,
            "active_primary_shards": 5,
        }
        mock_client.indices.exists.side_effect = [True, True, False]

        checker = ElasticsearchHealthChecker(mock_client)
        result = checker.check(check_index_exists=True)

        assert result.status == HealthStatus.HEALTHY
        assert "indices" in result.details

    def test_check_calculates_latency(self):
        """Test that health check calculates latency correctly."""
        mock_client = MagicMock()
        mock_client.ping.return_value = True
        mock_client.cluster.info.return_value = {
            "cluster_name": "test-cluster",
            "version": {"number": "8.17.0"},
            "number_of_nodes": 3,
            "active_primary_shards": 5,
        }

        checker = ElasticsearchHealthChecker(mock_client)
        result = checker.check(timeout=1.0)

        assert result.latency_ms is not None
        assert result.latency_ms > 0


class TestDatabaseHealthChecker:
    """Tests for database health checker."""

    def test_check_with_mocked_engine(self):
        """Test database health check with mocked engine."""
        mock_engine = MagicMock()
        mock_connection = MagicMock()
        mock_cursor = MagicMock()

        mock_connection.__enter__.return_value = mock_connection
        mock_connection.execute.return_value = mock_cursor
        mock_cursor.fetchone.return_value = [1]

        mock_engine.connect.return_value = mock_connection

        checker = DatabaseHealthChecker(db_connection_string="sqlite:///:memory:")
        with patch.object(checker, "_get_engine", return_value=mock_engine):
            result = checker.check(timeout=5)

        assert result.status == HealthStatus.HEALTHY
        assert "latency_ms" in result.details

    def test_check_returns_unhealthy_on_exception(self):
        """Test database check returns unhealthy on connection failure."""
        mock_engine = MagicMock()
        mock_engine.connect.side_effect = ConnectionError("DB connection failed")

        checker = DatabaseHealthChecker(db_connection_string="postgresql://invalid")
        with patch.object(checker, "_get_engine", return_value=mock_engine):
            result = checker.check(timeout=5)

        assert result.status == HealthStatus.UNHEALTHY
        assert "DB connection failed" in result.error_message

    def test_mask_connection_string(self):
        """Test that sensitive connection strings are masked."""
        # Use connection string with 'admin' to test masking function
        checker = DatabaseHealthChecker(
            db_connection_string="postgresql://admin:secretpass@localhost/testdb",
        )

        masked = checker._mask_connection_string()
        assert "admin" in masked  # Username should be visible
        assert "secretpass" not in masked  # Password should be masked

    def test_mask_connection_string_not_configured(self):
        """Test masking when no connection string is configured."""
        checker = DatabaseHealthChecker(db_connection_string=None)

        with patch.dict(os.environ, {}, clear=True):
            result = checker._mask_connection_string()

        assert result == "not_configured"


class TestHealthCheckManager:
    """Tests for health check manager."""

    def test_check_all_returns_results_for_both_services(self):
        """Test that check_all returns results for all services."""
        mock_es_checker = MagicMock()
        mock_db_checker = MagicMock()

        mock_es_result = HealthCheckResult(
            service="elasticsearch",
            status=HealthStatus.HEALTHY,
            latency_ms=5.0,
        )
        mock_db_result = HealthCheckResult(
            service="database",
            status=HealthStatus.HEALTHY,
            latency_ms=2.0,
        )

        mock_es_checker.check.return_value = mock_es_result
        mock_db_checker.check.return_value = mock_db_result

        manager = HealthCheckManager()
        with (
            patch.object(manager, "es_checker", mock_es_checker),
            patch.object(manager, "db_checker", mock_db_checker),
        ):
            results = manager.check_all()

        assert len(results) == 2
        service_names = {r.service for r in results}
        assert "elasticsearch" in service_names
        assert "database" in service_names

    def test_get_overall_status_healthy(self):
        """Test overall status when all services are healthy."""
        mock_es_result = HealthCheckResult(
            service="elasticsearch",
            status=HealthStatus.HEALTHY,
            latency_ms=5.0,
        )
        mock_db_result = HealthCheckResult(
            service="database",
            status=HealthStatus.HEALTHY,
            latency_ms=2.0,
        )

        manager = HealthCheckManager()
        with patch.object(
            manager,
            "check_all",
            return_value=[mock_es_result, mock_db_result],
        ):
            status, issues = manager.get_overall_status()

        assert status == HealthStatus.HEALTHY
        assert issues == []

    def test_get_overall_status_unhealthy(self):
        """Test overall status when one service is unhealthy."""
        mock_es_result = HealthCheckResult(
            service="elasticsearch",
            status=HealthStatus.UNHEALTHY,
            error_message="Down",
        )
        mock_db_result = HealthCheckResult(
            service="database",
            status=HealthStatus.HEALTHY,
            latency_ms=2.0,
        )

        manager = HealthCheckManager()
        with patch.object(
            manager,
            "check_all",
            return_value=[mock_es_result, mock_db_result],
        ):
            status, issues = manager.get_overall_status()

        assert status == HealthStatus.UNHEALTHY
        assert len(issues) == 1
        assert "elasticsearch" in issues[0]

    def test_get_overall_status_degraded(self):
        """Test overall status when services are degraded."""
        mock_es_result = HealthCheckResult(
            service="elasticsearch",
            status=HealthStatus.DEGRADED,
            details={"reason": "slow"},
        )
        mock_db_result = HealthCheckResult(
            service="database",
            status=HealthStatus.HEALTHY,
            latency_ms=2.0,
        )

        manager = HealthCheckManager()
        with patch.object(
            manager,
            "check_all",
            return_value=[mock_es_result, mock_db_result],
        ):
            status, issues = manager.get_overall_status()

        assert status == HealthStatus.DEGRADED

    def test_health_endpoint_function(self):
        """Test the health_endpoint convenience function."""
        mock_es_client = MagicMock()
        mock_es_client.ping.return_value = True
        mock_es_client.cluster.info.return_value = {
            "cluster_name": "test",
            "version": {"number": "8.17.0"},
            "number_of_nodes": 1,
            "active_primary_shards": 1,
        }

        result = health_endpoint(
            es_client=mock_es_client,
            db_connection_string="sqlite:///:memory:",
        )

        assert "status" in result
        assert "timestamp" in result
        assert "services" in result
        assert "elasticsearch" in result["services"]
        assert "database" in result["services"]


class TestIntegration:
    """Integration tests for health check system."""

    def test_database_only_health_check(self):
        """Test health check with database-only configuration."""
        from pat2vec.util.health_check import HealthCheckManager

        mock_es_client = MagicMock()
        mock_es_client.ping.return_value = True
        mock_es_client.cluster.info.return_value = {
            "cluster_name": "test",
            "version": {"number": "8.17.0"},
            "number_of_nodes": 1,
            "active_primary_shards": 1,
        }

        manager = HealthCheckManager(
            es_client=mock_es_client,
            db_connection_string="sqlite:///:memory:",
        )
        results = manager.check_all()

        assert len(results) == 2

    def test_multiple_services_combined(self):
        """Test health check with combined services."""
        from pat2vec.util.health_check import (
            HealthCheckManager,
        )

        mock_es_client = MagicMock()
        mock_es_client.ping.return_value = True
        mock_es_client.cluster.info.return_value = {
            "cluster_name": "test",
            "version": {"number": "8.17.0"},
            "number_of_nodes": 1,
            "active_primary_shards": 1,
        }

        manager = HealthCheckManager(
            es_client=mock_es_client,
            db_connection_string="sqlite:///:memory:",
        )
        results = manager.check_all(timeout=5.0)

        assert len(results) == 2
