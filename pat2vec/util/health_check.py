"""Health check endpoints and status monitoring for production infrastructure."""

import os
import time
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any


class HealthStatus(Enum):
    """Health status codes following RFC 9457 problem details."""

    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"


@dataclass
class HealthCheckResult:
    """Health check result with detailed status information."""

    service: str
    status: HealthStatus
    timestamp: datetime = field(default_factory=datetime.now)
    latency_ms: float | None = None
    details: dict[str, Any] = field(default_factory=dict)
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert health check result to dictionary for API response."""
        return {
            "service": self.service,
            "status": self.status.value,
            "timestamp": self.timestamp.isoformat(),
            "latency_ms": self.latency_ms,
            "details": self.details,
            "error_message": self.error_message,
        }

    def is_healthy(self) -> bool:
        """Check if service is fully healthy."""
        return self.status == HealthStatus.HEALTHY


class ElasticsearchHealthChecker:
    """Elasticsearch connectivity and health checker."""

    def __init__(self, es_client: Any | None = None):
        """Initialize Elasticsearch health checker.

        Args:
            es_client: Optional pre-configured Elasticsearch client instance.
                      If None, will attempt to use environment credentials.

        """
        self.es_client = es_client
        self._client_instance = None

    def _get_es_client(self) -> Any:
        """Get or create Elasticsearch client instance."""
        if self.es_client is not None:
            return self.es_client

        if self._client_instance is not None:
            return self._client_instance

        from pat2vec.pat2vec_search.cogstack_search_methods import (
            CogStackSearchMethods,
        )

        self._client_instance = CogStackSearchMethods()
        return self._client_instance

    def check(
        self,
        timeout: float = 5.0,
        check_index_exists: bool = False,
    ) -> HealthCheckResult:
        """Check Elasticsearch health and connectivity.

        Args:
            timeout: Request timeout in seconds
            check_index_exists: Additional check for index existence

        Returns:
            HealthCheckResult with service status

        """
        start_time = time.time()
        es_client = self._get_es_client()

        try:
            ping_start = time.time()
            is_healthy = es_client.ping(timeout=int(timeout))
            latency_ms = (time.time() - ping_start) * 1000

            if not is_healthy:
                return HealthCheckResult(
                    service="elasticsearch",
                    status=HealthStatus.UNHEALTHY,
                    latency_ms=latency_ms,
                    error_message="Elasticsearch cluster unreachable",
                    details={"timeout_sec": timeout},
                )

            cluster_info = es_client.cluster.info()

            details = {
                "cluster_name": cluster_info.get("cluster_name", "unknown"),
                "version": cluster_info.get("version", {}).get(
                    "number",
                    "unknown",
                ),
                "num_nodes": cluster_info.get("number_of_nodes", 0),
                "active_primary_shards": cluster_info.get(
                    "active_primary_shards",
                    0,
                ),
            }

            if check_index_exists:
                index_status = self._check_indices(es_client)
                details["indices"] = index_status

            total_latency = (time.time() - start_time) * 1000
            return HealthCheckResult(
                service="elasticsearch",
                status=HealthStatus.HEALTHY,
                latency_ms=total_latency,
                details=details,
            )

        except Exception as e:
            total_latency = (time.time() - start_time) * 1000
            return HealthCheckResult(
                service="elasticsearch",
                status=HealthStatus.UNHEALTHY,
                latency_ms=total_latency,
                error_message=str(e),
                details={
                    "operation": (
                        "cluster.info" if not check_index_exists else "index.check"
                    ),
                },
            )

    def _check_indices(self, es_client: Any) -> dict[str, bool]:
        """Check if required indices exist."""
        index_patterns = [
            "*pat2vec*",
            "*cogstack*",
            "*epic*",
        ]
        results = {}
        for pattern in index_patterns:
            try:
                exists = es_client.indices.exists(index=pattern.replace("*", "_all"))
                results[pattern] = exists
            except Exception as e:
                results[pattern] = False
                results[f"{pattern}_error"] = str(e)
        return results


class DatabaseHealthChecker:
    """Database connectivity and health checker."""

    def __init__(self, db_connection_string: str | None = None):
        """Initialize database health checker.

        Args:
            db_connection_string: Optional database connection string.
                                  If None, will attempt to use environment variable.

        """
        self.db_connection_string = db_connection_string
        self._engine = None

    def _get_engine(self) -> Any:
        """Get or create SQLAlchemy engine instance."""
        if self._engine is not None:
            return self._engine

        from sqlalchemy import create_engine
        from sqlalchemy.pool import QueuePool

        connection_string = (
            self.db_connection_string
            or os.environ.get("PAT2VEC_DB_CONNECTION_STRING")
            or "sqlite:///:memory:"
        )

        self._engine = create_engine(
            connection_string,
            poolclass=QueuePool,
            pool_size=5,
            max_overflow=10,
        )
        return self._engine

    def check(self, timeout: int = 5) -> HealthCheckResult:
        """Check database connectivity.

        Args:
            timeout: Connection timeout in seconds (not used for SQLite)

        Returns:
            HealthCheckResult with service status

        """
        start_time = time.time()
        engine = self._get_engine()

        try:
            connection_start = time.time()
            with engine.connect() as conn:
                result = conn.execute("SELECT 1")
                result.fetchone()
                connection_latency = (time.time() - connection_start) * 1000

            total_latency = (time.time() - start_time) * 1000
            return HealthCheckResult(
                service="database",
                status=HealthStatus.HEALTHY,
                latency_ms=total_latency,
                details={
                    "connection_string": self._mask_connection_string(),
                    "latency_ms": connection_latency,
                    "pool_size": (
                        engine.pool.size() if hasattr(engine, "pool") else None
                    ),
                },
            )

        except Exception as e:
            total_latency = (time.time() - start_time) * 1000
            return HealthCheckResult(
                service="database",
                status=HealthStatus.UNHEALTHY,
                latency_ms=total_latency,
                error_message=str(e),
                details={
                    "operation": "connection.test",
                    "timeout_sec": timeout,
                },
            )

    def _mask_connection_string(self) -> str:
        """Mask sensitive information from connection string."""
        conn_str = self.db_connection_string or os.environ.get(
            "PAT2VEC_DB_CONNECTION_STRING",
            "",
        )
        if not conn_str:
            return "not_configured"

        if "postgresql://" in conn_str or "mysql://" in conn_str:
            parts = conn_str.split("://")
            if len(parts) == 2:
                auth_and_rest = parts[1]
                if "@" in auth_and_rest:
                    auth, rest = auth_and_rest.split("@", 1)
                    username = auth.split(":")[0] if ":" in auth else "user"
                    return f"{parts[0]}://{username}:****@{rest}"
        return conn_str


class HealthCheckManager:
    """Manages health checks for all services."""

    def __init__(
        self,
        es_client: Any | None = None,
        db_connection_string: str | None = None,
    ):
        """Initialize health check manager.

        Args:
            es_client: Optional pre-configured Elasticsearch client
            db_connection_string: Optional database connection string

        """
        self.es_checker = ElasticsearchHealthChecker(es_client)
        self.db_checker = DatabaseHealthChecker(db_connection_string)

    def check_all(
        self,
        timeout: float = 5.0,
        check_indices: bool = False,
    ) -> list[HealthCheckResult]:
        """Run all health checks.

        Args:
            timeout: Request timeout in seconds for each service
            check_indices: Whether to check index existence (Elasticsearch)

        Returns:
            List of HealthCheckResult objects for all services

        """
        results = []

        es_result = self.es_checker.check(
            timeout=timeout,
            check_index_exists=check_indices,
        )
        results.append(es_result)

        db_result = self.db_checker.check(timeout=int(timeout))
        results.append(db_result)

        return results

    def get_overall_status(self) -> tuple[HealthStatus, list[str]]:
        """Determine overall system health status.

        Returns:
            Tuple of (overall status, list of service issues)

        """
        results = self.check_all()
        issues = []

        for result in results:
            if not result.is_healthy():
                issues.append(
                    f"{result.service}: {result.error_message or 'unhealthy'}",
                )

        if not issues:
            return HealthStatus.HEALTHY, []
        if all(
            r.status == HealthStatus.DEGRADED for r in results if not r.is_healthy()
        ):
            return HealthStatus.DEGRADED, issues
        return HealthStatus.UNHEALTHY, issues


def health_endpoint(
    es_client: Any | None = None,
    db_connection_string: str | None = None,
) -> dict[str, Any]:
    """Generate comprehensive health check response for API endpoints.

    Args:
        es_client: Optional pre-configured Elasticsearch client
        db_connection_string: Optional database connection string

    Returns:
        Dictionary suitable for JSON API response

    """
    manager = HealthCheckManager(es_client, db_connection_string)
    results = manager.check_all()

    overall_status, issues = manager.get_overall_status()

    return {
        "status": overall_status.value,
        "timestamp": datetime.now().isoformat(),
        "services": {r.service: r.to_dict() for r in results},
        "issues": issues or None,
    }
