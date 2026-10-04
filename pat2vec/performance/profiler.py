"""Performance profiling utilities for pat2vec.

Provides:
- Function-level timing and call count tracking
- Batch processing metrics (per-patient performance)
- Baseline comparison for regression detection
- Export to JSON/CSV for analysis

Usage example:
    from pat2vec.performance.profiler import PerformanceProfiler

    profiler = PerformanceProfiler()

    @profiler.profile_function("feature_extraction")
    def extract_features(patient_id):
        # ... extraction logic
        pass

    result = profiler.get_profile("feature_extraction")
    _logger.info(f"Time per call: {result.per_call_time_seconds:.4f}s")
"""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

_logger = logging.getLogger(__name__)


@dataclass
class ProfileResult:
    """Result of a performance profile run."""

    function_name: str
    total_time_seconds: float
    per_call_time_seconds: float
    call_count: int
    timestamp: str = field(default_factory=lambda: datetime.now().isoformat())

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for serialization."""
        return {
            "function_name": self.function_name,
            "total_time_seconds": self.total_time_seconds,
            "per_call_time_seconds": self.per_call_time_seconds,
            "call_count": self.call_count,
            "timestamp": self.timestamp,
        }


@dataclass
class BatchProfileResult(ProfileResult):
    """Profile result for batch operations with per-patient metrics."""

    patient_count: int = 0
    time_per_patient_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary including patient metrics."""
        data = super().to_dict()
        data.update(
            {
                "patient_count": self.patient_count,
                "time_per_patient_seconds": self.time_per_patient_seconds,
            },
        )
        return data


class PerformanceProfiler:
    """Performance profiler for pat2vec workflows.

    Provides:
    - Function-level timing and call count tracking
    - Batch processing metrics (per-patient performance)
    - Baseline comparison for regression detection
    - Export to JSON/CSV for analysis

    Usage example:
        profiler = PerformanceProfiler()

        @profiler.profile_function("feature_extraction")
        def extract_features(patient_id):
            # ... extraction logic
            pass

        result = profiler.get_profile("feature_extraction")
        _logger.info(f"Time per call: {result.per_call_time_seconds:.4f}s")
    """

    def __init__(self, output_dir: str = "profile_results"):
        """Initialize profiler with output directory.

        Args:
            output_dir: Directory to store profile results

        """
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

        self._profiles: dict[str, ProfileResult] = {}
        self._batch_profiles: dict[str, BatchProfileResult] = {}
        self._pr: cProfile.Profile | None = None

    def profile_function(self, name: str) -> Callable:
        """Decorator to profile a function.

        Args:
            name: Unique identifier for this profile

        Returns:
            Decorated function that gets_profiled

        """

        def decorator(func: Callable) -> Callable:
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                start_time = time.perf_counter()
                result = func(*args, **kwargs)
                elapsed = time.perf_counter() - start_time

                if name not in self._profiles:
                    self._profiles[name] = ProfileResult(
                        function_name=name,
                        total_time_seconds=elapsed,
                        per_call_time_seconds=elapsed,
                        call_count=1,
                    )
                else:
                    existing = self._profiles[name]
                    existing.total_time_seconds += elapsed
                    existing.call_count += 1
                    existing.per_call_time_seconds = (
                        existing.total_time_seconds / existing.call_count
                    )

                return result

            wrapper.__name__ = func.__name__
            wrapper.__doc__ = func.__doc__
            return wrapper

        return decorator

    def profile_batch(
        self,
        name: str,
        patient_ids: list[str] | None = None,
        total_patients: int | None = None,
    ) -> Callable:
        """Decorator to profile batch operations with per-patient metrics.

        Args:
            name: Unique identifier for this batch profile
            patient_ids: Optional list of patient IDs for detailed tracking
            total_patients: Total patient count (required if patient_ids not provided)

        Returns:
            Decorated function that profiles batch operations

        """

        def decorator(func: Callable) -> Callable:
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                start_time = time.perf_counter()
                result = func(*args, **kwargs)
                elapsed = time.perf_counter() - start_time

                patient_count = len(patient_ids) if patient_ids else total_patients or 1

                if name not in self._batch_profiles:
                    self._batch_profiles[name] = BatchProfileResult(
                        function_name=name,
                        total_time_seconds=elapsed,
                        per_call_time_seconds=elapsed,
                        call_count=1,
                        patient_count=patient_count,
                        time_per_patient_seconds=elapsed / max(patient_count, 1),
                    )
                else:
                    existing = self._batch_profiles[name]
                    existing.total_time_seconds += elapsed
                    existing.call_count += 1
                    existing.per_call_time_seconds = (
                        existing.total_time_seconds / existing.call_count
                    )
                    existing.time_per_patient_seconds = (
                        existing.total_time_seconds / max(patient_count, 1)
                    )

                return result

            wrapper.__name__ = func.__name__
            wrapper.__doc__ = func.__doc__
            return wrapper

        return decorator

    def profile_method(self, name: str) -> Callable:
        """Decorator to profile class instance methods.

        Args:
            name: Unique identifier for this profile

        Returns:
            Decorator for instance methods

        """

        def decorator(func: Callable) -> Callable:
            def wrapper(instance: Any, *args: Any, **kwargs: Any) -> Any:
                start_time = time.perf_counter()
                result = func(instance, *args, **kwargs)
                elapsed = time.perf_counter() - start_time

                full_name = f"{instance.__class__.__name__}.{name}"

                if full_name not in self._profiles:
                    self._profiles[full_name] = ProfileResult(
                        function_name=full_name,
                        total_time_seconds=elapsed,
                        per_call_time_seconds=elapsed,
                        call_count=1,
                    )
                else:
                    existing = self._profiles[full_name]
                    existing.total_time_seconds += elapsed
                    existing.call_count += 1
                    existing.per_call_time_seconds = (
                        existing.total_time_seconds / existing.call_count
                    )

                return result

            wrapper.__name__ = func.__name__
            wrapper.__doc__ = func.__doc__
            return wrapper

        return decorator

    def get_profile(self, name: str) -> ProfileResult | None:
        """Get profile result by name.

        Args:
            name: Profile identifier

        Returns:
            ProfileResult if exists, else None

        """
        return self._profiles.get(name)

    def get_batch_profile(self, name: str) -> BatchProfileResult | None:
        """Get batch profile result by name.

        Args:
            name: Profile identifier

        Returns:
            BatchProfileResult if exists, else None

        """
        return self._batch_profiles.get(name)

    def export_results(self, filename: str = "performance_report.json") -> Path:
        """Export all profiles to JSON file.

        Args:
            filename: Output filename (default: performance_report.json)

        Returns:
            Path to exported file

        """
        import json

        report = {
            "generated_at": datetime.now().isoformat(),
            "function_profiles": {
                name: result.to_dict() for name, result in self._profiles.items()
            },
            "batch_profiles": {
                name: result.to_dict() for name, result in self._batch_profiles.items()
            },
        }

        filepath = self.output_dir / filename
        with open(filepath, "w") as f:
            json.dump(report, f, indent=2)

        return filepath

    def export_csv(self, filename: str = "performance_metrics.csv") -> Path:
        """Export profiles to CSV for analysis.

        Args:
            filename: Output filename (default: performance_metrics.csv)

        Returns:
            Path to exported file

        """
        import csv

        filepath = self.output_dir / filename
        with open(filepath, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(
                [
                    "name",
                    "total_time_seconds",
                    "per_call_time_seconds",
                    "call_count",
                    "timestamp",
                ],
            )

            for result in self._profiles.values():
                d = result.to_dict()
                writer.writerow(
                    [
                        d["function_name"],
                        d["total_time_seconds"],
                        d["per_call_time_seconds"],
                        d["call_count"],
                        d["timestamp"],
                    ],
                )

            for _, result in self._batch_profiles.values():
                d = result.to_dict()
                writer.writerow(
                    [
                        d["function_name"],
                        d["total_time_seconds"],
                        d["per_call_time_seconds"],
                        d["call_count"],
                        d["timestamp"],
                    ],
                )

        return filepath

    def clear(self) -> None:
        """Clear all profile data."""
        self._profiles.clear()
        self._batch_profiles.clear()

    @property
    def function_names(self) -> list[str]:
        """List all profiled function names."""
        return list(self._profiles.keys())

    @property
    def batch_names(self) -> list[str]:
        """List all profiled batch operation names."""
        return list(self._batch_profiles.keys())


@dataclass
class TimeResult:
    """Simple timing result."""

    function_name: str
    elapsed_seconds: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "function_name": self.function_name,
            "elapsed_seconds": self.elapsed_seconds,
        }


def time_function(func: Callable) -> Callable:
    """Simple decorator to measure and log function execution time.

    Usage:
        @time_function
        def my_function():
            # ... code
            pass
    """

    def wrapper(*args: Any, **kwargs: Any) -> Any:
        start = time.perf_counter()
        result = func(*args, **kwargs)
        elapsed = time.perf_counter() - start
        _logger.info(f"{func.__name__}() executed in {elapsed:.4f}s")
        return result

    wrapper.__name__ = func.__name__
    wrapper.__doc__ = func.__doc__
    return wrapper


def time_batch(context: str = "") -> Callable:
    """Decorator to measure and log batch operation performance.

    Args:
        context: Optional context string for logging

    Usage:
        @time_batch("feature_extraction")
        def extract_features(patient_ids):
            # ... batch processing
            pass

    """

    def decorator(func: Callable) -> Callable:
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            start = time.perf_counter()
            result = func(*args, **kwargs)
            elapsed = time.perf_counter() - start

            patient_count = len(kwargs.get("patient_ids", []))
            per_patient = elapsed / max(patient_count, 1)

            _logger.info(
                f"{context} batch processing: {elapsed:.4f}s total, "
                f"{per_patient:.4f}s/patient ({patient_count} patients)",
            )
            return result

        wrapper.__name__ = func.__name__
        wrapper.__doc__ = func.__doc__
        return wrapper

    return decorator
