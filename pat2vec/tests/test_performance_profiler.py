"""Tests for pat2vec.performance.profiler module."""

import time

from pat2vec.performance.profiler import (
    BatchProfileResult,
    PerformanceProfiler,
    ProfileResult,
    time_batch,
    time_function,
)


class TestPerformanceProfiler:
    """Tests for PerformanceProfiler class."""

    def test_profiler_initialization(self):
        """Test profiler initializes with default output directory."""
        profiler = PerformanceProfiler()

        assert profiler.output_dir.name == "profile_results"
        assert len(profiler.function_names) == 0
        assert len(profiler.batch_names) == 0

    def test_profile_function_decorator(self):
        """Test profile_function decorator works correctly."""
        profiler = PerformanceProfiler()

        @profiler.profile_function("sample_func")
        def sample_func(x: int, y: int = 5) -> int:
            time.sleep(0.01)
            return x + y

        result = sample_func(3, 7)

        assert result == 10
        assert "sample_func" in profiler.function_names

    def test_profile_function_multiple_calls(self):
        """Test profile tracks multiple function calls."""
        profiler = PerformanceProfiler()

        @profiler.profile_function("multiply")
        def multiply(a: int, b: int) -> int:
            return a * b

        for i in range(5):
            multiply(i, 2)

        result = profiler.get_profile("multiply")
        assert result is not None
        assert result.call_count == 5
        assert result.per_call_time_seconds > 0

    def test_batch_profile_decorator(self):
        """Test batch profile decorator works with patient IDs."""
        profiler = PerformanceProfiler()

        @profiler.profile_batch(
            "extract_batch",
            patient_ids=["patient1", "patient2", "patient3"],
        )
        def extract_features(patient_ids: list[str]) -> dict:
            time.sleep(0.005)
            return {"patients": len(patient_ids)}

        result = extract_features(["p1", "p2", "p3"])

        assert result["patients"] == 3

        batch_result = profiler.get_batch_profile("extract_batch")
        assert batch_result is not None
        assert batch_result.patient_count == 3
        assert batch_result.time_per_patient_seconds > 0

    def test_get_profile_returns_none_for_unknown(self):
        """Test get_profile returns None for unknown function."""
        profiler = PerformanceProfiler()

        result = profiler.get_profile("nonexistent")

        assert result is None

    def test_clear_resets_profiles(self):
        """Test clear removes all profile data."""
        profiler = PerformanceProfiler()

        @profiler.profile_function("test")
        def sample() -> None:
            pass

        sample()
        profiler.clear()

        assert len(profiler.function_names) == 0
        assert len(profiler.batch_names) == 0

    def test_export_results_creates_json(self, tmp_path):
        """Test export_results creates JSON file."""
        profiler = PerformanceProfiler(output_dir=str(tmp_path))

        @profiler.profile_function("test_fn")
        def sample() -> None:
            pass

        sample()

        result_path = profiler.export_results("test_report.json")

        assert result_path.exists()
        assert result_path.name == "test_report.json"

    def test_export_csv_creates_file(self, tmp_path):
        """Test export_csv creates CSV file."""
        profiler = PerformanceProfiler(output_dir=str(tmp_path))

        @profiler.profile_function("csv_test")
        def sample() -> None:
            pass

        sample()

        result_path = profiler.export_csv("test_metrics.csv")

        assert result_path.exists()
        assert result_path.name == "test_metrics.csv"

    def test_time_function_decorator(self, caplog):
        """Test time_function decorator logs execution time."""

        @time_function
        def sample_func() -> str:
            time.sleep(0.01)
            return "done"

        result = sample_func()

        assert result == "done"
        assert "sample_func() executed in" in caplog.text

    def test_time_batch_decorator(self, caplog):
        """Test time_batch decorator logs batch metrics."""

        @time_batch("feature_extraction")
        def extract_batch(patient_ids: list[str]) -> int:
            time.sleep(0.01)
            return len(patient_ids)

        result = extract_batch(["p1", "p2", "p3"])

        assert result == 3
        assert "feature_extraction batch processing:" in caplog.text


class TestProfileResultDataclasses:
    """Tests for ProfileResult and BatchProfileResult dataclasses."""

    def test_profile_result_to_dict(self):
        """Test ProfileResult.to_dict produces correct output."""
        result = ProfileResult(
            function_name="test",
            total_time_seconds=1.5,
            per_call_time_seconds=0.5,
            call_count=3,
        )

        d = result.to_dict()

        assert d["function_name"] == "test"
        assert d["total_time_seconds"] == 1.5
        assert d["per_call_time_seconds"] == 0.5
        assert d["call_count"] == 3
        assert "timestamp" in d

    def test_batch_profile_result_to_dict(self):
        """Test BatchProfileResult.to_dict includes patient metrics."""
        result = BatchProfileResult(
            function_name="batch_test",
            total_time_seconds=2.0,
            per_call_time_seconds=1.0,
            call_count=2,
            patient_count=10,
            time_per_patient_seconds=0.2,
        )

        d = result.to_dict()

        assert d["patient_count"] == 10
        assert d["time_per_patient_seconds"] == 0.2


class TestIntegration:
    """Integration tests for performance profiler with real workflows."""

    def test_end_to_end_workflow_profile(self, tmp_path):
        """Test profiler works with simulated workflow."""
        profiler = PerformanceProfiler(output_dir=str(tmp_path))

        @profiler.profile_function("patient_extraction")
        def extract_patient_data(patient_id: str) -> dict:
            time.sleep(0.005)
            return {"id": patient_id, "features": 42}

        @profiler.profile_batch(
            "cohort_extraction",
            total_patients=5,
        )
        def process_cohort() -> list[dict]:
            results = []
            for i in range(5):
                result = extract_patient_data(f"patient_{i}")
                results.append(result)
            return results

        cohort_result = process_cohort()

        assert len(cohort_result) == 5
        assert "patient_extraction" in profiler.function_names
        assert "cohort_extraction" in profiler.batch_names

        extraction_time = profiler.get_profile("patient_extraction")
        assert extraction_time is not None
        assert extraction_time.call_count >= 5
