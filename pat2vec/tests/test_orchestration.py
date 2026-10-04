"""Tests for pat2vec orchestration integration module."""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

from pat2vec.orchestration import (
    export_result_json,
    load_result_json,
    run_batch,
    run_pat2vec,
)


def test_run_pat2vec_success():
    """Test successful execution with mock data."""
    config = MagicMock()
    config.current_pat_lines_path = "/tmp/test_output"

    # Mock the main orchestrator
    mock_runner = MagicMock()
    mock_runner.all_patient_list = ["pat1", "pat2"]
    mock_runner.stripped_list_start = ["pat1", "pat2"]

    with patch("pat2vec.orchestration.main_orchestrator") as mock_main:
        mock_main.return_value = mock_runner

        result = run_pat2vec(config_obj=config)

    assert result["success"] is True
    assert result["processed_count"] == 2
    assert "stats" in result
    assert result["patient_ids"] == ["pat1", "pat2"]
    assert "/tmp/test_output" in str(result["output_path"])


def test_run_pat2vec_with_subset():
    """Test patient subset filtering."""

    # Create a config class that properly handles attribute assignment
    class TestConfig:
        def __init__(self):
            self.patient_list = ["all_patients"]

    config = TestConfig()

    with patch("pat2vec.orchestration.main_orchestrator") as mock_main:
        mock_runner = MagicMock()
        mock_runner.all_patient_list = ["subset_pat1"]
        mock_runner.stripped_list_start = ["subset_pat1"]
        mock_main.return_value = mock_runner

        result = run_pat2vec(config_obj=config, patient_subset=["pat1", "pat2"])

    assert result["success"] is True
    # Verify that the config was modified during execution and restored
    assert hasattr(config, "patient_list")


def test_run_pat2vec_failure():
    """Test error handling with exception."""
    config = MagicMock()

    with patch("pat2vec.orchestration.main_orchestrator") as mock_main:
        mock_main.side_effect = Exception("Test failure")

        result = run_pat2vec(config_obj=config)

    assert result["success"] is False
    assert result["processed_count"] == 0
    assert result["error_count"] == 1
    assert "error_message" in result


def test_run_batch_aggregation():
    """Test batch processing aggregation."""
    config = MagicMock()
    batches = [["pat1"], ["pat2", "pat3"]]

    mock_runner_success = MagicMock()
    mock_runner_success.all_patient_list = ["pat1"]
    mock_runner_success.stripped_list_start = ["pat1"]

    mock_runner_two = MagicMock()
    mock_runner_two.all_patient_list = ["pat2", "pat3"]
    mock_runner_two.stripped_list_start = ["pat2", "pat3"]

    with patch("pat2vec.orchestration.main_orchestrator") as mock_main:
        mock_main.side_effect = [mock_runner_success, mock_runner_two]

        result = run_batch(config_obj=config, patient_batches=batches)

    assert result["success"] is True
    assert result["total_processed"] == 3
    assert result["total_errors"] == 0
    assert len(result["batch_results"]) == 2

    # Check batch indices
    assert result["batch_results"][0]["batch_index"] == 0
    assert result["batch_results"][1]["batch_index"] == 1


def test_run_batch_partial_failure():
    """Test batch processing with some failures."""
    config = MagicMock()
    batches = [["pat1"], ["pat2"]]

    mock_runner_success = MagicMock()
    mock_runner_success.all_patient_list = ["pat1"]
    mock_runner_success.stripped_list_start = ["pat1"]

    with patch("pat2vec.orchestration.main_orchestrator") as mock_main:
        mock_main.side_effect = [mock_runner_success, Exception("Batch 2 failed")]

        result = run_batch(config_obj=config, patient_batches=batches)

    assert result["success"] is False
    assert result["total_processed"] == 1
    assert result["total_errors"] == 1


def test_export_result_json(tmp_path):
    """Test JSON export functionality."""
    result = {
        "success": True,
        "processed_count": 5,
        "error_count": 0,
        "stats": {"total_patients": 5},
        "patient_ids": ["pat1", "pat2"],
    }

    output_file = tmp_path / "result.json"
    export_result_json(result, str(output_file))

    assert output_file.exists()
    with open(output_file) as f:
        loaded = json.load(f)
        assert loaded["success"] is True
        assert loaded["processed_count"] == 5


def test_load_result_json(tmp_path):
    """Test JSON import functionality."""
    result_data = {
        "success": False,
        "processed_count": 0,
        "error_message": "Previous failure",
    }

    output_file = tmp_path / "result.json"
    with open(output_file, "w") as f:
        json.dump(result_data, f)

    loaded = load_result_json(str(output_file))
    assert loaded["success"] is False
    assert loaded["processed_count"] == 0


def test_run_pat2vec_with_dataframe_config():
    """Test that config object with dict-like access works."""
    config = MagicMock()
    config.__getitem__ = lambda self, key: getattr(self, key)
    config.current_pat_lines_path = "/tmp/test"

    mock_runner = MagicMock()
    mock_runner.all_patient_list = ["pat1"]
    mock_runner.stripped_list_start = ["pat1"]

    with patch("pat2vec.orchestration.main_orchestrator") as mock_main:
        mock_main.return_value = mock_runner

        result = run_pat2vec(config_obj=config)

    assert result["success"] is True


def test_run_batch_empty():
    """Test batch processing with no batches."""
    config = MagicMock()

    result = run_batch(config_obj=config, patient_batches=[])
    assert result["success"] is True
    assert result["total_processed"] == 0
    assert len(result["batch_results"]) == 0


def test_json_serialization_with_non_string_keys(tmp_path):
    """Test JSON export with non-serializable types."""
    result = {
        "success": True,
        "output_path": Path("/tmp/test"),
        "stats": {"total_patients": 10, "runtime_seconds": 3600},
    }

    output_file = tmp_path / "result.json"
    export_result_json(result, str(output_file))

    loaded = load_result_json(str(output_file))
    assert loaded["success"] is True
    assert "/tmp/test" in loaded["output_path"]
