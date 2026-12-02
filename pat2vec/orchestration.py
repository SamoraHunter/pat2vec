"""Pat2vec orchestration utilities for batch processing and result export.

This module provides orchestration wrappers around the main pat2vec pipeline,
enabling structured results suitable for external task runners (Airflow, Prefect)
while maintaining compatibility with CLI and notebook workflows.

Main Functions:
    run_pat2vec: Run feature extraction with structured output
    run_batch: Process multiple patient batches with aggregated results
    export_result_json: Export orchestration result to JSON file
    load_result_json: Load previously exported orchestration result from JSON

Example:
    >>> from pat2vec.util.config_pat2vec import config_class
    >>> from pat2vec.orchestration import run_pat2vec, export_result_json
    >>>
    >>> config = config_class(proj_name="test", start_date=datetime(2020, 1, 1))
    >>> result = run_pat2vec(config, patient_subset=["pat1", "pat2"])
    >>> export_result_json(result, "/tmp/pat2vec_result.json")

Module Variables:
    None

External Dependencies:
    - pat2vec.main_pat2vec: main_orchestrator class for pipeline execution

"""

import json
from pathlib import Path
from typing import Any

from pat2vec.main_pat2vec import main as main_orchestrator


def run_pat2vec(
    config_obj: Any,
    patient_subset: list[str] | None = None,
) -> dict[str, Any]:
    """Run pat2vec feature extraction with structured output for orchestration integration.

    This function wraps the main orchestrator to provide structured results suitable
    for external task runners (Airflow, Prefect) while maintaining backward compatibility
    with existing CLI and notebook workflows.

    Args:
        config_obj: Configuration object (config_class instance or compatible dict-like)
        patient_subset: Optional list of patient IDs to process. If None, processes all patients.
            This enables batch processing where orchestrators split the full cohort into chunks.

    Returns:
        dict with keys:
            - success (bool): True if extraction completed without fatal errors
            - processed_count (int): Number of patients successfully processed
            - error_count (int): Number of patients that failed
            - stats (dict): Processing statistics including timing and throughput
            - output_path (str | None): Path to output directory if file backend used
            - patient_ids (list): List of patient IDs that were processed

    Example:
        >>> config = load_config("path/to/config.yaml")
        >>> result = run_pat2vec(config, patient_subset=["pat1", "pat2", "pat3"])
        >>> print(result["processed_count"])
        3
        >>> if not result["success"]:
        ...     print(f"Errors: {result['error_count']}")

    """
    original_patient_list: str | None = None

    try:
        if patient_subset is not None:
            original_patient_list = getattr(config_obj, "patient_list", None)
            config_obj.patient_list = patient_subset

        runner = main_orchestrator(config_obj=config_obj)

        # Calculate patients actually processed (all_patient_list after filtering)
        actual_processed = len(getattr(runner, "all_patient_list", []) or [])

        stats = {
            "total_patients": actual_processed,
            "patients_processed": actual_processed,
        }

        output_path = None
        if hasattr(config_obj, "current_pat_lines_path"):
            output_path = str(Path(config_obj.current_pat_lines_path).resolve())

        result = {
            "success": True,
            "processed_count": stats["patients_processed"],
            "error_count": 0,
            "stats": stats,
            "output_path": output_path,
            "patient_ids": [str(p) for p in runner.all_patient_list],
        }

    except Exception as e:
        result = {
            "success": False,
            "processed_count": 0,
            "error_count": 1,
            "stats": {"total_patients": 0, "patients_processed": 0},
            "output_path": None,
            "patient_ids": [],
            "error_message": str(e),
        }

    finally:
        if original_patient_list is not None and hasattr(config_obj, "patient_list"):
            config_obj.patient_list = original_patient_list

    return result


def run_batch(
    config_obj: Any,
    patient_batches: list[list[str]],
) -> dict[str, Any]:
    """Process multiple patient batches sequentially with aggregated results.

    This function enables orchestrators to process cohorts in configurable batch sizes
    while aggregating results for monitoring and failure handling.

    Args:
        config_obj: Configuration object (same requirements as run_pat2vec)
        patient_batches: List of patient ID lists, where each inner list is a batch

    Returns:
        dict with aggregated results across all batches:
            - success (bool): True if all batches completed without fatal errors
            - total_processed (int): Total patients processed across all batches
            - total_errors (int): Total errors across all batches
            - batch_results (list): Individual results for each batch

    Example:
        >>> config = load_config("config.yaml")
        >>> batches = [["pat1", "pat2"], ["pat3", "pat4"], ["pat5"]]
        >>> result = run_batch(config, batches)
        >>> print(f"Processed {result['total_processed']} patients")

    """
    batch_results = []
    total_processed = 0
    total_errors = 0
    all_success = True

    for i, batch in enumerate(patient_batches):
        batch_result = run_pat2vec(config_obj=config_obj, patient_subset=batch)

        batch_results.append(
            {
                "batch_index": i,
                **batch_result,
            },
        )

        total_processed += batch_result.get("processed_count", 0)
        total_errors += batch_result.get("error_count", 0)

        if not batch_result.get("success", False):
            all_success = False

    return {
        "success": all_success,
        "total_processed": total_processed,
        "total_errors": total_errors,
        "batch_results": batch_results,
    }


def export_result_json(result: dict[str, Any], output_path: str) -> None:
    """Export orchestration result to JSON file for external tool consumption.

    This function writes structured results to a JSON file that can be read by
    orchestrators (Airflow XCom, Prefect states) or downstream processes.

    Args:
        result: Dictionary from run_pat2vec() or run_batch()
        output_path: Path to output JSON file

    Example:
        >>> result = run_pat2vec(config)
        >>> export_result_json(result, "/tmp/pat2vec_result.json")

    """
    with open(output_path, "w") as f:
        json.dump(result, f, indent=2, default=str)


def load_result_json(output_path: str) -> dict[str, Any]:
    """Load previously exported orchestration result from JSON file.

    Args:
        output_path: Path to JSON file created by export_result_json()

    Returns:
        Dictionary with orchestration results

    Example:
        >>> result = load_result_json("/tmp/pat2vec_result.json")
        >>> print(f"Previously processed: {result['processed_count']}")

    """
    with open(output_path) as f:
        return json.load(f)
