"""Orchestration support for external task runners (Airflow, Prefect).

This module provides wrappers around pat2vec's main orchestrator to produce
structured results suitable for external workflow management systems.

Example (Airflow):
    >>> from pat2vec.orchestration import run_pat2vec, export_result_json
    >>>
    >>> def process_batch_dag(patient_ids: list[str], config_path: str):
    ...     config = load_config(config_path)
    ...     result = run_pat2vec(config, patient_subset=patient_ids)
    ...     export_result_json(result, "/tmp/pat2vec_result.json")
    ...     return result

Example (Prefect):
    >>> from prefect import task
    >>> from pat2vec.orchestration import run_pat2vec
    >>>
    >>> @task
    ... def process_patient_batch(patient_ids: list[str], config: dict):
    ...     result = run_pat2vec(config, patient_subset=patient_ids)
    ...     return result["processed_count"]

"""

import json
from pathlib import Path
from typing import Any

try:
    from typing import TypedDict
except ImportError:
    from typing_extensions import TypedDict


class OrchestrationResult(TypedDict):
    """Typing for orchestration result dictionary."""

    success: bool
    processed_count: int
    error_count: int
    stats: dict[str, Any]
    output_path: str | None
    patient_ids: list[str]


from pat2vec.main_pat2vec import main as main_orchestrator


def run_pat2vec(
    config_obj: Any,
    patient_subset: list[str] | None = None,
) -> OrchestrationResult:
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

        stats = {
            "total_patients": len(runner.all_patient_list),
            "patients_processed": (
                len(runner.stripped_list_start)
                if hasattr(runner, "stripped_list_start")
                else 0
            ),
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


def export_result_json(result: dict, output_path: str) -> None:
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


def load_result_json(output_path: str) -> dict:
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


__all__ = [
    "export_result_json",
    "load_result_json",
    "run_batch",
    "run_pat2vec",
]
