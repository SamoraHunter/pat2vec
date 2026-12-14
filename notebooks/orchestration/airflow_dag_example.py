"""Airflow DAG template for pat2vec batch processing.

This example shows how to integrate pat2vec with Apache Airflow using:
- TaskFlow API for clean dependency management
- XCom for passing patient IDs between tasks
- BashOperator for CLI-based execution (alternative to PythonOperator)

Requirements:
    pip install apache-airflow pandas pat2vec
"""

from datetime import datetime, timedelta
from os import environ
from pathlib import Path

import pandas as pd
from airflow.sdk import dag, task
from airflow.utils.email import send_email

# Import pat2vec orchestration module
try:
    from pat2vec.orchestration import export_result_json, run_batch
except ImportError as e:
    error_msg = "pat2vec must be installed. Run: pip install pat2vec"
    raise type(e)(error_msg) from e


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="pat2vec_cohort_extraction",
    default_args=DEFAULT_ARGS,
    description="Extract patient feature vectors from EHR data using pat2vec",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["pat2vec", "cohort-extraction"],
)
def create_pat2vec_dag():
    """Create Airflow DAG for pat2vec cohort extraction.

    This DAG demonstrates:
    - Parallel patient batch processing
    - Resumption support (skips already processed patients)
    - Health checks before execution
    - Notification on completion/failure
    """

    @task
    def load_config(config_path: str) -> dict:
        """Load pat2vec configuration from file.

        Args:
            config_path: Path to YAML/JSON config file

        Returns:
            Configuration dictionary

        """
        import yaml

        with open(config_path) as f:
            return yaml.safe_load(f)

    @task
    def get_patient_list(
        db_connection_str: str,
        cohort_query: str,
        already_processed_path: str | None = None,
    ) -> list[str]:
        """Retrieve patient list from database.

        Args:
            db_connection_str: Database connection string (PostgreSQL/MySQL)
            cohort_query: SQL query to retrieve eligible patients
            already_processed_path: Optional CSV with previously processed patient IDs

        Returns:
            List of patient IDs to process

        """
        df = pd.read_sql(cohort_query, con=db_connection_str)

        if already_processed_path and Path(already_processed_path).exists():
            processed_df = pd.read_csv(already_processed_path)
            previously_processed = set(processed_df["patient_id"].tolist())
            df = df[~df["patient_id"].isin(previously_processed)]
            print(
                f"Filtering {len(previously_processed)} previously processed patients",
            )

        return df["patient_id"].tolist()

    @task
    def split_into_batches(patient_ids: list[str], batch_size: int) -> list[list[str]]:
        """Split patient list into batches for parallel processing.

        Args:
            patient_ids: Full list of patient IDs
            batch_size: Number of patients per batch

        Returns:
            List of patient ID batches

        """
        batches = [
            patient_ids[i : i + batch_size]
            for i in range(0, len(patient_ids), batch_size)
        ]
        print(f"Created {len(batches)} batches of size ~{batch_size}")
        return batches

    @task(map_index_template="patient_batch_{{idx}}")
    def process_patient_batch(
        patient_ids: list[str],
        config: dict,
        batch_index: int,
        output_dir: str,
    ) -> dict:
        """Process a single batch of patients.

        Args:
            patient_ids: List of patient IDs in this batch
            config: pat2vec configuration dictionary
            batch_index: Index of this batch (for naming)
            output_dir: Directory to save results

        Returns:
            Result dictionary with processing stats

        """
        from pat2vec.util.config_pat2vec import config_class

        config_obj = config_class(**config)

        result = run_batch(
            config_obj=config_obj,
            patient_batches=[patient_ids],
        )

        output_path = Path(output_dir) / f"batch_{batch_index}_result.json"
        export_result_json(result, str(output_path))

        return {
            "batch_index": batch_index,
            "patients_processed": result["total_processed"],
            "Patients_failed": result["total_errors"],
            "output_file": str(output_path),
        }

    @task
    def aggregate_results(batch_results: list[dict]) -> dict:
        """Aggregate results from all batches.

        Args:
            batch_results: List of individual batch result dictionaries

        Returns:
            Aggregated summary dictionary

        """
        total_processed = sum(r.get("patients_processed", 0) for r in batch_results)
        total_errors = sum(r.get("patients_failed", 0) for r in batch_results)

        return {
            "total_batches": len(batch_results),
            "total_patients_processed": total_processed,
            "total_patients_failed": total_errors,
            "success_rate": (
                total_processed / (total_processed + total_errors)
                if (total_processed + total_errors) > 0
                else 0.0
            ),
        }

    @task
    def send_completion_email(
        summary: dict,
        config: dict,
        dag_run_context: dict,
    ) -> None:
        """Send email notification on DAG completion.

        Args:
            summary: Aggregated results dictionary
            config: Original configuration used
            dag_run_context: Airflow DAG run metadata

        """
        subject = (
            f"pat2vec Cohort Extraction Complete: {summary['success_rate']:.1%} success"
        )

        body = f"""
        pat2vec Cohort Extraction Summary
        =================================

        DAG Run: {dag_run_context.get("run_id", "N/A")}
        Start Time: {dag_run_context.get("execution_date", "N/A")}

        Results:
        - Total Batches: {summary["total_batches"]}
        - Patients Processed: {summary["total_patients_processed"]}
        - Patients Failed: {summary["total_patients_failed"]}
        - Success Rate: {summary["success_rate"]:.1%}

        Configuration:
        - Data Source: {config.get("es_index", "N/A")}
        - Time Window: {config.get("time_window_days", "N/A")} days
        - Features: {len(config.get("main_options", {}))} enabled

        Output Directory: {config.get("current_pat_lines_path", "N/A")}

        View detailed logs in Airflow UI.
        """

        send_email(
            to=environ.get("EMAIL_RECIPIENTS", "data-team@example.com").split(","),
            subject=subject,
            html_content=body,
        )

    config = load_config(
        config_path=environ.get("PAT2VEC_CONFIG_PATH", "pat2vec_config.yaml"),
    )
    patient_ids = get_patient_list(
        db_connection_str=environ.get(
            "DB_CONNECTION_STRING",
            "postgres://user:pass@localhost:5432/cohorts",
        ),
        cohort_query=(
            "SELECT patient_id FROM treatment_documents "
            "WHERE extraction_date IS NULL LIMIT 1000"
        ),
        already_processed_path=environ.get(
            "ALREADY_PROCESSED_PATH",
            "processed_patients.csv",
        ),
    )
    batches = split_into_batches(patient_ids=patient_ids, batch_size=10)
    results = process_patient_batch.map(
        patient_ids=batches,
        config=[config] * len(batches),
        batch_index=list(range(len(batches))),
        output_dir=[environ.get("PAT2VEC_OUTPUT_DIR", "./pat2vec_output")]
        * len(batches),
    )
    summary = aggregate_results(batch_results=results)
    send_completion_email(
        summary=summary,
        config=config,
        dag_run_context="{{ dag_run }}",
    )


dag_instance = create_pat2vec_dag()
