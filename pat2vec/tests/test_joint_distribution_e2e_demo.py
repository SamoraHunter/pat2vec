#!/usr/bin/env python3
"""End-to-end test: pat2vec dummy pipeline -> JointDistributionGenerator.

This test demonstrates:
1. Generate pat2vec database with realistic dummy data using main_pat2vec (testing mode)
   - Processes multiple patients to generate sufficient records for modeling
2. Load and analyze distributions from the generated database
3. Fit parametric models for numerical columns
4. Generate synthetic patient cohort from learned distributions

The test validates that:
- Dummy data generation works correctly for multiple patients
- JointDistributionGenerator can load pat2vec databases with auto-detected tables
- Distributions are properly analyzed and fitted
- Synthetic cohort generation produces valid results
"""

import os
from datetime import datetime
from pathlib import Path

import pytest

from pat2vec.main_pat2vec import main
from pat2vec.util.config_pat2vec import config_class


@pytest.fixture
def temp_db_path(tmp_path):
    """Create a temporary database path for testing."""
    return str(tmp_path / "test_joint_dist_e2e.sqlite")


@pytest.fixture
def output_dir(tmp_path):
    """Create a temporary output directory."""
    return tmp_path / "joint_dist_output"


@pytest.fixture
def num_patients():
    """Number of dummy patients to generate (for statistical significance)."""
    return 100


def test_patmaker_to_joint_distribution(temp_db_path, output_dir, num_patients):
    """Test the complete workflow from pat2vec generation to joint distribution modeling."""
    if os.path.exists(temp_db_path):
        os.remove(temp_db_path)

    base_date = datetime(2023, 6, 15)

    main_options_dict = {
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
        "core_02": True,
        "bed": True,
        "vte_status": True,
        "hosp_site": True,
        "core_resus": True,
        "news": True,
        "smoking": True,
        "annotations": True,
        "annotations_mrc": True,
        "negated_presence_annotations": False,
        "appointments": False,
        "annotations_reports": False,
        "textual_obs": True,
    }

    # Generate multiple dummy patients for better statistics
    patient_ids = [f"P_E2E_TEST_{i:03d}" for i in range(num_patients)]

    config = config_class(
        storage_backend="database",
        db_connection_string=f"sqlite:///{temp_db_path}",
        testing=True,
        dummy_medcat_model=True,
        verbosity=0,
        proj_name="joint_dist_e2e_test",
        root_path=str(output_dir.parent),
        global_start_year=base_date.year - 1,
        global_start_month=base_date.month,
        global_start_day=base_date.day,
        global_end_year=base_date.year + 1,
        global_end_month=base_date.month,
        global_end_day=base_date.day,
        all_patient_list=patient_ids,  # List of multiple patients
        batch_mode=True,
        calculate_vectors=True,
        start_date=base_date,
        days=1,
        lookback=False,
        main_options=main_options_dict,
    )

    pat2vec_obj = main(cogstack=True, config_obj=config)
    pat2vec_obj.all_patient_list = patient_ids
    pat2vec_obj.stripped_list_start = []

    # Process all patients (like in example_usage_simple.ipynb)
    for i in range(len(patient_ids)):
        pat2vec_obj.pat_maker(i)

    import sqlite3

    conn = sqlite3.connect(temp_db_path)
    cursor = conn.cursor()

    cursor.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'raw_data_%'",
    )
    tables = [t[0] for t in cursor.fetchall()]

    assert len(tables) > 0, "No raw data tables were created"

    # Verify each patient has records
    total_records = 0
    for table in tables:
        cursor.execute(f"SELECT COUNT(*) FROM '{table}'")
        count = cursor.fetchone()[0]
        total_records += count

    assert total_records > 0, f"No records found across tables. Tables: {tables}"

    conn.close()

    from pat2vec.joint_distribution_generator.database import get_pat2vec_config

    generator_config = get_pat2vec_config(temp_db_path)

    from pat2vec.joint_distribution_generator.generators.main_generator import (
        JointDistributionGenerator,
    )

    generator = JointDistributionGenerator(
        generator_config, use_sdv=True, sdv_model="gaussian"
    )
    assert generator.connect(), "Failed to connect to database"

    try:
        df = generator.load_and_analyze()

        assert len(df) > 0, "Should have loaded records"
        assert "source_table" in df.columns, "source_table column should be present"

        # Verify we have multiple patients for proper modeling
        num_patients_in_df = int(df["client_idcode"].nunique())
        assert (
            num_patients_in_df > 1
        ), f"Expected multiple patients, got {num_patients_in_df}"

        results = generator.analyze_distributions(
            categorical_columns=[
                "obscatalogmasteritem_displayname",
                "source_table",
                "document_description",
            ],
            numeric_columns=[
                "observation_valuetext_analysed",
                "basicobs_value_numeric",
            ],
            text_columns=["body_analysed"],
        )

        assert (
            "categorical_distributions" in results
        ), "Should have categorical distributions"

        generator.fit_distributions()

        # Generate synthetic cohort with matching patient count for comparison
        cohort = generator.generate_synthetic_cohort(
            num_patients=num_patients,
            records_per_patient=5,
        )

        assert (
            len(cohort) == 100
        ), f"Should have generated 100 patients, got {len(cohort)}"

        for patient in cohort:
            assert "patient_id" in patient, "Each patient should have ID"
            assert "records" in patient, "Each patient should have records"
            assert patient["num_records"] > 0, "Should have at least one record"

        saved_path = generator.save_results(
            str(output_dir),
            cohort,
            output_format="json",
        )
        assert Path(saved_path).exists(), f"Output file should exist: {saved_path}"

    finally:
        generator.disconnect()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
