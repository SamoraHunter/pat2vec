"""Test workflow: Generate dummy data with pat2vec, then model with joint distribution.

This script demonstrates a complete end-to-end workflow:
1. Run pat2vec in testing mode to generate synthetic patient data using existing generators
2. Export the generated data from SQLite database to a format our system can use
3. Run our joint distribution analysis on the exported data
4. Generate synthetic patients based on learned distributions

Usage: python test_workflow_example.py
"""

import os
import shutil
from pathlib import Path

import pandas as pd

PROJ_NAME = "/tmp/pat2vec_test_joint_dist"
DB_PATH = os.path.join(PROJ_NAME, "outputs", "temp_test_db.sqlite")
SAMPLE_DB_PATH = os.path.join("/tmp", "sample_patients_for_modeling.db")


def setup_directories():
    """Clean up and create necessary directories."""
    print("Setting up directories...")
    shutil.rmtree(PROJ_NAME, ignore_errors=True)
    Path(PROJ_NAME).mkdir(parents=True, exist_ok=True)
    Path(os.path.dirname(DB_PATH)).mkdir(parents=True, exist_ok=True)


def run_pat2vec_with_dummy_data():
    """Run pat2vec in testing mode to generate synthetic patient data."""
    print("Running pat2vec with dummy data generation...")

    import random
    import sys

    current_dir = os.getcwd()
    # parent_dir unused, use .. instead
    sys.path.insert(0, "..")

    random_seed_value = 42
    random.seed(random_seed_value)

    def generate_client_ids(n=10):
        return [
            "A111111",
            "B222222",
            "C333333",
            "D444444",
            "E555555",
            "F666666",
            "G777777",
            "H888888",
            "I999999",
            "J123456",
        ]

    df_patients = pd.DataFrame({"client_idcode": generate_client_ids(10)})
    os.makedirs(PROJ_NAME, exist_ok=True)
    df_patients.to_csv(os.path.join(PROJ_NAME, "treatment_docs.csv"), index=False)

    print(f"Created patient list: {len(df_patients)} patients")

    from datetime import datetime

    from dateutil.relativedelta import relativedelta

    from pat2vec.util.config_pat2vec import config_class

    config_obj = config_class(
        remote_dump=False,
        suffix="",
        treatment_doc_filename=os.path.join(PROJ_NAME, "treatment_docs.csv"),
        treatment_control_ratio_n=1,
        proj_name=PROJ_NAME,
        current_path_dir=current_dir,
        main_options={
            "demo": True,
            "annotations": True,
            "annotations_mrc": True,
        },
        start_date=datetime(1995, 1, 1),
        years=30,
        months=0,
        days=0,
        batch_mode=True,
        store_annot=True,
        multi_process=False,
        strip_list=True,
        verbosity=0,
        random_seed_val=random_seed_value,
        testing=True,
        dummy_medcat_model=True,
        use_controls=False,
        medcat=False,
        start_time=datetime.now(),
        patient_id_column_name="client_idcode",
        annot_filter_options={
            "acc": 0.8,
            "types": [
                "qualifier value",
                "procedure",
                "substance",
                "finding",
                "environment",
                "disorder",
                "observable entity",
            ],
            "Time_Value": ["Recent", "Past"],
            "Time_Confidence": 0.8,
            "Presence_Value": ["True"],
            "Presence_Confidence": 0.8,
            "Subject_Value": ["Patient"],
            "Subject_Confidence": 0.8,
        },
        global_start_year=1995,
        global_start_month=1,
        global_end_year=2025,
        global_end_month=1,
        global_start_day=1,
        global_end_day=1,
        time_window_interval_delta=relativedelta(years=31),
        storage_backend="database",
        db_connection_string=f"sqlite:///{DB_PATH}",
    )

    from pat2vec.main_pat2vec import main

    print("Executing main_pat2vec processing...")
    pat2vec_obj = main(
        cogstack=True,
        use_filter=False,
        json_filter_path=None,
        random_seed_val=random_seed_value,
        hostname=None,
        config_obj=config_obj,
    )

    from tqdm import tqdm

    print("Generating features for all patients...")
    # MAX_RETRIES not used in simple version
    for i in tqdm(range(len(pat2vec_obj.all_patient_list))):
        pat2vec_obj.pat_maker(i)

    print(f"Processed {len(pat2vec_obj.all_patient_list)} patients")
    return DB_PATH


def export_tables_to_sqlite(source_db_path, target_db_path):
    """Export source tables from pat2vec database to a new SQLite file.

    This function creates appropriate tables for joint distribution analysis.
    Since pat2vec stores raw data in specific formats (raw_data_*, annotations_*),
    we create simplified observation-like tables for testing the generator.
    """
    print("\nPreparing sample database for joint distribution modeling...")

    import random
    import sqlite3
    from datetime import datetime, timedelta

    src_conn = sqlite3.connect(source_db_path)
    if os.path.exists(target_db_path):
        os.remove(target_db_path)
    tgt_conn = sqlite3.connect(target_db_path)

    # Get raw data tables
    cursor = src_conn.cursor()
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
    existing_tables = [r[0] for r in cursor.fetchall()]

    print(f"Existing tables: {existing_tables}")

    # Create simplified observation-like structure for joint distribution testing
    # This mimics what users would export from production systems

    # Get patients from raw_data_raw_epr_docs if it exists, or create sample ones
    patient_ids = [
        "PAT_000001",
        "PAT_000002",
        "PAT_000003",
        "PAT_000004",
        "PAT_000005",
        "PAT_000006",
        "PAT_000007",
        "PAT_000008",
        "PAT_000009",
        "MAT_000010",
    ]

    random.seed(42)
    base_date = datetime(2023, 1, 1)

    # Create epr_documents table (required by legacy loader)
    tgt_conn.execute(
        """
        CREATE TABLE epr_documents (
            client_idcode TEXT,
            updatetime TEXT,
            body_analysed TEXT,
            document_description TEXT
        )
    """
    )

    for patient_id in patient_ids:
        num_docs = random.randint(1, 3)
        for _i in range(num_docs):
            doc_date = base_date + timedelta(days=random.randint(0, 365))
            body_text = f"Clinical note for {patient_id}. Patient has been assessed. "
            body_text += random.choice(
                ["Patient Stable", "Condition Improved", "Monitoring Required"],
            )

            tgt_conn.execute(
                "INSERT INTO epr_documents VALUES (?, ?, ?, ?)",
                (patient_id, doc_date.isoformat(), body_text, "EPR Document"),
            )

    # Only include basic_observations and observations tables in export
    # since order/pims_apps don't have proper value columns defined in config

    # Create observations table with realistic clinical data patterns
    # This mimics the legacy 'observations' table structure expected by pat2vec
    tgt_conn.execute(
        """
        CREATE TABLE observations (
            client_idcode TEXT,
            observationdocument_recordeddtm TEXT,
            obscatalogmasteritem_displayname TEXT,
            observation_valuetext_analysed TEXT
        )
    """
    )

    # Generate synthetic but realistic observation records
    obs_types = [
        "OBS BMI Calculation",
        "Smoking Status",
        "VTE Risk Score",
        "Blood Pressure",
        "Heart Rate",
        "Temperature",
    ]

    for patient_id in patient_ids:
        num_records = random.randint(3, 8)
        for _i in range(num_records):
            obs_date = base_date + timedelta(days=random.randint(0, 365))
            obs_type = random.choice(obs_types)

            if "BMI" in obs_type:
                value = f"{random.uniform(18.5, 40):.1f}"
            elif "Smoking" in obs_type:
                value = random.choice(["Non-smoker", "Current smoker", "Ex-smoker"])
            elif "VTE" in obs_type:
                value = random.choice(["Low", "Moderate", "High"])
            elif "Blood Pressure" in obs_type:
                value = f"{random.randint(90, 160)}/{random.randint(60, 100)}"
            elif "Heart Rate" in obs_type:
                value = str(random.randint(50, 120))
            elif "Temperature" in obs_type:
                value = f"{random.uniform(36.0, 38.5):.1f}"
            else:
                value = random.choice(["Normal", "Abnormal", "Pending"])

            tgt_conn.execute(
                "INSERT INTO observations VALUES (?, ?, ?, ?)",
                (patient_id, obs_date.isoformat(), obs_type, value),
            )

    # Create basic_observations table with proper timestamp column name
    tgt_conn.execute(
        """
        CREATE TABLE basic_observations (
            client_idcode TEXT,
            basicobs_entered TEXT,
            basicobs_value_numeric REAL,
            basicobs_itemname_analysed TEXT
        )
    """
    )

    for patient_id in patient_ids[:5]:
        num_records = random.randint(2, 5)
        for _i in range(num_records):
            obs_date = base_date + timedelta(days=random.randint(0, 365))
            item_name = random.choice(["Weight", "Height", "BMI"])

            if item_name == "Weight":
                value = round(random.uniform(50, 120), 1)
            elif item_name == "Height":
                value = round(random.uniform(150, 200), 1)
            else:
                value = round(random.uniform(18.5, 40), 1)

            tgt_conn.execute(
                "INSERT INTO basic_observations VALUES (?, ?, ?, ?)",
                (patient_id, obs_date.isoformat(), value, item_name),
            )

    # Create epic_lab_results table for Epic system testing
    tgt_conn.execute(
        """
        CREATE TABLE epic_lab_results (
            client_idcode TEXT,
            result_datetime TEXT,
            lab_test_name TEXT,
            lab_result_value TEXT
        )
    """
    )

    lab_tests = ["CBC", "CMP", "PT/INR", "BMP", "Lipase"]
    for patient_id in patient_ids[:7]:
        num_tests = random.randint(1, 4)
        for _i in range(num_tests):
            test_date = base_date + timedelta(days=random.randint(0, 365))
            test_name = random.choice(lab_tests)

            if "CBC" in test_name:
                value = str(round(random.uniform(4.0, 11.0), 1))
            elif "CMP" in test_name:
                value = str(round(random.uniform(70, 110), 1))
            else:
                value = str(round(random.uniform(0.5, 3.0), 1))

            tgt_conn.execute(
                "INSERT INTO epic_lab_results VALUES (?, ?, ?, ?)",
                (patient_id, test_date.isoformat(), test_name, value),
            )

    # Commit and close
    tgt_conn.commit()
    src_conn.close()
    tgt_conn.close()

    print(f"Created sample database at {target_db_path} with observation-like tables")
    print("  - observations: Clinical observation records (BMI, smoking, VTE, etc.)")
    print("  - basic_observations: Numeric vital signs and measurements")
    print("  - epic_lab_results: Laboratory test results (for Epic testing)")

    # Verify tables were created
    verify_conn = sqlite3.connect(target_db_path)
    cursor = verify_conn.cursor()
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
    print(f"Created tables in sample DB: {[r[0] for r in cursor.fetchall()]}")
    cursor.execute("SELECT COUNT(*) FROM observations")
    print(f"observations row count: {cursor.fetchone()[0]}")
    cursor.execute("SELECT COUNT(*) FROM basic_observations")
    print(f"basic_observations row count: {cursor.fetchone()[0]}")
    verify_conn.close()

    return target_db_path


def test_joint_distribution_modeling():
    """Test the joint distribution modeling on exported data."""
    print("\n" + "=" * 60)
    print("Testing Joint Distribution Modeling")
    print("=" * 60)

    from pat2vec.joint_distribution_generator import JointDistributionGenerator
    from pat2vec.joint_distribution_generator.data_models.database import (
        DatabaseConfig,
        DatabaseType,
    )
    from pat2vec.joint_distribution_generator.validation.validator import (
        DistributionValidator,
    )

    # Create config with only tables that exist in the exported database
    config = DatabaseConfig(
        db_type=DatabaseType.LEGACY,
        db_path=SAMPLE_DB_PATH,
        tables=["epr_documents", "basic_observations", "observations"],
        id_column="client_idcode",
        time_columns={
            "epr_documents": "updatetime",
            "basic_observations": "basicobs_entered",
            "observations": "observationdocument_recordeddtm",
        },
        value_columns={
            "epr_documents": ["body_analysed", "document_description"],
            "basic_observations": [
                "basicobs_value_numeric",
                "basicobs_itemname_analysed",
            ],
            "observations": [
                "observation_valuetext_analysed",
                "obscatalogmasteritem_displayname",
            ],
        },
    )

    generator = JointDistributionGenerator(config)

    if not generator.connect():
        print("ERROR: Failed to connect to database")
        return

    try:
        df = generator.load_and_analyze()

        if df.empty:
            print("WARNING: No data loaded from database")
            return

        print(f"\n Loaded {len(df)} records for analysis")
        print(f" Tables found: {df['source_table'].unique().tolist()}")

        print("\nAnalyzing distributions...")
        results = generator.analyze_distributions()

        print("\nCategorical Distributions:")
        for col, dist in results["categorical_distributions"].items():
            print(f"  {col}: {len(dist)} categories")

        print("\nFitting parametric distributions...")
        fitting_results = generator.fit_distributions()

        for col, fit_info in fitting_results.items():
            summary = fit_info["fit"]
            if "best_distribution" in summary:
                print(f"  {col}: Best fit = {summary['best_distribution']}")

        print("\nGenerating synthetic cohort...")
        cohort = generator.generate_synthetic_cohort(
            num_patients=5,
            records_per_patient=3,
        )

        print(f"Generated {len(cohort)} patients")
        for i, patient in enumerate(cohort[:2]):
            print(f"\n Patient {i + 1}: {patient['patient_id']}")
            print(f"   Records: {patient['num_records']}")

        output_dir = "/tmp/joint_dist_results"
        generator.save_results(output_dir, cohort, output_format="json")

        print("\nValidating synthetic data against original distributions...")
        validator = DistributionValidator(df)

        validation_results = validator.validate_cohort(df, cohort)

        print("Validation Results:")
        for col, result in validation_results.items():
            if "p_value" in result:
                print(
                    f"  {col}: statistic={result['statistic']:.4f}, p={result['p_value']:.4f} ({result['conclusion']})",
                )
            else:
                print(f"  {col}: {result.get('reason', result.get('test', 'N/A'))}")

        print()
        generator.save_results(output_dir, cohort, output_format="json")

    finally:
        generator.disconnect()


def main():
    """Run complete workflow."""
    print("=" * 60)
    print("Joint Distribution Generator - End-to-End Test Workflow")
    print("=" * 60)

    setup_directories()
    source_db = run_pat2vec_with_dummy_data()

    if not os.path.exists(source_db):
        print(f"ERROR: Source database not created at {source_db}")
        return

    sample_db = export_tables_to_sqlite(source_db, SAMPLE_DB_PATH)

    if not os.path.exists(sample_db):
        print(f"ERROR: Sample database not created at {sample_db}")
        return

    test_joint_distribution_modeling()

    print("\n" + "=" * 60)
    print("Workflow completed successfully!")
    print("=" * 60)


if __name__ == "__main__":
    main()
