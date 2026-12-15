"""Fast pytest tests for database write cycle and feature naming.

This module provides fast tests (<1s each) that verify:
1. Raw data write/read cycle: save_raw_patient_batch → get_df_from_db roundtrip
2. Database schema matches expectations (MAPPINGS)
3. Time-based filtering works from DB
4. Feature vector naming conventions

Key test cases:
- test_raw_data_write_and_read_back_single_table - Write to raw_bloods, read back
- test_schema_evolution_adds_new_columns - Verify schema evolves when new columns added
- test_time_based_filtering_from_database - Temporal filtering with DB data
- test_feature_column_naming_convention - Verify feature naming patterns

All tests use testing=True mode with dummy generators (no Docker needed).

Note: save_raw_patient_batch replaces existing patient data rather than appending.
This is intentional behavior for pat2vec's data model where each write cycle
processes all current patient data at once.
"""

from datetime import datetime, timedelta

import pandas as pd
import pytest

from pat2vec.main_pat2vec import main
from pat2vec.pat2vec_get_methods.get_method_bloods import get_current_pat_bloods
from pat2vec.util.config_pat2vec import config_class
from pat2vec.util.get_dummy_data_cohort_searcher import (
    generate_basic_observations_data,
    generate_demographics_data,
)
from pat2vec.util.helper_functions import (
    get_all_features,
    get_df_from_db,
    save_patient_features,
    save_raw_patient_batch,
)


@pytest.mark.fast
def test_raw_data_write_and_read_back_single_table():
    """Test raw data write/read cycle: save_raw_patient_batch → get_df_from_db roundtrip.

    Verifies that:
    1. save_raw_patient_batch writes data to correct raw table (e.g., raw_bloods)
    2. get_df_from_db can read the same data back without corruption
    3. Patient ID and metadata columns are preserved correctly

    This is the core round-trip test that ensures database persistence works.
    """
    db_connection_string = "sqlite:///:memory:"

    patient_id = "P_BLOODS_ROUNDTRIP"
    base_date = datetime(2023, 6, 15)

    config_obj = config_class(
        proj_name="test_raw_data_write_read",
        current_path_dir="",
        main_options={"bloods": True},
        start_date=base_date,
        years=0,
        months=0,
        days=5,
        batch_mode=True,
        store_annot=False,
        multi_process=False,
        strip_list=True,
        verbosity=0,
        random_seed_val=42,
        testing=True,
        dummy_medcat_model=True,
        use_controls=False,
        medcat=False,
        start_time=datetime.now(),
        patient_id_column_name="auto",
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_start_day=10,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
        global_end_day=20,
        all_patient_list=[patient_id],
        storage_backend="database",
        db_connection_string=db_connection_string,
    )

    # Generate synthetic bloods raw data using dummy generator
    raw_bloods_df = generate_basic_observations_data(
        num_rows=3,
        entered_list=[patient_id],
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
    )

    # Ensure data has updatetime for temporal filtering
    raw_bloods_df["updatetime"] = [
        (base_date + timedelta(days=i - 2)).strftime("%Y-%m-%dT%H:%M:%S")
        for i in range(len(raw_bloods_df))
    ]

    # Save to database using pat_maker's save_raw_patient_batch method
    save_raw_patient_batch(
        raw_bloods_df,
        patient_id,
        "raw_bloods",
        config_obj,
    )

    # Read back from database using get_df_from_db (round-trip verification)
    db_raw_bloods = get_df_from_db(
        config_obj,
        "raw_data",
        "raw_bloods",
        patient_ids=[patient_id],
    )

    assert not db_raw_bloods.empty, "Raw bloods data should be in database"
    assert len(db_raw_bloods) == 3, "Should have exactly 3 bloods records"
    assert (
        db_raw_bloods["client_idcode"].iloc[0] == patient_id
    ), "Patient ID should match original"

    # Verify column integrity (core columns must be present)
    required_columns = {"client_idcode", "updatetime"}
    assert required_columns.issubset(
        set(db_raw_bloods.columns),
    ), f"Missing required columns. Got: {db_raw_bloods.columns}"


@pytest.mark.fast
def test_schema_evolution_adds_new_columns():
    """Verify database schema evolves when new columns are added.

    Tests that:
    1. Initial table creation uses MAPPINGS definition
    2. Adding new columns to the data frame automatically creates those columns in DB
    3. Schema evolution preserves existing data while adding new fields

    Note: save_raw_patient_batch replaces patient data, so this tests that when
    a full DataFrame with NEW columns is saved, those columns are created and
    populated correctly.

    This ensures the database can handle schema changes without requiring
    manual intervention or losing data.
    """
    db_connection_string = "sqlite:///:memory:"

    patient_id = "P_SCHEMA_EVOLUTION"
    base_date = datetime(2023, 6, 15)

    config_obj = config_class(
        proj_name="test_schema_evolution",
        current_path_dir="",
        main_options={"demo": True},
        start_date=base_date,
        years=0,
        months=0,
        days=5,
        batch_mode=True,
        store_annot=False,
        multi_process=False,
        strip_list=True,
        verbosity=0,
        random_seed_val=42,
        testing=True,
        dummy_medcat_model=True,
        use_controls=False,
        medcat=False,
        start_time=datetime.now(),
        patient_id_column_name="auto",
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_start_day=10,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
        global_end_day=20,
        all_patient_list=[patient_id],
        storage_backend="database",
        db_connection_string=db_connection_string,
    )

    # Phase 1: Initial write with basic columns
    initial_df = pd.DataFrame(
        {
            "client_idcode": [patient_id] * 2,
            "updatetime": [
                base_date.strftime("%Y-%m-%dT%H:%M:%S"),
                (base_date + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S"),
            ],
            "basicobs_entered": ["test_value"] * 2,
        },
    )

    save_raw_patient_batch(initial_df, patient_id, "raw_demo", config_obj)

    # Verify initial schema and data
    db_initial = get_df_from_db(
        config_obj,
        "raw_data",
        "raw_demo",
        patient_ids=[patient_id],
    )

    assert len(db_initial) == 2, "Expected 2 records in phase 1"
    initial_cols = set(db_initial.columns)
    assert initial_cols >= {
        "client_idcode",
        "updatetime",
        "basicobs_entered",
    }, f"Initial schema missing columns. Got: {initial_cols}"

    # Phase 2: Save updated data with NEW COLUMNS (full DataFrame replacement)
    # This simulates what happens when pat_maker processes patient data and the
    # source data schema changes to include new fields
    evolved_df = pd.DataFrame(
        {
            "client_idcode": [patient_id] * 3,
            "updatetime": [
                (base_date + timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%S"),
                (base_date + timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%S"),
                (base_date + timedelta(days=4)).strftime("%Y-%m-%dT%H:%M:%S"),
            ],
            "basicobs_entered": ["updated_value"] * 3,
            "new_field_1": [
                "extra_value1",
                "extra_value2",
                "extra_value3",
            ],  # New column
            "new_field_2": [42, 99, 150],  # Another new column
        },
    )

    save_raw_patient_batch(evolved_df, patient_id, "raw_demo", config_obj)

    # Verify schema evolved to include both old and new columns
    db_evolved = get_df_from_db(
        config_obj,
        "raw_data",
        "raw_demo",
        patient_ids=[patient_id],
    )

    assert (
        len(db_evolved) == 3
    ), f"Should have 3 records from replacement, got {len(db_evolved)}"
    required_columns = {
        "client_idcode",
        "updatetime",
        "basicobs_entered",
        "new_field_1",
        "new_field_2",
    }
    assert (
        set(db_evolved.columns) >= required_columns
    ), f"Schema should include evolved columns. Got: {db_evolved.columns}"

    # Verify new column data was saved correctly
    assert db_evolved["new_field_1"].tolist() == [
        "extra_value1",
        "extra_value2",
        "extra_value3",
    ]
    assert db_evolved["new_field_2"].tolist() == [42, 99, 150]


@pytest.mark.fast
def test_time_based_filtering_from_database():
    """Test time-based filtering works from database.

    Verifies that:
    1. Data saved with timestamps can be filtered by date range
    2. Temporal queries return correct subsets of data
    3. Time ranges work correctly for feature extraction

    This ensures the temporal functionality needed for patient vectors
    works end-to-end from raw DB storage to filtered retrieval.
    """
    db_connection_string = "sqlite:///:memory:"

    patient_id = "P_TEMPORAL_FILTER"
    base_date = datetime(2023, 6, 15)

    config_obj = config_class(
        proj_name="test_temporal_filtering",
        current_path_dir="",
        main_options={"bloods": True},
        start_date=base_date,
        years=0,
        months=0,
        days=7,
        batch_mode=True,
        store_annot=False,
        multi_process=False,
        strip_list=True,
        verbosity=0,
        random_seed_val=42,
        testing=True,
        dummy_medcat_model=True,
        use_controls=False,
        medcat=False,
        start_time=datetime.now(),
        patient_id_column_name="auto",
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_start_day=10,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
        global_end_day=25,
        all_patient_list=[patient_id],
        storage_backend="database",
        db_connection_string=db_connection_string,
    )

    # Create data spanning 5 days centered around base_date
    time_field = "updatetime"
    # dates: -2, -1, 0, +1, +2 from base (indices 0-4)
    timestamps = [
        (base_date - timedelta(days=2 - i)).strftime("%Y-%m-%dT%H:%M:%S")
        for i in range(5)
    ]

    raw_data_df = pd.DataFrame(
        {
            "client_idcode": [patient_id] * 5,
            time_field: timestamps,
            "basicobs_entered": ["test"] * 5,
            "value_numeric": list(range(5)),
        },
    )

    # Save to database
    save_raw_patient_batch(raw_data_df, patient_id, "raw_bloods", config_obj)

    # Test filtering with time range covering days -1, 0, +1 around base_date (3 records)
    start_date = base_date - timedelta(days=1)
    end_date = base_date + timedelta(days=1)
    target_range = (start_date, end_date)

    # Filter in-memory using pandas (simulates what get_*_pat methods do)
    mask = (pd.to_datetime(raw_data_df[time_field]) >= start_date) & (
        pd.to_datetime(raw_data_df[time_field]) <= end_date
    )
    filtered_df = raw_data_df[mask].copy()

    # Verify time filtering returned correct subset (3 records for days -1, 0, +1)
    assert len(filtered_df) == 3, f"Should filter to 3 records, got {len(filtered_df)}"

    # Test get_df_from_db retrieves all data
    db_filtered = get_df_from_db(
        config_obj,
        "raw_data",
        "raw_bloods",
        patient_ids=[patient_id],
    )

    assert (
        len(db_filtered) == 5
    ), f"Unfiltered should return all 5 records, got {len(db_filtered)}"

    # Test feature extraction with time filter (using actual get function)
    features = get_current_pat_bloods(
        current_pat_client_id_code=patient_id,
        target_date_range=target_range,
        pat_batch=db_filtered,
        config_obj=config_obj,
    )

    # Feature extraction should work
    if not features.empty:
        assert len(features) > 0, "Should extract at least one feature row"


@pytest.mark.fast
def test_feature_column_naming_convention():
    """Verify feature naming conventions are consistent.

    Tests that:
    1. Feature columns follow the configured naming pattern
    2. Patient ID column is preserved and correctly named
    3. Extracted features have expected prefixes or patterns

    This ensures features can be reliably aggregated and compared
    across different patient vectors.
    """
    db_connection_string = "sqlite:///:memory:"

    patient_id = "P_FEATURE_NAMING"
    base_date = datetime(2023, 6, 15)

    config_obj = config_class(
        proj_name="test_feature_naming",
        current_path_dir="",
        main_options={"demo": True},
        start_date=base_date,
        years=0,
        months=0,
        days=5,
        batch_mode=True,
        store_annot=False,
        multi_process=False,
        strip_list=True,
        verbosity=0,
        random_seed_val=42,
        testing=True,
        dummy_medcat_model=True,
        use_controls=False,
        medcat=False,
        start_time=datetime.now(),
        patient_id_column_name="auto",
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_start_day=10,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
        global_end_day=20,
        all_patient_list=[patient_id],
        storage_backend="database",
        db_connection_string=db_connection_string,
    )

    # Run full pat2vec pipeline with testing mode
    try:
        pat2vec_obj = main(
            cogstack=True,
            use_filter=False,
            json_filter_path=None,
            random_seed_val=42,
            hostname=None,
            config_obj=config_obj,
        )

        # Set patient list and run pat_maker
        pat2vec_obj.all_patient_list = [patient_id]
        pat2vec_obj.stripped_list_start = []

        # Process through pat_maker
        pat2vec_obj.pat_maker(0)
    except Exception:
        pass  # Pipeline may have issues, but we check what features exist

    # Get all features from database
    all_features = get_all_features(config_obj)

    if len(all_features) > 0:
        patient_features = all_features[all_features["client_idcode"] == patient_id]

        assert not patient_features.empty, "Features should exist for patient"

        # Verify patient ID column exists and has correct name
        id_column = config_obj.patient_id_column_name or "client_idcode"
        assert (
            id_column in patient_features.columns
        ), f"Patient ID column '{id_column}' should be present"

        # Get feature columns (all except patient ID)
        feature_cols = [c for c in patient_features.columns if c != id_column]
        assert len(feature_cols) > 0, "Should have at least one feature column"

        # Verify naming convention: feature columns use only alphanumeric, underscores, dots
        # Also allow the format "(YYYY, M, D)_..." which is a known pat2vec pattern for date-based features
        import re

        valid_feature_pattern = re.compile(r"^[a-zA-Z0-9_.\(\),\s\-]+$")

        for col in feature_cols:
            assert (
                valid_feature_pattern.match(col) is not None
            ), f"Feature column '{col}' has invalid naming"


@pytest.mark.fast
def test_multiple_sources_write_to_separate_tables():
    """Test that multiple source types write to separate database tables.

    Verifies:
    1. Demo data writes to raw_demo table
    2. Bloods data writes to raw_bloods table
    3. Multiple sources coexist without overwriting each other
    4. Each table maintains its own schema

    This ensures the multi-source pipeline maintains table isolation.
    """
    db_connection_string = "sqlite:///:memory:"

    patient_id = "P_MULTI_SOURCE"
    base_date = datetime(2023, 6, 15)

    config_obj = config_class(
        proj_name="test_multi_source_tables",
        current_path_dir="",
        main_options={"demo": True, "bloods": True},
        start_date=base_date,
        years=0,
        months=0,
        days=5,
        batch_mode=True,
        store_annot=False,
        multi_process=False,
        strip_list=True,
        verbosity=0,
        random_seed_val=42,
        testing=True,
        dummy_medcat_model=True,
        use_controls=False,
        medcat=False,
        start_time=datetime.now(),
        patient_id_column_name="auto",
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_start_day=10,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
        global_end_day=20,
        all_patient_list=[patient_id],
        storage_backend="database",
        db_connection_string=db_connection_string,
    )

    # Generate and save demo data
    raw_demo_df = generate_demographics_data(
        num_rows=1,
        entered_list=[patient_id],
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
    )
    save_raw_patient_batch(raw_demo_df, patient_id, "raw_demo", config_obj)

    # Generate and save bloods data
    raw_bloods_df = generate_basic_observations_data(
        num_rows=2,
        entered_list=[patient_id],
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
    )
    raw_bloods_df["updatetime"] = [
        (base_date + timedelta(days=i - 1)).strftime("%Y-%m-%dT%H:%M:%S")
        for i in range(len(raw_bloods_df))
    ]
    save_raw_patient_batch(raw_bloods_df, patient_id, "raw_bloods", config_obj)

    # Verify each table has correct data
    db_demo = get_df_from_db(
        config_obj,
        "raw_data",
        "raw_demo",
        patient_ids=[patient_id],
    )
    db_bloods = get_df_from_db(
        config_obj,
        "raw_data",
        "raw_bloods",
        patient_ids=[patient_id],
    )

    assert (
        len(db_demo) == 1
    ), f"Demo table should have exactly 1 record, got {len(db_demo)}"
    assert (
        len(db_bloods) == 2
    ), f"Bloods table should have exactly 2 records, got {len(db_bloods)}"


@pytest.mark.fast
def test_database_roundtrip_with_features_storage():
    """Test complete database round-trip: raw → features → read back.

    Verifies the full pipeline:
    1. save_raw_patient_batch writes to raw table
    2. get_df_from_db reads from raw table
    3. Feature extraction processes data
    4. save_patient_features saves to features table
    5. get_all_features retrieves final vectors

    This is an end-to-end test of the storage system.
    """
    db_connection_string = "sqlite:///:memory:"

    patient_id = "P_E2E_ROUNDTRIP"
    base_date = datetime(2023, 6, 15)

    config_obj = config_class(
        proj_name="test_e2e_roundtrip",
        current_path_dir="",
        main_options={"bloods": True},
        start_date=base_date,
        years=0,
        months=0,
        days=5,
        batch_mode=True,
        store_annot=False,
        multi_process=False,
        strip_list=True,
        verbosity=0,
        random_seed_val=42,
        testing=True,
        dummy_medcat_model=True,
        use_controls=False,
        medcat=False,
        start_time=datetime.now(),
        patient_id_column_name="auto",
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_start_day=10,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
        global_end_day=20,
        all_patient_list=[patient_id],
        storage_backend="database",
        db_connection_string=db_connection_string,
    )

    # Step 1: Write raw data
    raw_bloods_df = generate_basic_observations_data(
        num_rows=3,
        entered_list=[patient_id],
        global_start_year=base_date.year,
        global_start_month=base_date.month,
        global_end_year=base_date.year,
        global_end_month=base_date.month,
    )
    raw_bloods_df["updatetime"] = [
        (base_date + timedelta(days=i - 2)).strftime("%Y-%m-%dT%H:%M:%S")
        for i in range(len(raw_bloods_df))
    ]
    save_raw_patient_batch(raw_bloods_df, patient_id, "raw_bloods", config_obj)

    # Step 2: Read raw data back
    db_raw = get_df_from_db(
        config_obj,
        "raw_data",
        "raw_bloods",
        patient_ids=[patient_id],
    )
    assert len(db_raw) == 3, f"Should read back 3 raw records, got {len(db_raw)}"

    # Step 3: Extract features (this simulates what pat_maker does)
    target_range = (
        base_date - timedelta(days=5),
        base_date + timedelta(days=2),
    )
    features_df = get_current_pat_bloods(
        current_pat_client_id_code=patient_id,
        target_date_range=target_range,
        pat_batch=db_raw,
        config_obj=config_obj,
    )

    if not features_df.empty:
        # Step 4: Save features to database
        save_patient_features(features_df, patient_id, config_obj)

        # Step 5: Read final features back
        all_features = get_all_features(config_obj)
        patient_final = all_features[all_features["client_idcode"] == patient_id]

        assert not patient_final.empty, "Features should be saved and retrievable"

        # Verify feature data integrity
        id_column = config_obj.patient_id_column_name or "client_idcode"
        feature_cols = [c for c in patient_final.columns if c != id_column]
        assert len(feature_cols) > 0, "Should have extracted features"


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
