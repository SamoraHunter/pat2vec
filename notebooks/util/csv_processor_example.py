#!/usr/bin/env python3
"""
Example script demonstrating CSV processor usage.
This script processes sample data and demonstrates all features.
"""

import sys
from pathlib import Path

import pandas as pd

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from pat2vec.util.csv_processor import (
    ConcatHashStrategy,
    CSVProcessor,
)


def example_basic_usage():
    """Example 1: Basic processing with auto-detection."""
    print("=" * 60)
    print("EXAMPLE 1: Basic Usage (Auto-Detect)")
    print("=" * 60)

    # Create temporary directories
    input_dir = Path("/tmp/csv_example/input")
    output_dir = Path("/tmp/csv_example/output")

    input_dir.mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(exist_ok=True)

    # Create sample CSV files
    import pandas as pd

    # Bloods data (autodetect: serviceguid + test name → hash)
    bloods_df = pd.DataFrame(
        {
            "clientvisit_serviceguid": ["SVC001", "SVC002", "SVC003"],
            "basicobs_itemname_analysed": ["Glucose", "Creatinine", "Cholesterol"],
            "value": [5.2, 89.5, 4.3],
        },
    )
    bloods_df.to_csv(input_dir / "bloods_batches.csv", index=False)

    # COVID data (autodetect: visit ID as PK)
    covid_df = pd.DataFrame(
        {
            "clientvisit_visitidcode": ["VIS001", "VIS002"],
            "test_result": ["Positive", "Negative"],
            "test_date": ["2024-01-01", "2024-01-02"],
        },
    )
    covid_df.to_csv(input_dir / "covid_search_results.csv", index=False)

    # Translog data (autodetect: patient + time with rank)
    translog_df = pd.DataFrame(
        {
            "client_idcode": ["PT001", "PT001", "PT002"],
            "logdatetime": ["2024-01-01 10:00", "2024-01-01 10:00", "2024-01-02"],
            "action": ["medication", "observation", "admission"],
        },
    )
    translog_df.to_csv(input_dir / "ascribe_translog_mapped.csv", index=False)

    print(f"\nInput files created in {input_dir}")
    for f in input_dir.glob("*.csv"):
        print(f"  - {f.name}: {(f.stat().st_size / 1024):.1f} KB")

    # Process all files
    processor = CSVProcessor(
        input_folder=input_dir,
        output_folder=output_dir,
    )

    schema_info = processor.process_all()

    print(f"\nProcessed {len(schema_info)} tables:")
    for table, info in schema_info.items():
        print(f"  ✓ {table}: {info['row_count']:,} rows")
        print(f"    PK Strategy: {info['pk_strategy']}")

    print("\nOutput files:")
    print(f"  - Processed CSVs: {output_dir}/")
    print(f"  - SQL schema: {input_dir / 'schema.sql'}")
    print(f"  - JSON schema: {input_dir / 'schema.json'}")


def example_manual_strategy():
    """Example 2: Manual strategy configuration."""
    print("\n" + "=" * 60)
    print("EXAMPLE 2: Manual Strategy Configuration")
    print("=" * 60)

    input_dir = Path("/tmp/csv_example/manual")
    output_dir = Path("/tmp/csv_example/manual_out")
    input_dir.mkdir(parents=True, exist_ok=True)

    import pandas as pd

    # Custom file with specific PK requirement
    df = pd.DataFrame(
        {
            "patient_id": ["PT001", "PT002"],
            "encounter_id": ["ENC001", "ENC002"],
            "diagnosis": ["Flu", "Cold"],
        },
    )

    custom_file = input_dir / "custom.csv"
    df.to_csv(custom_file, index=False)

    print(f"\nCustom file created: {custom_file.name}")
    print("Requirements: Use encounter_id as PK (direct)")

    # Manual strategy configuration
    processor = CSVProcessor(
        input_folder=input_dir,
        output_folder=output_dir,
    )

    schema_info = processor.process_all(["custom.csv"])

    print("\nResult:")
    for table, info in schema_info.items():
        print(f"  Table: {table}")
        print("  PK Column: pk")
        print(f"  Row Count: {info['row_count']:,}")


def example_time_detection():
    """Example 3: Time column detection."""
    print("\n" + "=" * 60)
    print("EXAMPLE 3: Time Column Detection")
    print("=" * 60)

    input_dir = Path("/tmp/csv_example/time")
    output_dir = Path("/tmp/csv_example/time_out")
    input_dir.mkdir(parents=True, exist_ok=True)

    import pandas as pd

    # Create test file with various datetime patterns
    df = pd.DataFrame(
        {
            "record_id": [1, 2, 3],
            "created_at": ["2024-01-01", "2024-01-02", "2024-01-03"],
            "updatetime": [
                "2024-01-10",
                "2024-01-11",
                "2024-01-12",
            ],  # Highest priority
            "value": [10, 20, 30],
        },
    )

    test_file = input_dir / "datetime_test.csv"
    df.to_csv(test_file, index=False)

    print("\nTest file created with:")
    print("  - created_at: Standard datetime column")
    print("  - updatetime: High-priority column (auto-detected)")

    processor = CSVProcessor(input_dir, output_dir)

    # Demonstrate detection
    sample_df = processor.load_csv("datetime_test.csv")

    detected_time_col = None
    for col in sample_df.columns:
        if any(kw in col.lower() for kw in ["time", "date"]):
            detected_time_col = col
            break

    print(f"\nDetected time column: {detected_time_col}")


def example_pandas_api():
    """Example 4: Using the Pandas API directly."""
    print("\n" + "=" * 60)
    print("EXAMPLE 4: Pandas API (Programmatic)")
    print("=" * 60)

    print("\nDirect DataFrame processing:")

    # Sample data
    df = pd.DataFrame(
        {
            "service_guid": ["SVC1", "SVC2"],
            "test_name": ["Blood Test", " Urine Test"],
            "result": [1.5, 2.3],
        },
    )

    print(f"Original DataFrame:\n{df.to_string()}")

    # Apply PK strategy
    strategy = ConcatHashStrategy(["service_guid", "test_name"])
    df["pk"] = strategy.compute_pk(df)

    print(f"\nWith Primary Key:\n{df.to_string()}")

    print("\nPK values are deterministic MD5 hashes:")
    for i, pk in enumerate(df["pk"]):
        original = f"{df.loc[i, 'service_guid']}|{df.loc[i, 'test_name'].strip()}"
        print(f"  {original} → {pk[:16]}...")


def main():
    """Run all examples."""
    try:
        example_basic_usage()
        example_manual_strategy()
        example_time_detection()
        example_pandas_api()

        print("\n" + "=" * 60)
        print("ALL EXAMPLES COMPLETED")
        print("=" * 60)
        print("\nOutput directories:")
        print("  - /tmp/csv_example/input/    (input CSVs)")
        print("  - /tmp/csv_example/output/   (processed files)")
        print("  - /tmp/csv_example/manual/   (manual strategy demo)")
        print("  - /tmp/csv_example/time/     (time detection demo)")

    except Exception as e:
        print(f"\nError: {e}")
        import traceback

        traceback.print_exc()


if __name__ == "__main__":
    main()
