"""
Test cases for CSV processor module.

Tests cover:
- Primary key generation strategies
- Schema generation
- File processing pipeline with realistic get method column names
"""

import hashlib
import tempfile
from pathlib import Path

import pandas as pd
import pytest

from pat2vec.util.csv_processor import (
    ConcatHashStrategy,
    CSVProcessor,
    DirectPKStrategy,
    GUIDHashStrategy,
    PatientTimeStrategy,
    RowHashStrategy,
    SchemaGenerator,
    detect_time_column,
)


class TestStrategies:
    """Test PK generation strategies."""

    def test_direct_pk_strategy(self):
        """Test direct PK strategy with single column."""
        df = pd.DataFrame(
            {
                "clientvisit_visitidcode": ["VIS001", "VIS002", "VIS003"],
                "test_result": ["Positive", "Negative", "Pending"],
            },
        )

        strategy = DirectPKStrategy("clientvisit_visitidcode")

        pk_values = strategy.compute_pk(df)

        assert len(pk_values) == 3
        assert list(pk_values) == ["VIS001", "VIS002", "VIS003"]
        assert strategy.name == "direct(clientvisit_visitidcode)"

    def test_concat_hash_strategy(self):
        """Test concatenation and hash strategy."""
        df = pd.DataFrame(
            {
                "clientvisit_serviceguid": ["SVC001", "SVC002", "SVC003"],
                "basicobs_itemname_analysed": ["Glucose", "Creatinine", "Cholesterol"],
                "value": [5.2, 89.5, 4.3],
            },
        )

        strategy = ConcatHashStrategy(
            ["clientvisit_serviceguid", "basicobs_itemname_analysed"],
        )

        pk_values = strategy.compute_pk(df)

        assert len(pk_values) == 3
        # Verify deterministic hashing
        expected = hashlib.md5(b"SVC001|Glucose").hexdigest()
        assert pk_values[0] == expected

    def test_guid_hash_strategy(self):
        """Test GUID hash strategy with groupby."""
        df = pd.DataFrame(
            {
                "document_guid": ["DOC001", "DOC002", "DOC001"],
                "observation_guid": [None, "OBS002", "OBS003"],
                "basicobs_guid": ["BASIC001", None, "BASIC003"],
            },
        )

        strategy = GUIDHashStrategy(
            ["document_guid", "observation_guid", "basicobs_guid"],
            group_by="document_guid",
        )

        pk_values = strategy.compute_pk(df)

        assert len(pk_values) == 3
        # Same document_guid should have different rank-based PKs
        assert len(set(pk_values)) >= 2

    def test_patient_time_strategy(self):
        """Test patient-time based PK strategy."""
        df = pd.DataFrame(
            {
                "client_idcode": ["PT001", "PT001", "PT002"],
                "logdatetime": ["2024-01-01 10:00", "2024-01-01 10:00", "2024-01-02"],
                "action": ["medication", "observation", "admission"],
            },
        )

        strategy = PatientTimeStrategy("client_idcode", "logdatetime")
        pk_values = strategy.compute_pk(df)

        assert len(pk_values) == 3
        # Same patient + time should have different rank-based PKs
        assert len(set(pk_values)) == 3

    def test_row_hash_strategy(self):
        """Test row-level hash for deduplication."""
        df = pd.DataFrame(
            {
                "id_col": ["ID1", "ID2", "ID3"],
                "value": ["a", "b", "c"],
            },
        )

        strategy = RowHashStrategy(drop_first_cols=[])

        pk_values = strategy.compute_pk(df)

        assert len(pk_values) == 3


class TestDetectTimeColumn:
    """Test time column detection."""

    def test_explicit_updatetime(self):
        """Detect 'updatetime' column preferentially."""
        df = pd.DataFrame(
            {
                "created_at": ["2024-01-01"],
                "updatetime": ["2024-01-02"],
                "value": [1],
            },
        )

        assert detect_time_column(df) == "updatetime"

    def test_keyword_detection(self):
        """Detect columns containing time keywords."""
        df = pd.DataFrame(
            {
                "created_date": ["2024-01-01"],
                "value": [1],
            },
        )

        assert detect_time_column(df) == "created_date"

    def test_coercion_detection(self):
        """Fallback to parsing as datetime."""
        df = pd.DataFrame(
            {
                "my_date_col": ["2024-01-01", "2024-01-02", "2024-01-03"],
                "value": [1, 2, 3],
            },
        )

        # >80% parseable should trigger detection
        assert detect_time_column(df) == "my_date_col"

    def test_no_detection(self):
        """Return None when no datetime column found."""
        df = pd.DataFrame(
            {
                "id": ["ID1", "ID2", "ID3"],  # Non-date string values
                "value": ["a", "b", "c"],
            },
        )

        assert detect_time_column(df) is None


class TestSchemaGenerator:
    """Test schema generation."""

    def test_add_dataframe(self):
        """Generate SQL and JSON schema from DataFrame."""
        df = pd.DataFrame(
            {
                "pk": ["abc123", "def456"],
                "client_idcode": ["PT001", "PT002"],
                "value": [1.5, 2.5],
                "created_at": ["2024-01-01", "2024-01-02"],
            },
        )

        strategy = DirectPKStrategy("client_idcode")
        generator = SchemaGenerator("test.csv")

        info = generator.add_dataframe(df, strategy)

        assert "table_name" in info
        assert info["source_file"] == "test.csv"
        assert len(info["columns"]) > 0
        assert any(c["primary_key"] for c in info["columns"])

    def test_sql_generation(self):
        """Generate valid SQL DDL."""
        df = pd.DataFrame(
            {
                "pk": ["abc123"],
                "client_idcode": ["PT001"],
                "numeric_val": [1.5],
                "updatetime": ["2024-01-01"],  # Timestamp column
            },
        )

        strategy = DirectPKStrategy("client_idcode")
        generator = SchemaGenerator("test.csv")
        generator.add_dataframe(df, strategy)

        sql = generator.to_sql()

        assert "CREATE TABLE" in sql
        assert "pk TEXT NOT NULL PRIMARY KEY" in sql

    def test_json_generation(self):
        """Generate valid JSON schema."""
        df = pd.DataFrame(
            {
                "pk": ["abc123"],
                "client_idcode": ["PT001"],
            },
        )

        strategy = DirectPKStrategy("client_idcode")
        generator = SchemaGenerator("test.csv")
        generator.add_dataframe(df, strategy)

        json_data = generator.to_json()

        assert isinstance(json_data, dict)
        assert "table_name" in next(iter(json_data.values()))


class TestCSVProcessorFullCycle:
    """Test full processing pipeline with realistic get method column names."""

    @pytest.fixture
    def temp_dirs(self):
        """Create temporary input/output directories."""
        with tempfile.TemporaryDirectory() as tmpdir:
            input_dir = Path(tmpdir) / "input"
            output_dir = Path(tmpdir) / "output"
            input_dir.mkdir()

            yield input_dir, output_dir

    def test_bloods_batches_with_realistic_data(self, temp_dirs):
        """Process bloods CSV using BLOODS_FIELDS column names."""
        input_dir, output_dir = temp_dirs

        # Realistic bloods data matching get_current_pat_bloods output
        df = pd.DataFrame(
            {
                "client_idcode": ["PAT001", "PAT002", "PAT003"],
                "basicobs_itemname_analysed": ["Glucose", "Creatinine", "Cholesterol"],
                "basicobs_value_numeric": [5.2, 89.5, 4.3],
                "basicobs_entered": [
                    "2024-01-01 10:00",
                    "2024-01-02 11:30",
                    "2024-01-03 09:15",
                ],
                "clientvisit_serviceguid": ["SVC001", "SVC002", "SVC003"],
                "updatetime": [
                    "2024-01-10 09:00",
                    "2024-01-11 10:00",
                    "2024-01-12 08:30",
                ],
            },
        )

        filepath = input_dir / "bloods_batches.csv"
        df.to_csv(filepath, index=False)

        processor = CSVProcessor(
            input_folder=input_dir,
            output_folder=output_dir,
        )

        schema_info = processor.process_all(["bloods_batches.csv"])

        # Auto-detect should match bloods strategy
        assert len(schema_info) == 1
        table_name = next(iter(schema_info.keys()))
        assert (
            "clientvisit_serviceguid"
            in str(
                schema_info[table_name]["pk_strategy"],
            ).lower()
        )
        assert schema_info[table_name]["row_count"] == 3

    def test_covid_search_with_realistic_data(self, temp_dirs):
        """Process COVID CSV using visit ID."""
        input_dir, output_dir = temp_dirs

        # RealisticCOVID data
        df = pd.DataFrame(
            {
                "clientvisit_visitidcode": ["VIS001", "VIS002", "VIS003"],
                "test_result": ["Positive", "Negative", "Pending"],
                "observationdocument_recordeddtm": [
                    "2024-01-01 08:00",
                    "2024-01-02 09:00",
                    "2024-01-03 10:00",
                ],
            },
        )

        filepath = input_dir / "covid_search_results.csv"
        df.to_csv(filepath, index=False)

        processor = CSVProcessor(
            input_folder=input_dir,
            output_folder=output_dir,
        )

        schema_info = processor.process_all(["covid_search_results.csv"])

        # Should use direct PK strategy (visit ID)
        table_name = next(iter(schema_info.keys()))
        assert "direct" in str(schema_info[table_name]["pk_strategy"]).lower()
        assert schema_info[table_name]["row_count"] == 3

    def test_documents_anonymized_with_realistic_data(self, temp_dirs):
        """Process documents CSV with GUID columns."""
        input_dir, output_dir = temp_dirs

        # Realistic document data
        df = pd.DataFrame(
            {
                "document_guid": ["DOC001", "DOC002", "DOC003"],
                "observation_guid": ["OBS001", None, "OBS003"],
                "basicobs_guid": [None, "BASIC002", "BASIC003"],
                "clientvisit_serviceguid": ["SVC001", "SVC002", "SVC003"],
            },
        )

        filepath = input_dir / "documents_search_results_anonymized.csv"
        df.to_csv(filepath, index=False)

        processor = CSVProcessor(
            input_folder=input_dir,
            output_folder=output_dir,
        )

        schema_info = processor.process_all(["documents_search_results_anonymized.csv"])

        # Should use GUID hash strategy
        table_name = next(iter(schema_info.keys()))
        assert (
            "guid"
            in str(
                schema_info[table_name]["pk_strategy"],
            ).lower()
        )
        assert schema_info[table_name]["row_count"] == 3

    def test_ascribe_translog_with_realistic_data(self, temp_dirs):
        """Process translog CSV with patient + timestamp."""
        input_dir, output_dir = temp_dirs

        # Realistic translog data
        df = pd.DataFrame(
            {
                "client_idcode": ["PT001", "PT001", "PT002"],
                "logdatetime": [
                    "2024-01-01 10:00",
                    "2024-01-01 10:00",  # Same time - need rank
                    "2024-01-02 14:30",
                ],
                "action": ["medication", "observation", "admission"],
            },
        )

        filepath = input_dir / "ascribe_translog_mapped.csv"
        df.to_csv(filepath, index=False)

        processor = CSVProcessor(
            input_folder=input_dir,
            output_folder=output_dir,
        )

        schema_info = processor.process_all(["ascribe_translog_mapped.csv"])

        # Should use patient time strategy
        table_name = next(iter(schema_info.keys()))
        assert (
            "time"
            in str(
                schema_info[table_name]["pk_strategy"],
            ).lower()
        )
        # Three rows but client_idcode+logdatetime has duplicates, so rank is created
        assert schema_info[table_name]["row_count"] == 3

    def test_multiple_files_in_one_folder(self, temp_dirs):
        """Process multiple CSV files in a single folder."""
        input_dir, output_dir = temp_dirs

        # Create multiple realistic CSVs
        csv_configs = [
            (
                "bloods_batches.csv",
                {
                    "clientvisit_serviceguid": ["SVC001", "SVC002"],
                    "basicobs_itemname_analysed": ["Glucose", "Creatinine"],
                },
            ),
            (
                "covid_search_results.csv",
                {"clientvisit_visitidcode": ["VIS001", "VIS002"]},
            ),
        ]

        for fname, data in csv_configs:
            pd.DataFrame(data).to_csv(input_dir / fname, index=False)

        processor = CSVProcessor(
            input_folder=input_dir,
            output_folder=output_dir,
        )

        schema_info = processor.process_all()

        # Both files should be processed
        assert len(schema_info) == 2

        # Check output files exist
        for fname in [c[0] for c in csv_configs]:
            assert (output_dir / fname).exists()
            assert (input_dir / "schema.sql").exists()
            assert (input_dir / "schema.json").exists()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
