"""
CSV Primary Key Generator and Schema Processor

This module provides tools for:
- Adding deterministic primary keys to CSV files
- Generating SQL schemas
- Detecting datetime columns
- Row-level deduplication

Usage:
    python -m pat2vec.util.csv_processor --help
"""

import hashlib
import json
import os
from pathlib import Path
from typing import ClassVar

import pandas as pd

__all__ = [
    "CSVProcessor",
    "PKStrategy",
    "SchemaGenerator",
    "detect_time_column",
]

TIME_KEYWORDS = [
    "time",
    "date",
    "datetime",
    "timestamp",
    "dt",
    "created",
    "updated",
    "recorded",
]


def detect_time_column(df: pd.DataFrame, overrides: dict | None = None) -> str:
    """Detect the most likely datetime column in a DataFrame.

    Args:
        df: Input DataFrame
        overrides: Dict of filename -> time_column_name for manual override

    Returns:
        Name of detected time column, or None if not found

    """
    # Check overrides first
    if overrides and hasattr(df, "_source_file"):
        fname = os.path.basename(df._source_file)
        if fname in overrides:
            return overrides[fname]

    cols_lower = {col: col.lower() for col in df.columns}

    # 1. Explicit 'updatetime' check
    if "updatetime" in df.columns:
        return "updatetime"

    # 2. Check column name contains time keyword
    for col, col_l in cols_lower.items():
        if any(kw in col_l for kw in TIME_KEYWORDS):
            return col

    # 3. Fallback: check if any column parses as datetime (>80% parseable)
    # Skip numeric columns to avoid false date matches (integers become Unix timestamps)
    for col in df.columns:
        if pd.api.types.is_numeric_dtype(df[col]):
            continue
        try:
            parsed = pd.to_datetime(df[col], errors="coerce")
            parse_ratio = parsed.notna().mean()
            # Only match if >80% parseable AND <100% (excludes columns that parse as all NaT)
            if parse_ratio > 0.8 and parse_ratio < 1.0:
                return col
        except Exception:
            continue

    return None


class PKStrategy:
    """Base class for primary key generation strategies."""

    def __init__(self, name: str):
        self.name = name
        self.pk_column = "pk"

    def compute_pk(self, df: pd.DataFrame) -> pd.Series:
        """Compute primary keys for each row.

        Args:
            df: Input DataFrame

        Returns:
            Series of MD5 hashes as PKs

        """
        raise NotImplementedError

    def describe(self) -> str:
        """Return description of the PK strategy."""
        return self.name


class DirectPKStrategy(PKStrategy):
    """Use a single column directly as PK (e.g., visit ID)."""

    def __init__(self, pk_column_name: str):
        super().__init__(f"direct({pk_column_name})")
        self.source_col = pk_column_name

    def compute_pk(self, df: pd.DataFrame) -> pd.Series:
        if self.source_col not in df.columns:
            msg = f"Required column '{self.source_col}' not found in DataFrame"
            raise ValueError(
                msg,
            )
        return df[self.source_col].astype(str)

    def describe(self) -> str:
        return f"{self.name} (direct)"


class ConcatHashStrategy(PKStrategy):
    """Concatenate columns with delimiter and hash."""

    def __init__(self, columns: list[str], delimiter: str = "|"):
        name = "md5(" + "|".join(columns) + ")"
        super().__init__(name)
        self.columns = columns
        self.delimiter = delimiter

    def compute_pk(self, df: pd.DataFrame) -> pd.Series:
        for col in self.columns:
            if col not in df.columns:
                msg = f"Required column '{col}' not found in DataFrame"
                raise ValueError(msg)

        parts = df[self.columns[0]].astype(str)
        for col in self.columns[1:]:
            parts += self.delimiter + df[col].astype(str)

        return parts.apply(lambda s: hashlib.md5(s.encode()).hexdigest())


class GUIDHashStrategy(PKStrategy):
    """Hash combination of GUID columns with row rank for uniqueness."""

    def __init__(self, guid_columns: list[str], group_by: str | None = None):
        name = "md5(" + "+".join(guid_columns) + ")"
        if group_by:
            name += f"+rank({group_by})"
        super().__init__(name)
        self.guid_columns = [c for c in guid_columns if c]
        self.group_by = group_by

    def compute_pk(self, df: pd.DataFrame) -> pd.Series:
        # Calculate row rank within groups if needed
        if self.group_by and self.group_by in df.columns:
            df["_row_rank"] = df.groupby(self.group_by, dropna=False).cumcount()

        # Build parts from non-null GUIDs
        parts = pd.Series([""] * len(df), index=df.index)
        for col in self.guid_columns:
            if col not in df.columns:
                continue
            mask = df[col].notna()
            if mask.any():
                parts[mask] += f"{col}:" + df.loc[mask, col].astype(str) + "|"

        # Add rank if available
        if "_row_rank" in df.columns:
            parts += "rank:" + df["_row_rank"].astype(str)

        result = parts.apply(
            lambda s: hashlib.md5(s.encode()).hexdigest(),
        )

        # Cleanup temporary column
        if "_row_rank" in df.columns:
            df = df.drop(columns=["_row_rank"])

        return result


class PatientTimeStrategy(PKStrategy):
    """Hash patient_id + timestamp with row rank for uniqueness."""

    def __init__(self, patient_col: str, time_col: str):
        name = f"md5({patient_col}|{time_col}+rank)"
        super().__init__(name)
        self.patient_col = patient_col
        self.time_col = time_col

    def compute_pk(self, df: pd.DataFrame) -> pd.Series:
        # Calculate row rank within patient-time groups
        df["_row_rank"] = df.groupby(
            [self.patient_col, self.time_col],
            dropna=False,
        ).cumcount()

        parts = (
            df[self.patient_col].astype(str)
            + "|"
            + df[self.time_col].astype(str)
            + "|rank:"
            + df["_row_rank"].astype(str)
        )

        result = parts.apply(
            lambda s: hashlib.md5(s.encode()).hexdigest(),
        )
        df = df.drop(columns=["_row_rank"])

        return result


class RowHashStrategy(PKStrategy):
    """Hash all columns in a row for uniqueness detection."""

    def __init__(self, drop_first_cols: list[str] | None = None):
        name = "md5(all_columns)"
        super().__init__(name)
        self.drop_first = drop_first_cols or []

    def compute_pk(self, df: pd.DataFrame) -> pd.Series:
        cols_to_hash = [c for c in df.columns if c not in self.drop_first]
        parts = df[cols_to_hash].astype(str).agg("|".join, axis=1)
        return parts.apply(lambda s: hashlib.md5(s.encode()).hexdigest())


def detect_strategy(df: pd.DataFrame, filename: str) -> PKStrategy:
    """Automatically detect appropriate PK strategy based on column names.

    Args:
        df: Input DataFrame
        filename: Source filename for context

    Returns:
        Appropriate PKStrategy instance

    """
    cols_lower = {col.lower(): col for col in df.columns}

    # Bloods strategy: serviceguid + analyte name
    if (
        "clientvisit_serviceguid" in cols_lower
        and "basicobs_itemname_analysed" in cols_lower
    ):
        return ConcatHashStrategy(
            [
                cols_lower["clientvisit_serviceguid"],
                cols_lower["basicobs_itemname_analysed"],
            ],
        )

    # COVID strategy: visit ID directly
    if "clientvisit_visitidcode" in cols_lower:
        return DirectPKStrategy(cols_lower["clientvisit_visitidcode"])

    # Documents strategy: GUID columns + rank within document
    guid_cols = [
        cols_lower.get("document_guid"),
        cols_lower.get("observation_guid"),
        cols_lower.get("basicobs_guid"),
        cols_lower.get("clientvisit_serviceguid"),
    ]
    if "document_guid" in df.columns or any(c for c in guid_cols if c):
        return GUIDHashStrategy(
            [c for c in guid_cols if c],
            group_by=cols_lower.get("document_guid"),
        )

    # Ascribe translog: patient ID + logdatetime
    if "client_idcode" in cols_lower and "logdatetime" in cols_lower:
        return PatientTimeStrategy(
            cols_lower["client_idcode"],
            cols_lower["logdatetime"],
        )

    # Default: hash all columns with row rank
    return RowHashStrategy()


class SchemaGenerator:
    """Generate SQL DDL and JSON schema from DataFrames."""

    TYPE_MAP: ClassVar[dict[str, str]] = {
        "int64": "BIGINT",
        "int32": "INTEGER",
        "float64": "DOUBLE PRECISION",
        "float32": "REAL",
        "bool": "BOOLEAN",
        "object": "TEXT",
        "datetime64[ns]": "TIMESTAMP",
    }

    TIMESTAMP_COLS: ClassVar[set[str]] = {
        "updatetime",
        "updatetime_x",
        "updatetime_y",
        "basicobs_entered",
        "observationdocument_recordeddtm",
        "logdatetime",
        "created_at",
        "updated_at",
        "recorded_at",
        "timestamp",
        "dt",
    }

    GUID_COLS: ClassVar[set[str]] = {
        "document_guid",
        "observation_guid",
        "basicobs_guid",
        "clientvisit_serviceguid",
        "client_universalnumber",
        "client_idcode",
        "patient_guid",
        "visit_guid",
    }

    STRATEGY_TYPE_MAP: ClassVar[dict[type, str]] = {
        DirectPKStrategy: "direct",
        ConcatHashStrategy: "concat_hash",
        GUIDHashStrategy: "guid_hash",
        PatientTimeStrategy: "patient_time",
        RowHashStrategy: "row_hash",
    }

    def __init__(self, filename: str):
        self.filename = filename
        self.table_name = (
            Path(filename).stem.lower().replace(" ", "_").replace("-", "_")
        )
        self.schema_info = {}
        self.sql_lines = []

    def add_dataframe(self, df: pd.DataFrame, strategy: PKStrategy) -> dict:
        """Add schema info for a DataFrame.

        Args:
            df: Processed DataFrame with PK column
            strategy: PK generation strategy used

        Returns:
            Schema info dictionary

        """
        columns = []
        col_defs = []

        for col in df.columns:
            if col == "pk":
                sql_type = "TEXT"
                is_pk = True
                nullable = False
            elif col.startswith("_"):
                # Skip temporary columns starting with _
                continue
            elif col in self.TIMESTAMP_COLS:
                sql_type = "TIMESTAMP"
            elif col in self.GUID_COLS:
                sql_type = "BIGINT"
            else:
                dtype = str(df[col].dtype)
                if dtype == "object" and pd.api.types.is_datetime64_any_dtype(df[col]):
                    sql_type = "TIMESTAMP"
                else:
                    sql_type = self.TYPE_MAP.get(dtype, "TEXT")

            nullable = bool(df[col].isnull().any() if col != "pk" else False)

            columns.append(
                {
                    "name": col,
                    "dtype": sql_type,
                    "nullable": nullable,
                    "primary_key": (col == "pk"),
                },
            )

            not_null = " NOT NULL" if (is_pk or not nullable) else ""
            pk_clause = " PRIMARY KEY" if (col == "pk") else ""
            col_defs.append(f"    {col} {sql_type}{not_null}{pk_clause}")

        self.STRATEGY_TYPE_MAP.get(type(strategy), "custom")

        schema_info = {
            "source_file": self.filename,
            "table_name": self.table_name,
            "pk_strategy": strategy.describe(),
            "pk_column": "pk",
            "row_count": int(df.shape[0]),
            "duplicate_pk_count": 0,  # Set after deduplication
            "columns": columns,
        }

        sql = (
            f"-- Source: {self.filename}\n"
            f"-- PK Strategy: {strategy.describe()}\n"
            f"CREATE TABLE {self.table_name} (\n" + ",\n".join(col_defs) + "\n);\n"
        )

        self.schema_info[self.table_name] = schema_info
        self.sql_lines.append(sql)

        return schema_info

    def to_sql(self, output_path: str | None = None) -> str:
        """Write SQL schema to file or return as string."""
        sql_content = "\n".join(self.sql_lines)
        if output_path:
            with open(output_path, "w") as f:
                f.write(sql_content)
        return sql_content

    def to_json(self, output_path: str | None = None) -> dict:
        """Write schema info to JSON file or return as dict."""
        if output_path:
            os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
            with open(output_path, "w") as f:
                json.dump(self.schema_info, f, indent=2)
        return self.schema_info

    def get_sql_lines(self) -> list[str]:
        """Return SQL DDL lines."""
        return self.sql_lines


class CSVProcessor:
    """Process CSV files: add PKs, deduplicate, generate schema."""

    def __init__(
        self,
        input_folder: str,
        output_folder: str | None = None,
        pk_strategies: dict[str, PKStrategy] | None = None,
        time_column_overrides: dict[str, str] | None = None,
        drop_full_duplicates: bool = True,
        max_rows_sample: int = 5000,
    ):
        """Initialize processor.

        Args:
            input_folder: Folder containing source CSV files
            output_folder: Folder for processed files (defaults to input_folder/with_pks)
            pk_strategies: Dict of filename -> PKStrategy for manual override
            time_column_overrides: Dict of filename -> time_column for datetime detection
            drop_full_duplicates: Whether to drop rows that are fully identical
            max_rows_sample: Max rows to load for schema inference

        """
        self.input_folder = Path(input_folder)
        self.output_folder = Path(output_folder or input_folder / "with_pks")
        self.pk_strategies = pk_strategies or {}
        self.time_column_overrides = time_column_overrides or {}
        self.drop_full_duplicates = drop_full_duplicates
        self.max_rows_sample = max_rows_sample

        # Results storage
        self.processed_files = []
        self.schema_generator = None

    def load_csv(self, filename: str) -> pd.DataFrame:
        """Load CSV file, removing unnamed columns."""
        filepath = self.input_folder / filename
        df = pd.read_csv(filepath, nrows=self.max_rows_sample + 100)

        # Remove unnamed index columns
        return df.loc[:, ~df.columns.str.startswith("Unnamed")]

    def process_file(
        self,
        filename: str,
        strategy: PKStrategy = None,
        schema_only: bool = False,
    ) -> tuple[pd.DataFrame, dict]:
        """Process a single CSV file.

        Args:
            filename: CSV filename
            strategy: PK generation strategy (auto-detected if None)
            schema_only: If True, only read and return schema info

        Returns:
            Tuple of (processed DataFrame, schema info)

        """
        filepath = self.input_folder / filename

        # Load full file for processing
        df = pd.read_csv(filepath)
        df = df.loc[:, ~df.columns.str.startswith("Unnamed")]

        # Save source filename for time column override lookup
        df._source_file = str(filepath)

        # Auto-detect strategy if not provided
        if strategy is None:
            strategy = detect_strategy(df, filename)

        # Apply PK generation
        pk_values = strategy.compute_pk(df)
        df.insert(0, "pk", pk_values)

        # Drop fully identical rows (keep first occurrence)
        before_drop = len(df)
        df = df.drop_duplicates(
            subset=df.columns.difference(["pk"]),
            keep="first",
        )

        if self.drop_full_duplicates and len(df) < before_drop:
            print(
                f"    Dropped {before_drop - len(df)} full duplicate rows → {len(df)} rows",
            )

        # Recalculate PKs after deduplication
        pk_values = strategy.compute_pk(df)
        df["pk"] = pk_values

        # Calculate duplicate count
        dupes = int(df["pk"].duplicated().sum())

        if schema_only:
            return df.iloc[100:200], None  # Sample for schema inference

        # Generate schema
        schema_info = {
            "source_file": filename,
            "table_name": Path(filename).stem.lower(),
            "pk_strategy": strategy.describe(),
            "pk_column": "pk",
            "row_count": len(df),
            "duplicate_pk_count": dupes,
        }

        # Save processed file
        output_path = self.output_folder / filename
        os.makedirs(self.output_folder, exist_ok=True)
        df.to_csv(output_path, index=False)

        print(f"    ✓ {len(df):,} rows saved to {output_path}")

        return df, schema_info

    def process_all(
        self,
        filenames: list[str] | None = None,
        verbose: bool = True,
    ) -> dict:
        """Process all CSV files in input folder.

        Args:
            filenames: List of filenames to process (auto-discover if None)
            verbose: Print progress

        Returns:
            Schema info dictionary

        """
        os.makedirs(self.output_folder, exist_ok=True)

        # Auto-discover CSV files if not specified
        if filenames is None:
            filenames = [f for f in os.listdir(self.input_folder) if f.endswith(".csv")]

        if verbose:
            print(f"Found {len(filenames)} CSV files: {filenames}\n")

        schema_info = {}

        # Initialize schema generator
        self.schema_generator = SchemaGenerator("batch_process")

        for filename in filenames:
            filepath = self.input_folder / filename

            if not filepath.exists():
                if verbose:
                    print(f"  ⚠ Skipping {filename} (not found)")
                continue

            if verbose:
                print(f"Processing {filename}...")

            try:
                df, _info = self.process_file(filename)

                # Build SQL schema using processed data
                sql_gen = SchemaGenerator(filename)

                # Find detected strategy for this file
                if filename in self.pk_strategies:
                    strategy = self.pk_strategies[filename]
                else:
                    strategy = detect_strategy(df.copy(), filename)

                _ = sql_gen.add_dataframe(df, strategy)

                schema_info.update(sql_gen.schema_info)

            except Exception as e:
                if verbose:
                    print(f"    ✗ Error: {e}")
                raise

        # Write final outputs
        self._write_outputs(schema_info)

        return schema_info

    def _write_outputs(self, schema_info: dict):
        """Write SQL and JSON output files."""
        sql_path = self.input_folder / "schema.sql"
        json_path = self.input_folder / "schema.json"

        # Build combined SQL
        sql_lines = []
        for table_name, info in schema_info.items():
            col_defs = []

            for col in info["columns"]:
                not_null = (
                    " NOT NULL" if (col["primary_key"] or not col["nullable"]) else ""
                )
                pk_clause = " PRIMARY KEY" if col["primary_key"] else ""
                col_defs.append(
                    f"    {col['name']} {col['dtype']}{not_null}{pk_clause}",
                )

            sql_lines.append(
                f"-- Source: {info['source_file']}\n"
                f"-- PK Strategy: {info['pk_strategy']}\n"
                f"CREATE TABLE {table_name} (\n" + ",\n".join(col_defs) + "\n);\n",
            )

        with open(sql_path, "w") as f:
            f.write("\n".join(sql_lines))

        with open(json_path, "w") as f:
            json.dump(schema_info, f, indent=2)

        if self.schema_generator:
            self.schema_generator.sql_lines = sql_lines

        print(f"\nschema.sql:  {Path(sql_path).stat().st_size:,} bytes")
        print(f"schema.json: {Path(json_path).stat().st_size:,} bytes")


def main():
    """CLI entry point."""
    import argparse

    parser = argparse.ArgumentParser(
        description="Process CSV files: add primary keys and generate schema",
    )

    parser.add_argument(
        "input_folder",
        help="Input folder containing CSV files",
    )
    parser.add_argument(
        "-o",
        "--output-folder",
        help="Output folder for processed files (default: input_folder/with_pks)",
    )
    parser.add_argument(
        "-f",
        "--files",
        nargs="+",
        help="Specific files to process (defaults to all .csv files)",
    )
    parser.add_argument(
        "--strategy-file",
        help="JSON file mapping filenames to PK strategies",
    )
    parser.add_argument(
        "--time-overrides",
        help="JSON file mapping filenames to time column names",
    )
    parser.add_argument(
        "-s",
        "--sql-only",
        action="store_true",
        help="Only generate SQL schema, don't process files",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Print detailed progress",
    )

    args = parser.parse_args()

    # Load strategy overrides if provided
    pk_strategies = {}
    if args.strategy_file:
        with open(args.strategy_file) as f:
            strategies_json = json.load(f)

        for filename, strategy_config in strategies_json.items():
            strategy_type = strategy_config.get("type")

            if strategy_type == "direct":
                pk_strategies[filename] = DirectPKStrategy(strategy_config["column"])
            elif strategy_type == "concat_hash":
                pk_strategies[filename] = ConcatHashStrategy(
                    strategy_config["columns"],
                    delimiter=strategy_config.get("delimiter", "|"),
                )
            elif strategy_type == "guid_hash":
                pk_strategies[filename] = GUIDHashStrategy(
                    strategy_config["columns"],
                    group_by=strategy_config.get("group_by"),
                )
            elif strategy_type == "patient_time":
                pk_strategies[filename] = PatientTimeStrategy(
                    strategy_config["patient_column"],
                    strategy_config["time_column"],
                )

    # Load time column overrides
    time_overrides = {}
    if args.time_overrides:
        with open(args.time_overrides) as f:
            time_overrides = json.load(f)

    processor = CSVProcessor(
        input_folder=args.input_folder,
        output_folder=args.output_folder,
        pk_strategies=pk_strategies or None,
        time_column_overrides=time_overrides,
        drop_full_duplicates=True,
    )

    processor.process_all(
        filenames=args.files,
        verbose=not args.sql_only and args.verbose,
    )


if __name__ == "__main__":
    main()
