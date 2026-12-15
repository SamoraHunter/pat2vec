"""Database Table Exporter for pat2vec

This module provides functionality to export database tables to CSV files with schema information.
Designed to be database-agnostic with support for multiple connection methods.

Usage:
    from pat2vec.util.database_exporter import DatabaseExporter, ExportConfig

    config = ExportConfig(
        server='localhost',
        driver='ODBC Driver 17 for SQL Server',
        databases={
            'mydb': 'mydb_tables'
        }
    )

    exporter = DatabaseExporter(config)
    exporter.export_all()
"""

import os
import sys
from dataclasses import dataclass

import pandas as pd
import sqlalchemy
from sqlalchemy.engine import URL


@dataclass
class ExportConfig:
    """Configuration for database table export."""

    server: str
    driver: str
    databases: dict[str, str]
    username: str | None = None
    password: str | None = None
    authentication_method: str = "windows"
    check_empty: bool = True

    @property
    def output_folders(self) -> dict[str, str]:
        """Map database names to their output folder names."""
        return self.databases


class DatabaseExporter:
    """Exports database tables to CSV files with schema information.

    Supports multiple authentication methods and can handle empty files
    based on configuration.

    Attributes:
        config: ExportConfig instance with connection and export settings

    """

    def __init__(self, config: ExportConfig):
        """Initialize the exporter with configuration.

        Args:
            config: ExportConfig containing database connections and export settings

        """
        self.config = config

    def get_db_engine(self, database: str) -> sqlalchemy.engine.Engine:
        """Create a SQLAlchemy engine for the specified database.

        Args:
            database: Database name to connect to

        Returns:
            Configured SQLAlchemy engine

        """
        if self.config.authentication_method == "windows":
            connection_string = (
                f"DRIVER={{{self.config.driver}}};"
                f"SERVER={self.config.server};"
                f"DATABASE={database};"
                "Trusted_Connection=yes;"
            )
        else:
            if not all([self.config.username, self.config.password]):
                msg = "Username and password required for non-Windows authentication"
                raise ValueError(
                    msg,
                )
            connection_string = (
                f"DRIVER={{{self.config.driver}}};"
                f"SERVER={self.config.server};"
                f"DATABASE={database};"
                f"UID={self.config.username};"
                f"PWD={self.config.password};"
            )

        connection_url = URL.create(
            "mssql+pyodbc",
            query={"odbc_connect": connection_string},
        )
        return sqlalchemy.create_engine(connection_url)

    def get_table_columns(
        self,
        connection: sqlalchemy.engine.Connection,
        schema: str,
        table_name: str,
    ) -> list:
        """Get columns and their data types for a specific table.

        Args:
            connection: Active database connection
            schema: Database schema name
            table_name: Table name to inspect

        Returns:
            List of (column_name, data_type) tuples

        """
        query = """
            SELECT COLUMN_NAME, DATA_TYPE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :table_name
            ORDER BY ORDINAL_POSITION
        """
        result = connection.execute(
            sqlalchemy.text(query),
            {"schema": schema, "table_name": table_name},
        )
        return result.fetchall()

    def _escape_table_name(self, schema: str, table: str) -> str:
        """Escape schema and table name for SQL queries.

        Validates that names contain only allowed characters to prevent injection.
        Uses SQL Server's bracket quoting [schema].[table].

        Args:
            schema: Database schema name
            table: Table name

        Returns:
            Properly escaped table identifier string

        """
        allowed_pattern = r"^[a-zA-Z0-9_$$.-]+$"
        import re

        if not re.match(allowed_pattern, schema):
            msg = f"Invalid schema name: {schema}"
            raise ValueError(msg)
        if not re.match(allowed_pattern, table):
            msg = f"Invalid table name: {table}"
            raise ValueError(msg)

        return f"[{schema}].[{table}]"

    def export_database_tables(
        self,
        db_name: str,
        output_folder: str,
    ) -> dict:
        """Export all tables from a database to CSV files.

        Args:
            db_name: Source database name
            output_folder: Destination folder for exported files

        Returns:
            Dict with export statistics including count of tables processed,
            schema file path, and any errors encountered

        """
        stats = {
            "tables_exported": 0,
            "tables_skipped": 0,
            "tables_failed": 0,
            "errors": [],
            "schema_file": None,
        }

        if not os.path.exists(output_folder):
            try:
                os.makedirs(output_folder)
                print(f"Created directory: {output_folder}")
            except OSError as e:
                print(f"Error creating directory {output_folder}: {e}")
                stats["errors"].append(f"Directory creation failed: {e}")
                return stats

        schema_info = []

        try:
            engine = self.get_db_engine(db_name)

            with engine.connect() as connection:
                schema_query = """
                    SELECT TABLE_SCHEMA, TABLE_NAME
                    FROM INFORMATION_SCHEMA.TABLES
                    WHERE TABLE_TYPE = 'BASE TABLE'
                    ORDER BY TABLE_SCHEMA, TABLE_NAME
                """
                tables_df = pd.read_sql(schema_query, connection)
                print(f"Found {len(tables_df)} tables.")

                for _, row in tables_df.iterrows():
                    schema = row["TABLE_SCHEMA"]
                    table = row["TABLE_NAME"]

                    try:
                        columns = self.get_table_columns(connection, schema, table)

                        for col_name, data_type in columns:
                            schema_info.append(
                                {
                                    "table_name": f"{schema}.{table}",
                                    "field_name": col_name,
                                    "data_type": data_type,
                                },
                            )

                        full_table_name = self._escape_table_name(schema, table)
                        csv_filename = os.path.join(
                            output_folder,
                            f"{schema}__{table}.csv",
                        )

                        if self.config.check_empty:
                            if os.path.exists(csv_filename):
                                with open(csv_filename) as file:
                                    first_char = file.read(1)
                                    if not first_char:
                                        print(
                                            f"Exporting '{schema}.{table}' as "
                                            f"'{csv_filename}' (file was empty).",
                                        )
                                    else:
                                        print(
                                            f"Skipped '{schema}.{table}' - "
                                            f"'{csv_filename}' already exists and is not empty.",
                                        )
                                        stats["tables_skipped"] += 1
                                        continue
                            else:
                                print(
                                    f"Exporting '{schema}.{table}' as '{csv_filename}'...",
                                )
                        else:
                            if os.path.exists(csv_filename):
                                print(
                                    f"Skipped '{schema}.{table}' - "
                                    f"'{csv_filename}' already exists.",
                                )
                                stats["tables_skipped"] += 1
                                continue
                            print(
                                f"Exporting '{schema}.{table}' as '{csv_filename}'...",
                            )

                        data_df = pd.read_sql(
                            f"SELECT * FROM {full_table_name}",
                            connection,
                        )
                        data_df.to_csv(csv_filename, index=False)

                        print(
                            f"  ✓ Table '{schema}.{table}' exported successfully "
                            f"({len(data_df)} rows)",
                        )
                        stats["tables_exported"] += 1

                    except Exception as e:
                        error_msg = f"Error exporting {schema}.{table}: {e}"
                        print(f"  ✗ {error_msg}")
                        stats["errors"].append(error_msg)
                        stats["tables_failed"] += 1

                if schema_info:
                    schema_df = pd.DataFrame(schema_info)
                    schema_csv = os.path.join(
                        output_folder,
                        f"{db_name}_schema_info.csv",
                    )
                    schema_df.to_csv(schema_csv, index=False)
                    print(f"\n✓ Schema information exported to '{schema_csv}'")
                    stats["schema_file"] = schema_csv
                else:
                    print("\n⚠ No schema information to export")

        except Exception as e:
            error_msg = f"Could not connect to database '{db_name}': {e}"
            print(f"CRITICAL ERROR: {error_msg}")
            stats["errors"].append(error_msg)

        return stats

    def export_all(self) -> dict[str, dict]:
        """Export all configured databases.

        Returns:
            Dict mapping database names to their export statistics

        """
        results = {}

        print("=" * 70)
        print("SQL Table Extraction Tool with Schema Export")
        print("=" * 70)
        print(f"Server: {self.config.server}")
        print(f"Check empty files: {self.config.check_empty}")
        print("=" * 70)

        for db_name, folder_name in self.config.databases.items():
            results[db_name] = self.export_database_tables(db_name, folder_name)

        print("\n" + "=" * 70)
        print("All operations complete.")
        print("=" * 70)

        return results


def main():
    """Main entry point for command-line usage."""
    import argparse

    parser = argparse.ArgumentParser(
        description="Export database tables to CSV files with schema information",
    )

    parser.add_argument(
        "--server",
        "-s",
        required=True,
        help="Server name/host address",
    )

    parser.add_argument(
        "--driver",
        "-d",
        default="ODBC Driver 17 for SQL Server",
        help="ODBC driver name (default: ODBC Driver 17 for SQL Server)",
    )

    parser.add_argument(
        "--database",
        "-db",
        nargs=2,
        action="append",
        metavar=("DB_NAME", "OUTPUT_FOLDER"),
        required=True,
        help="Database to export and output folder (can be specified multiple times)",
    )

    parser.add_argument(
        "--username",
        "-u",
        help="Username for SQL authentication",
    )

    parser.add_argument(
        "--password",
        "-p",
        help="Password for SQL authentication",
    )

    parser.add_argument(
        "--auth-method",
        choices=["windows", "sql"],
        default="windows",
        help="Authentication method (default: windows)",
    )

    parser.add_argument(
        "--skip-empty-check",
        action="store_true",
        help="Skip checking for empty files",
    )

    args = parser.parse_args()

    databases = dict(args.database)

    config = ExportConfig(
        server=args.server,
        driver=args.driver,
        databases=databases,
        username=args.username,
        password=args.password,
        authentication_method=args.auth_method,
        check_empty=not args.skip_empty_check,
    )

    exporter = DatabaseExporter(config)
    results = exporter.export_all()

    for db_name, stats in results.items():
        print(f"\n{db_name} Summary:")
        print(f"  Exported: {stats['tables_exported']}")
        print(f"  Skipped: {stats['tables_skipped']}")
        print(f"  Failed: {stats['tables_failed']}")

    return 0 if all(stats["tables_failed"] == 0 for stats in results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
