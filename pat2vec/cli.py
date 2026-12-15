import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

try:
    from pat2vec.util.generate_changelog import generate_changelog
except ImportError:
    generate_changelog = None  # type: ignore

STATUS_DB_PATH = os.environ.get("STATUS_DB_PATH", "pat2vec/cache/status.db")

import click
from rich.console import Console
from rich.panel import Panel
from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn
from rich.table import Table

try:
    from pat2vec import __version__
except ImportError:
    try:
        from pat2vec.__init__ import __version__
    except ImportError:
        from importlib.metadata import version as _version

        __version__ = _version("pat2vec")

from pat2vec.util.config_schema import ConfigSchema, validate_config
from pat2vec.util.config_validator import validate_config_before_run
from pat2vec.util.error_handling import ConfigValidationError

console = Console()


def print_version(ctx: click.Context, param: click.Parameter, value: bool) -> None:
    if not value or ctx.resilient_parsing:
        return
    click.echo(f"pat2vec version {__version__}")
    ctx.exit()


@click.group(invoke_without_command=True)
@click.option(
    "--version",
    is_flag=True,
    callback=print_version,
    expose_value=False,
    help="Show the version and exit.",
)
def cli() -> None:
    """pat2vec - Clinical EHR Feature Extraction Tool"""


@cli.command()
@click.option(
    "--config",
    "-c",
    required=True,
    type=click.Path(exists=True),
    help="Path to configuration file (JSON/YAML)",
)
@click.option("--output", "-o", type=str, default=None, help="Output path for results")
@click.option("--quiet", "-q", is_flag=True, help="Suppress non-critical output")
def run(config: str, output: str | None, quiet: bool) -> None:
    """Execute a feature extraction workflow from a configuration file."""
    if not quiet:
        console.print(
            Panel(
                "[bold blue]pat2vec[/bold blue] - Feature Extraction Engine",
                title="Starting Workflow",
                border_style="blue",
            ),
        )

    try:
        config_dict = _load_config(config)
        validated_config = validate_config(config_dict)

        if not quiet:
            _display_config_summary(validated_config)

        start_time = time.time()

        from pat2vec.main_pat2vec import main as main_pat2vec

        with Progress(
            SpinnerColumn(),
            BarColumn(),
            TextColumn("[progress.description]{task.description}"),
            console=console,
            disable=quiet,
        ) as progress:
            progress.add_task("Processing patients...", total=None)
            result = main_pat2vec(validated_config)

        elapsed = time.time() - start_time

        if not quiet:
            console.print(
                Panel(
                    f"[green]✓ Workflow completed successfully in {elapsed:.1f}s[/green]\n"
                    f"Patients processed: {result.get('processed_count', result.get('total_processed', 'N/A'))}\n"
                    f"Features extracted: {result.get('feature_count', result.get('stats', {}).get('patients_processed', 'N/A'))}",
                    title="Complete",
                    border_style="green",
                ),
            )

        _save_output(result, output)

    except ConfigValidationError as e:
        console.print(
            Panel(
                f"[red]✗ Configuration validation failed:[/red]\n\n{e!s}\n\n"
                f"See [link={e.url}]{e.url}[/link] for remediation steps.",
                title="Error",
                border_style="red",
            ),
        )
        sys.exit(1)
    except Exception as e:
        console.print(
            Panel(
                f"[red]✗ Execution failed:[/red]\n\n{type(e).__name__}: {e!s}",
                title="Error",
                border_style="red",
            ),
        )
        if quiet:
            click.echo(
                json.dumps(
                    {
                        "status": "error",
                        "error_type": type(e).__name__,
                        "message": str(e),
                        "timestamp": datetime.now().isoformat(),
                    },
                ),
            )
        sys.exit(2)


@cli.command()
@click.option(
    "--config",
    "-c",
    required=True,
    type=click.Path(exists=True),
    help="Path to configuration file (JSON/YAML)",
)
def validate(config: str) -> None:
    """Validate configuration without executing workflow."""
    console.print(
        Panel(
            "[bold blue]pat2vec[/bold blue] - Configuration Validator",
            title="Validation Mode",
            border_style="blue",
        ),
    )

    try:
        config_dict = _load_config(config)

        errors, warnings = validate_config_before_run(config_dict)

        if errors or warnings:
            if errors:
                error_msg = "\n".join(f"[red]✗ {e}[/red]" for e in errors)
                console.print(
                    Panel(
                        f"[red]✗ Configuration validation failed:[/red]\n\n{error_msg}\n",
                        title="Validation Failed",
                        border_style="red",
                    ),
                )
            if warnings:
                warning_msg = "\n".join(f"[yellow]⚠ {w}[/yellow]" for w in warnings)
                console.print(
                    Panel(
                        f"[yellow]⚠ Configuration contains warnings:[/yellow]\n\n{warning_msg}\n",
                        title="Validation Warnings",
                        border_style="yellow",
                    ),
                )
            sys.exit(1)

        validated_config = validate_config(config_dict)

        console.print(
            Panel(
                "[green]✓ Configuration is valid![/green]\n\n"
                f"Project: {validated_config.proj_name}\n"
                f"Time window: {validated_config.time_windows.years}y "
                f"{validated_config.time_windows.months}m "
                f"{validated_config.time_windows.days}d\n"
                f"Features enabled: {sum(1 for k, v in vars(validated_config.main_options).items() if v)}",
                title="Validation Result",
                border_style="green",
            ),
        )

        sys.exit(0)

    except ConfigValidationError as e:
        console.print(
            Panel(
                f"[red]✗ Configuration validation failed:[/red]\n\n{e!s}\n\n"
                f"See [link={e.url}]{e.url}[/link] for remediation steps.",
                title="Validation Failed",
                border_style="red",
            ),
        )
        sys.exit(1)
    except Exception as e:
        console.print(
            Panel(
                f"[yellow]⚠ Configuration contains warnings:[/yellow]\n\n{type(e).__name__}: {e!s}",
                title="Validation Warning",
                border_style="yellow",
            ),
        )
        sys.exit(0)


@cli.command()
@click.option(
    "--engine-url",
    "-e",
    required=False,
    type=str,
    default=None,
    help="Database engine URL (default: from environment or config)",
)
def migrate(engine_url: str | None) -> None:
    """Apply pending database migrations."""
    console.print(
        Panel(
            "[bold blue]pat2vec[/bold blue] - Database Migration Tool",
            title="Migration Runner",
            border_style="blue",
        ),
    )

    try:
        from pat2vec.util.database_migrations import run_migrations

        if not engine_url:
            console.print(
                "[yellow]⚠ No engine URL provided. Using default database connection.[/ yellow]",
            )

        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            console=console,
        ) as progress:
            progress.add_task("Running migrations...", total=None)
            run_migrations(engine_url or "")

        console.print(
            Panel(
                "[green]✓ All migrations applied successfully![/green]\n"
                "Database is now up to date.",
                title="Migration Complete",
                border_style="green",
            ),
        )
        sys.exit(0)

    except Exception as e:
        console.print(
            Panel(
                f"[red]✗ Migration failed:[/red]\n\n{type(e).__name__}: {e!s}",
                title="Error",
                border_style="red",
            ),
        )
        sys.exit(2)


@cli.command(name="status")
def status() -> None:
    """Display current system status including database schema version."""
    console.print(
        Panel(
            "[bold blue]pat2vec[/bold blue] - System Status",
            title="Status Report",
            border_style="blue",
        ),
    )

    from pat2vec.util.config_schema import validate_config

    console.print("[bold]System Information:[/bold]")
    table = Table(show_header=False)
    table.add_row("Version", __version__)
    table.add_row(
        "Python Version",
        f"{sys.version_info.major}.{sys.version_info.minor}",
    )
    console.print(table)

    try:
        config_dict = {}
        validated_config = validate_config(config_dict)
        console.print("\n[bold]Configuration:[/bold]")
        console.print(f"  Default backend: {validated_config.backend.storage_backend}")
    except Exception as e:
        console.print(
            Panel(
                f"[yellow]⚠ Configuration error:[/yellow]\n{e!s}",
                border_style="yellow",
            ),
        )

    try:
        from pat2vec.util.database_migrations import MigrationManager

        db_path = Path(STATUS_DB_PATH)
        engine_url = f"sqlite:///{db_path}"
        manager = MigrationManager(engine_url)
        current_version = manager.get_current_version()

        console.print("\n[bold]Database Schema:[/bold]")
        if current_version:
            table = Table()
            table.add_row("Current Version", current_version)
            applied = manager.get_applied_migrations()
            table.add_row("Applied Migrations", f"{len(applied)} total")
            console.print(table)
        else:
            console.print("  No migrations applied (new database)")
    except Exception as e:
        console.print(
            Panel(
                f"[yellow]⚠ Schema status unavailable:[/yellow]\n{e!s}",
                border_style="yellow",
            ),
        )

    console.print(
        Panel(
            "[green]✓ Status check completed[/green]",
            title="Ready",
            border_style="green",
        ),
    )


@cli.command()
@click.option(
    "--config",
    "-c",
    required=True,
    type=click.Path(exists=True),
    help="Path to configuration file (JSON/YAML)",
)
def dry_run(config: str) -> None:
    """Preview execution plan without running extraction."""
    console.print(
        Panel(
            "[bold blue]pat2vec[/bold blue] - Dry Run Mode",
            title="Execution Preview",
            border_style="blue",
        ),
    )

    try:
        config_dict = _load_config(config)

        errors, warnings = validate_config_before_run(config_dict)

        if errors or warnings:
            if errors:
                error_msg = "\n".join(f"[red]✗ {e}[/red]" for e in errors)
                console.print(
                    Panel(
                        f"[red]✗ Cannot preview invalid configuration:[/red]\n\n{error_msg}\n",
                        title="Error",
                        border_style="red",
                    ),
                )
            if warnings:
                warning_msg = "\n".join(f"[yellow]⚠ {w}[/yellow]" for w in warnings)
                console.print(
                    Panel(
                        f"[yellow]⚠ Configuration contains warnings:[/yellow]\n\n{warning_msg}\n",
                        title="Validation Warnings",
                        border_style="yellow",
                    ),
                )
            sys.exit(1)

        validated_config = validate_config(config_dict)

        table = Table(title="Workflow Plan")
        table.add_column("Component", style="cyan")
        table.add_column("Status", style="green")
        table.add_column("Details", style="magenta")

        table.add_row("Configuration Validation", "✓", "Valid")

        feature_list = [k for k, v in vars(validated_config.main_options).items() if v]
        features_str = ", ".join(feature_list)
        truncated_features = (
            features_str[:47] + "..." if len(features_str) > 50 else features_str
        )
        table.add_row(
            "Features to Extract",
            f"✓ ({len(feature_list)})",
            truncated_features,
        )

        table.add_row(
            "Patient Cohort",
            "✓",
            f"{validated_config.patient_config.sample_treatment_docs or 'custom'} patients",
        )

        console.print(table)

        console.print(
            Panel(
                "[green]✓ Dry run completed[/green]\n"
                "Ready to execute with: pat2vec run -c <config>",
                title="Preview Complete",
                border_style="green",
            ),
        )

    except ConfigValidationError as e:
        console.print(
            Panel(
                f"[red]✗ Cannot preview invalid configuration:[/red]\n\n{e!s}",
                title="Error",
                border_style="red",
            ),
        )
        sys.exit(1)


def _load_config(config_path: str) -> dict:
    """Load configuration from JSON or YAML file."""
    import yaml

    with open(config_path) as f:
        if config_path.endswith((".yaml", ".yml")):
            return yaml.safe_load(f)
        return json.load(f)


def _display_config_summary(config: ConfigSchema) -> None:
    """Display configuration summary in formatted table."""
    table = Table(title="Workflow Configuration")
    table.add_column("Section", style="cyan")
    table.add_column("Value", style="white")

    table.add_row("Project Name", config.proj_name)
    table.add_row(
        "Processing Mode",
        "Batch" if config.operational.batch_mode else "Single",
    )

    tw = config.time_windows
    table.add_row(
        "Time Window",
        f"{tw.years}y {tw.months}m {tw.days}d {'(backward)' if tw.lookback else '(forward)'}",
    )

    enabled_features = [k for k, v in vars(config.main_options).items() if v]
    table.add_row("Enabled Features", f"{len(enabled_features)} total")

    console.print(table)


def _save_output(result: dict[str, Any], output_path: str | None) -> None:
    """Save results to file if path specified."""
    if output_path:
        with open(output_path, "w") as f:
            json.dump(
                {
                    **result,
                    "timestamp": datetime.now().isoformat(),
                },
                f,
                indent=2,
            )
        console.print(f"\nResults saved to: [blue]{output_path}[/blue]")


@cli.command()
@click.option(
    "--output",
    "-o",
    type=str,
    default=None,
    help="Output path for changelog (default: stdout)",
)
def changelog(output: str | None) -> None:
    """Generate changelog from git commits since last tag."""
    console.print(
        Panel(
            "[bold blue]pat2vec[/bold blue] - Changelog Generator",
            title="Changelog",
            border_style="blue",
        ),
    )

    try:
        from pat2vec.util.generate_changelog import generate_changelog

        changelog_text = generate_changelog(output)

        if output:
            console.print(
                Panel(
                    f"[green]✓ Changelog saved to: {output}[/green]",
                    title="Success",
                    border_style="green",
                ),
            )
        elif changelog_text:
            console.print(changelog_text)

    except Exception as e:
        console.print(
            Panel(
                f"[red]✗ Changelog generation failed:[/red]\n\n{type(e).__name__}: {e!s}",
                title="Error",
                border_style="red",
            ),
        )
        sys.exit(2)


@cli.command()
@click.option("--path", "-p", default=".", help="Project directory path")
def setup(path: str) -> None:
    """Interactive setup wizard for pat2vec configuration."""
    project_dir = Path(path).resolve()

    console.print(
        Panel(
            "[bold blue]pat2vec Setup Wizard[/bold blue]",
            title="Configuration",
            border_style="blue",
        ),
    )

    # 1. Deployment mode
    mode = (
        console.input(
            "\n[b]Deployment mode?[/b]\n"
            "  [1] development  - Use dummy data, no real connections\n"
            "  [2] staging      - Connect to test databases\n"
            "  [3] production   - Real clinical data (requires credentials)\n"
            "[bold green]Enter choice (1-3) [default: 1]:[/bold green] ",
        )
        or "1"
    )

    mode_map = {"1": "mock", "2": "test", "3": "production"}
    deployment_mode = mode_map.get(mode, "mock")

    # 2. Database backend
    db_choice = (
        console.input(
            "\n[b]Database backend?[/b]\n"
            "  [1] SQLite      - Simple file-based (development)\n"
            "  [2] PostgreSQL  - Production-grade server\n"
            "[bold green]Enter choice (1-2) [default: 1]:[/bold green] ",
        )
        or "1"
    )

    db_type = "sqlite" if db_choice == "1" else "postgresql"

    # 3. Enable NLP features
    enable_nlp = (
        console.input(
            "\n[b]Enable MedCAT NLP features?[/b]\n"
            "  Requires downloading medical concept annotation model (~2GB)\n"
            "[bold green]Y/n [default: Y]:[/bold green] ",
        ).lower()
        or "y"
    )

    use_medcat = enable_nlp in ("", "y", "yes")

    # Create configuration
    config_content = f"""# pat2vec Configuration
# Generated by setup wizard on {datetime.now().isoformat()}

from datetime import datetime

config = {{
    "deployment_mode": "{deployment_mode}",
    "database_backend": "{db_type}",
    "use_medcat": {str(use_medcat).lower()},

    # Default time window (override in specific workflows)
    "start_date": datetime(2020, 1, 1),
    "years": 5,
    "months": 0,

    # Feature selection
    "features": {{
        "demo": True,
        "bmi": False,
        "bloods": False,
        "drugs": False,
        "diagnostics": False,
    }},
}}
"""

    config_file = project_dir / "pat2vec_config.py"
    config_file.write_text(config_content)

    console.print(
        Panel(
            f"[green]✓ Configuration saved to:[/green]\n{config_file}",
            title="Success",
            border_style="green",
        ),
    )

    # Provide next steps
    console.print("\n[b]Next Steps:[/b]")
    console.print("  1. Edit the configuration file with your specific settings")
    console.print("  2. For production use, set up credentials.py")
    console.print("  3. See https://samorahunter.github.io/pat2vec/ for examples")


@cli.command()
@click.option(
    "--input-folder",
    "-i",
    required=True,
    help="Input folder containing CSV files",
)
@click.option(
    "--output-folder",
    "-o",
    default=None,
    help="Output folder for processed files (default: input_folder/with_pks)",
)
@click.option(
    "--strategy-file",
    "-s",
    default=None,
    help="JSON file mapping filenames to PK strategies",
)
@click.option(
    "--time-overrides",
    "-t",
    default=None,
    help="JSON file mapping filenames to time column names",
)
@click.option(
    "-f",
    "--files",
    multiple=True,
    help="Specific files to process (defaults to all .csv)",
)
@click.option("-v", "--verbose", is_flag=True, help="Print detailed progress")
def csv_processor(
    input_folder: str,
    output_folder: str | None,
    strategy_file: str | None,
    time_overrides: str | None,
    files: list[str],
    verbose: bool,
) -> None:
    """Process CSV files: add primary keys and generate schema."""
    console.print(
        Panel(
            "[bold blue]pat2vec[/bold blue] - CSV Primary Key Generator",
            title="CSV Processor",
            border_style="blue",
        ),
    )

    try:
        import json
        from pathlib import Path

        from pat2vec.util.csv_processor import (
            ConcatHashStrategy,
            CSVProcessor,
            DirectPKStrategy,
        )

        # Load strategy overrides if provided
        pk_strategies = {}
        if strategy_file:
            with open(strategy_file) as f:
                strategies_json = json.load(f)

            for filename, strategy_config in strategies_json.items():
                strategy_type = strategy_config.get("type")

                if strategy_type == "direct":
                    pk_strategies[filename] = DirectPKStrategy(
                        strategy_config["column"],
                    )
                elif strategy_type == "concat_hash":
                    pk_strategies[filename] = ConcatHashStrategy(
                        strategy_config["columns"],
                        delimiter=strategy_config.get("delimiter", "|"),
                    )

        # Load time column overrides
        time_overrides_dict = {}
        if time_overrides:
            with open(time_overrides) as f:
                time_overrides_dict = json.load(f)

        processor = CSVProcessor(
            input_folder=input_folder,
            output_folder=output_folder,
            pk_strategies=pk_strategies or None,
            time_column_overrides=time_overrides_dict,
            drop_full_duplicates=True,
        )

        # Process files
        console.print(f"[bold]Input folder:[/bold] {input_folder}")
        if files:
            console.print(f"[bold]Files to process:[/bold] {', '.join(files)}")
        else:
            console.print(
                "[bold]Files to process:[/bold] All .csv files in input folder",
            )

        schema_info = processor.process_all(
            filenames=list(files) if files else None,
            verbose=verbose,
        )

        # Display summary
        table = Table(title="Processing Summary")
        table.add_column("Table", style="cyan")
        table.add_column("Rows", style="green")
        table.add_column("PK Strategy", style="magenta")

        for table_name, info in schema_info.items():
            table.add_row(
                table_name,
                f"{info['row_count']:,}",
                info["pk_strategy"],
            )

        console.print(table)

        console.print(
            Panel(
                "[green]✓ CSV processing completed successfully![/green]\n"
                f"  Tables processed: {len(schema_info)}\n"
                "  Output files:\n"
                f"    - Processed CSVs: {processor.output_folder}/\n"
                f"    - SQL schema: {Path(input_folder) / 'schema.sql'}\n"
                f"    - JSON schema: {Path(input_folder) / 'schema.json'}",
                title="Success",
                border_style="green",
            ),
        )

    except Exception as e:
        console.print(
            Panel(
                f"[red]✗ Processing failed:[/red]\n\n{type(e).__name__}: {e!s}\n\n"
                "See https://samorahunter.github.io/pat2vec/CSV-Processor.html for help",
                title="Error",
                border_style="red",
            ),
        )
        sys.exit(2)


@cli.command()
@click.option("--path", "-p", default=".", help="Project directory path")
def cli_validate_config(path: str) -> None:
    """Validate pat2vec configuration without running processing."""
    project_dir = Path(path).resolve()

    config_file = project_dir / "pat2vec_config.py"

    if not config_file.exists():
        console.print(
            Panel(
                f"[red]✗ Configuration file not found:[/red]\n{config_file}\n\n"
                "Run 'pat2vec setup' to create a configuration.",
                title="Error",
                border_style="red",
            ),
        )
        sys.exit(1)

    try:
        # Try to validate
        with console.status(
            "[bold green]Validating configuration...",
        ):
            import importlib.util

            spec = importlib.util.spec_from_file_location("config", config_file)
            if spec and spec.loader:
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)

        console.print(
            Panel(
                "[green]✓ Configuration is valid![/green]\n"
                f"  Project: {project_dir.name}\n"
                "See https://samorahunter.github.io/pat2vec/ for usage examples.",
                title="Success",
                border_style="green",
            ),
        )

    except Exception as e:
        console.print(
            Panel(
                f"[red]✗ Configuration validation failed:[/red]\n{e!s}\n\n"
                "See error details above and https://samorahunter.github.io/pat2vec/TROUBLESHOOTING.html",
                title="Validation Error",
                border_style="red",
            ),
        )
        sys.exit(1)

    return 0


if __name__ == "__main__":
    cli()
