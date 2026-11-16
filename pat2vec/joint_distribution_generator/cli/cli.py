"""CLI interface for joint distribution generator."""

import argparse
import json
import logging
from pathlib import Path

from pat2vec.joint_distribution_generator.data_models.database import (
    DatabaseConfig,
    DatabaseType,
)
from pat2vec.joint_distribution_generator.database.helpers import (
    get_pat2vec_config,
)
from pat2vec.joint_distribution_generator.generators.main_generator import (
    JointDistributionGenerator,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def create_argument_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser."""
    parser = argparse.ArgumentParser(
        description="Generate synthetic patient data using joint distribution modeling.",
    )

    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    # Analyze command
    analyze_parser = subparsers.add_parser(
        "analyze",
        help="Analyze database and fit distributions",
    )
    analyze_parser.add_argument(
        "--db-path",
        required=True,
        help="Path to SQLite database",
    )
    analyze_parser.add_argument(
        "--db-type",
        choices=["legacy", "epic"],
        default="legacy",
        help="Database type (legacy or epic)",
    )
    analyze_parser.add_argument(
        "--output-dir",
        required=True,
        help="Directory to save analysis results",
    )
    analyze_parser.add_argument(
        "--patient-ids",
        nargs="+",
        help="Optional list of patient IDs to analyze",
    )

    # Generate command
    generate_parser = subparsers.add_parser(
        "generate",
        help="Generate synthetic data from analyzed distributions",
    )
    generate_parser.add_argument(
        "--config-path",
        required=True,
        help="Path to analysis config JSON file",
    )
    generate_parser.add_argument(
        "--num-patients",
        type=int,
        default=100,
        help="Number of patients to generate",
    )
    generate_parser.add_argument(
        "--records-per-patient",
        type=int,
        default=5,
        help="Average records per patient",
    )
    generate_parser.add_argument(
        "--output-dir",
        required=True,
        help="Directory to save generated data",
    )
    generate_parser.add_argument(
        "--output-format",
        choices=["json", "csv"],
        default="json",
        help="Output format",
    )

    return parser


def command_analyze(args: argparse.Namespace) -> None:
    """Handle analyze command."""
    db_type = DatabaseType.EPIC if args.db_type == "epic" else DatabaseType.LEGACY

    # Use get_pat2vec_config to properly load tables, time columns, value columns
    try:
        config = get_pat2vec_config(args.db_path)
    except Exception as e:
        logger.warning(f"Could not auto-detect pat2vec config: {e}")
        config = DatabaseConfig(
            db_type=db_type,
            db_path=args.db_path,
        )

    generator = JointDistributionGenerator(config)

    logger.info("Connecting to database...")
    if not generator.connect():
        logger.error("Failed to connect to database")
        return

    try:
        logger.info("Loading and analyzing data...")
        df = generator.load_and_analyze(
            patient_ids=args.patient_ids,
        )

        if df.empty:
            logger.warning("No data loaded")
            return

        # Fix: Call analyze_distributions() to learn distributions
        logger.info("Analyzing distributions...")
        results = generator.analyze_distributions()

        # Check we actually learned something
        if not results.get("categorical_distributions") and not results.get(
            "numeric_distributions",
        ):
            logger.error("No distributions were learned. Check data structure.")
            return

        # Save analysis
        output_path = Path(args.output_dir)
        output_path.mkdir(parents=True, exist_ok=True)

        timestamp = __import__("datetime").datetime.now().strftime("%Y%m%d_%H%M%S")

        # Save all learned distributions (categorical + numeric)
        dist_file = output_path / f"distributions_{timestamp}.json"
        with open(dist_file, "w") as f:
            import copy

            # Get a deep copy of distributions to avoid issues with numpy types
            dist_copy = {}
            for k, v in generator.distribution_sampler.distributions.items():
                if isinstance(v, dict):
                    dist_copy[k] = copy.deepcopy(v)
                else:
                    dist_copy[k] = v
            json.dump(dist_copy, f, indent=2)

        logger.info(f"Saved distributions to {dist_file}")

        # Save analysis config for easy generation later
        # Get list of columns that have been learned
        learned_columns = []
        for col, dist in generator.distribution_sampler.distributions.items():
            if (
                col not in ["source_table", "timestamp"]
                and "patient_id" not in col
                and isinstance(dist, dict)
                and dist.get("type")  # Verify it's actually learned
            ):
                learned_columns.append(col)

        config_dict = {
            "db_type": db_type.value,
            "db_path": args.db_path,
            "patient_ids": args.patient_ids or [],
            "output_dir": str(output_path),
            "timestamp": timestamp,
            "learned_columns": learned_columns,
            "categorical_columns": results.get("categorical_distributions", {}).keys(),
        }
        config_file = output_path / f"config_{timestamp}.json"
        with open(config_file, "w") as f:
            json.dump(config_dict, f, indent=2)
        logger.info(f"Saved analysis config to {config_file}")

        logger.info(f"Analysis complete. Results saved to {output_path}")

    finally:
        generator.disconnect()


def command_generate(args: argparse.Namespace) -> None:
    """Handle generate command."""
    import json
    from pathlib import Path

    config_path = Path(args.config_path)

    if not config_path.exists():
        logger.error(f"Config file not found: {config_path}")
        return

    with open(config_path) as f:
        saved_config = json.load(f)

    # Determine distribution files directory
    dist_dir = Path(saved_config.get("output_dir", args.output_dir))

    # Use get_pat2vec_config to properly initialize generator from the saved config DB path
    db_path = saved_config.get("db_path")
    if db_path and Path(db_path).exists():
        try:
            config = get_pat2vec_config(db_path)
            # Validate that the config actually has tables loaded
            if not config.tables:
                logger.warning("Auto-detected config has no tables, using defaults")
                db_type_value = DatabaseType(saved_config.get("db_type", "legacy"))
                config = DatabaseConfig(
                    db_type=db_type_value,
                    db_path=db_path,
                )
        except Exception as e:
            logger.warning(f"Could not auto-detect pat2vec config: {e}")
            db_type_value = DatabaseType(saved_config.get("db_type", "legacy"))
            config = DatabaseConfig(
                db_type=db_type_value,
                db_path=db_path,
            )
    else:
        config = DatabaseConfig(
            db_type=DatabaseType.LEGACY,
            db_path=None,
        )

    generator = JointDistributionGenerator(config)

    # Restore learned distributions from analysis results
    dist_files = list(dist_dir.glob("distributions_*.json"))
    if not dist_files:
        logger.error("No distribution files found. Run 'analyze' first.")
        return

    with open(max(dist_files)) as f:
        saved_dists = json.load(f)

    # Restore distributions back to DistributionSampler format
    generator.distribution_sampler.distributions.clear()
    for k, v in saved_dists.items():
        if isinstance(v, dict):
            generator.distribution_sampler.distributions[k] = v
        else:
            generator.distribution_sampler.distributions[k] = {
                "type": "unknown",
                "data": str(v),
            }

    logger.info(
        f"Loaded {len(generator.distribution_sampler.distributions)} distributions from {dist_dir}",
    )

    logger.info("Generating synthetic cohort...")
    cohort = generator.generate_synthetic_cohort(
        num_patients=args.num_patients,
        records_per_patient=args.records_per_patient,
    )

    # Save results
    filepath = generator.save_results(
        str(dist_dir),
        cohort,
        output_format=args.output_format,
    )
    logger.info(f"Generated {len(cohort)} patients saved to {filepath}")


def main():
    """Main entry point for CLI."""
    parser = create_argument_parser()
    args = parser.parse_args()

    if args.command == "analyze":
        command_analyze(args)
    elif args.command == "generate":
        command_generate(args)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
