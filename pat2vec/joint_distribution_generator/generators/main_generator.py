"""Main generator class orchestrating the full pipeline."""

import logging
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.joint_distribution_generator.data_models.database import (
    DatabaseConfig,
    DatabaseType,
)
from pat2vec.joint_distribution_generator.database.epic_loader import EpicDataLoader
from pat2vec.joint_distribution_generator.database.legacy_loader import LegacyDataLoader
from pat2vec.joint_distribution_generator.sampling.distribution_sampler import (
    DistributionSampler,
)
from pat2vec.joint_distribution_generator.sampling.joint_sampler import JointSampler
from pat2vec.joint_distribution_generator.statistical_analysis.correlation_analyzer import (
    CorrelationAnalyzer,
)
from pat2vec.joint_distribution_generator.statistical_analysis.marginal_distributions import (
    MarginalDistributionAnalyzer,
)

logger = logging.getLogger(__name__)


class JointDistributionGenerator:
    """Main generator class for synthetic patient data.

    This class orchestrates the entire pipeline:
    1. Load data from legacy or Epic databases
    2. Analyze distributions and correlations
    3. Sample from learned distributions to generate synthetic data

    Uses SDV (Synthetic Data Vault) by default for true joint distribution modeling,
    which captures dependencies between columns using copulas, GANs (CTGAN), or
    transformer-based models (TVAE).

    Args:
        config: DatabaseConfig instance.
        use_sdv: Whether to use SDV synthesizers (default: True).
        sdv_model: SDV model type when use_sdv=True. Options: 'gaussian', 'copula', 'ctgan', 'tvae'.

    """

    def __init__(
        self,
        config: DatabaseConfig,
        use_sdv: bool = True,
        sdv_model: str = "gaussian",
    ):
        self.config = config
        self.data_loader = None
        self.marginal_analyzer = None
        self.correlation_analyzer = None
        self.distribution_sampler = DistributionSampler()
        self.joint_sampler = JointSampler(self.distribution_sampler)
        self.use_sdv = use_sdv
        self.sdv_model = sdv_model.lower()
        self._sdv_enabled = False
        self._sdv_synthesizer = None

    def connect(self) -> bool:
        """Connect to the configured database."""
        try:
            if self.config.db_type == DatabaseType.LEGACY:
                self.data_loader = LegacyDataLoader(self.config)
            elif self.config.db_type == DatabaseType.EPIC:
                self.data_loader = EpicDataLoader(self.config)
            else:
                msg = f"Unknown database type: {self.config.db_type}"
                raise ValueError(msg)

            return self.data_loader.connect()
        except Exception as e:
            logger.error(f"Failed to connect: {e}")
            return False

    def disconnect(self) -> None:
        """Disconnect from the database."""
        if self.data_loader:
            self.data_loader.disconnect()

    def load_and_analyze(
        self,
        patient_ids: list[str] | None = None,
        date_start: datetime | None = None,
        date_end: datetime | None = None,
    ) -> pd.DataFrame:
        """Load data and analyze its distribution.

        Args:
            patient_ids: Optional list of patient IDs to filter by.
            date_start: Start datetime for filtering.
            date_end: End datetime for filtering.

        Returns:
            DataFrame with all loaded records.

        """
        if not self.data_loader or not self.data_loader.connected:
            msg = "Database not connected"
            raise RuntimeError(msg)

        # Load data
        df = self.data_loader.load_patient_records(patient_ids, date_start, date_end)

        if df.empty:
            logger.warning("No data loaded")
            return pd.DataFrame()

        # Initialize analyzers
        self.marginal_analyzer = MarginalDistributionAnalyzer(df)
        self.correlation_analyzer = CorrelationAnalyzer(df)

        logger.info(f"Loaded {len(df)} records for analysis")

        return df

    def analyze_distributions(
        self,
        categorical_columns: list[str] | None = None,
        numeric_columns: list[str] | None = None,
        text_columns: list[str] | None = None,
    ) -> dict[str, Any]:
        """Analyze distributions of all columns.

        Args:
            categorical_columns: List of categorical column names.
            numeric_columns: List of numeric column names.
            text_columns: List of text column names (for missingness patterns).

        Returns:
            Dictionary with distribution analysis results.

        """
        if not self.marginal_analyzer:
            msg = "Data not loaded. Call load_and_analyze() first."
            raise RuntimeError(msg)

        categorical_columns = categorical_columns or [
            "obscatalogmasteritem_displayname",
            "source_table",
            "document_description",
        ]
        numeric_columns = numeric_columns or [
            "observation_valuetext_analysed",
        ]
        text_columns = text_columns or [
            "body_analysed",
            "note_text",
        ]

        results = {
            "categorical_distributions": {},
            "numeric_distributions": {},
            "time_patterns": {},
            "missingness_patterns": {},
        }

        # Analyze categorical columns
        for col in categorical_columns:
            if col in self.marginal_analyzer.data.columns:
                dist = self.marginal_analyzer.analyze_categorical(col)
                results["categorical_distributions"][col] = dist

        # Learn distributions for sampling (skip datetime/timestamp/text columns)
        all_learn_cols = [*categorical_columns, *numeric_columns]
        timestamp_cols = set(self.config.time_columns.values())

        # Track which columns have been learned to avoid duplicate learning
        learned_cols = set()

        for col in all_learn_cols:
            if (
                col not in timestamp_cols
                and col not in text_columns
                and col in self.marginal_analyzer.data.columns
                and col not in learned_cols
            ):
                try:
                    self.distribution_sampler.learn_from_data(
                        self.marginal_analyzer.data,
                        col,
                        categorical_columns=[*categorical_columns, "source_table"],
                    )
                    learned_cols.add(col)
                except Exception as e:
                    logger.debug(f"Failed to learn distribution for {col}: {e}")

        # Analyze missingness patterns (skip timestamps and already analyzed columns)
        missingness_cols = [c for c in all_learn_cols if c not in timestamp_cols]
        for col in missingness_cols:
            if col in self.marginal_analyzer.data.columns:
                total = len(self.marginal_analyzer.data)
                null_count = self.marginal_analyzer.data[col].isna().sum()
                results["missingness_patterns"][col] = {
                    "null_count": int(null_count),
                    "null_percentage": (
                        float(null_count / total * 100) if total > 0 else 0.0
                    ),
                }

        # Analyze time patterns if available
        for table, time_col in self.config.time_columns.items():
            if (
                table in self.marginal_analyzer.data.columns.tolist()
                or time_col in self.marginal_analyzer.data.columns
            ):
                try:
                    analysis = self.correlation_analyzer.analyze_time_patterns(
                        time_col=time_col,
                    )
                    results["time_patterns"][table] = analysis
                except Exception:
                    pass

        return results

    def fit_distributions(
        self,
        columns: list[str] | None = None,
    ) -> dict[str, Any]:
        """Fit parametric distributions to numeric columns.

        Args:
            columns: List of column names to fit. If None, uses all numeric.

        Returns:
            Dictionary with fitted distribution results.

        """
        if not self.marginal_analyzer:
            msg = "Data not loaded"
            raise RuntimeError(msg)

        from pat2vec.joint_distribution_generator.statistical_analysis.distribution_fitter import (
            DistributionFitter,
        )

        columns = columns or [
            "observation_valuetext_analysed",
            "basicobs_value_numeric",
        ]

        fitting_results = {}

        for col in columns:
            if col in self.marginal_analyzer.data.columns:
                values = pd.to_numeric(
                    self.marginal_analyzer.data[col],
                    errors="coerce",
                ).dropna()

                if len(values) > 0 and not any(
                    col == tc for tc in self.config.time_columns.values()
                ):
                    fitter = DistributionFitter(values.values)
                    fitter.fit_all()
                    fitting_results[col] = {
                        "fit": fitter.get_distribution_summary(),
                        "sample_values": fitter.sample_from_best_fit(
                            n_samples=min(100, len(values)),
                            random_state=42,
                        ).tolist(),
                    }

        return fitting_results

    def generate_synthetic_cohort(
        self,
        num_patients: int = 100,
        records_per_patient: int = 5,
        columns: list[str] | None = None,
        categorical_columns: list[str] | None = None,
        time_span_days: int = 365,
        random_state: int | None = None,
        include_annotations: bool = True,
        source_tables: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Generate synthetic patient cohort.

        Args:
            num_patients: Number of patients to generate.
            records_per_patient: Average records per patient.
            columns: List of column names to include. If None, uses all learned columns.
            categorical_columns: List of categorical columns. Auto-detected if not provided.
            time_span_days: Time span for each patient's records.
            random_state: Random seed.
            include_annotations: Whether to include annotation-based tables (e.g., epr_docs_annotations).
            source_tables: Optional list of specific tables to generate from.

        Returns:
            List of generated patient dictionaries.

        """
        if not self.distribution_sampler.distributions:
            msg = "Distributions not learned. Call analyze_distributions() first."
            raise RuntimeError(msg)

        # Get list of unique tables from distributions (look for source_table patterns)
        tables_from_dists = set()
        for col in self.distribution_sampler.distributions:
            if "source_table" in col.lower() and "categories" in str(
                self.distribution_sampler.distributions.get(col, {}),
            ):
                cats = self.distribution_sampler.distributions[col].get(
                    "categories",
                    [],
                )
                tables_from_dists.update(cats)

        # If we can't get data from marginal_analyzer (e.g., CLI mode with saved config),
        # use a sensible default based on the distributions
        if not columns:
            columns = []
            categorical_columns = categorical_columns or []

            if self.marginal_analyzer and self.marginal_analyzer.data is not None:
                # Normal mode: get tables from actual data
                tables_to_use = self.marginal_analyzer.data["source_table"].unique()
                if not include_annotations:
                    tables_to_use = [
                        t for t in tables_to_use if "annotation" not in str(t).lower()
                    ]

                if source_tables is None:
                    source_tables = list(tables_to_use)
                else:
                    # Filter to only requested tables that exist
                    source_tables = [t for t in source_tables if t in tables_to_use]

                for col in self.marginal_analyzer.data.columns:
                    if col not in ["client_idcode", "timestamp", "source_table"]:
                        col_type = self.distribution_sampler.distributions.get(
                            col,
                            {},
                        ).get(
                            "type",
                        )
                        # Skip annotation-specific columns unless explicitly requested
                        if col_type == "categorical":
                            categorical_columns.append(col)
                        else:
                            columns.append(col)
            elif tables_from_dists:
                # CLI mode: use tables from distributions as a fallback
                source_tables = (
                    list(tables_from_dists) if source_tables is None else source_tables
                )
                for col in self.distribution_sampler.distributions:
                    if col not in ["client_idcode", "timestamp", "source_table"]:
                        col_type = self.distribution_sampler.distributions.get(
                            col,
                            {},
                        ).get(
                            "type",
                        )
                        if col_type == "categorical":
                            categorical_columns.append(col)
                        else:
                            columns.append(col)
        elif (
            source_tables is None
            and self.marginal_analyzer
            and hasattr(self.marginal_analyzer, "data")
            and self.marginal_analyzer.data is not None
            and "source_table" in self.marginal_analyzer.data.columns
            and not self.marginal_analyzer.data.empty
        ):
            source_tables = list(
                self.marginal_analyzer.data["source_table"].unique(),
            )

        if self.use_sdv and not self._sdv_enabled:
            # Try to use SDV synthesizer for true joint modeling
            try:
                from pat2vec.joint_distribution_generator.sdvsynthesizers.sdv_interface import (
                    SDVSynthesizer,
                )

                # Preprocess data: select relevant columns, ensure DataFrame format
                data = self.marginal_analyzer.data.copy()

                # Select only the columns that will be sampled
                cols_to_use = [
                    c
                    for c in columns or []
                    if c not in ["client_idcode", "timestamp", "record_id"]
                ]
                # Add categorical columns
                cols_to_use.extend(categorical_columns or [])
                cols_to_use = list(set(cols_to_use))

                # Filter to only columns that exist in data
                existing_cols = [c for c in cols_to_use if c in data.columns]
                if len(existing_cols) < 2:
                    logger.warning(
                        "Not enough columns for SDV, falling back to marginal sampling",
                    )
                else:
                    sdv_data = data[existing_cols].dropna()
                    if len(sdv_data) > 10 and not sdv_data.empty:
                        # Fit SDV synthesizer
                        self._sdv_synthesizer = SDVSynthesizer(model=self.sdv_model)
                        self._sdv_synthesizer.fit(sdv_data)
                        self._sdv_enabled = True
                        logger.info(
                            f"Enabled {self.sdv_model} synthesizer for joint modeling",
                        )
            except ImportError:
                logger.warning("SDV not installed, using marginal sampling")
            except Exception as e:
                logger.debug(
                    f"SDV setup failed: {e}, falling back to marginal sampling",
                )

        if self.use_sdv and self._sdv_enabled and self._sdv_synthesizer is not None:
            # Generate using SDV joint model
            total_records = num_patients * records_per_patient

            try:
                synthetic_data = self._sdv_synthesizer.sample(total_records)

                cohort = []
                for i in range(num_patients):
                    patient_seed = (
                        (random_state + i) if random_state is not None else None
                    )
                    rng = np.random.default_rng(patient_seed)

                    num_recs = int(
                        rng.poisson(records_per_patient) or records_per_patient,
                    )
                    num_recs = max(1, num_recs)

                    start_idx = i * records_per_patient
                    _end_idx = min(start_idx + num_recs, len(synthetic_data))

                    patient_records = []
                    for j in range(num_recs):
                        if start_idx + j >= len(synthetic_data):
                            break

                        record = synthetic_data.iloc[start_idx + j].to_dict()
                        record["record_id"] = f"REC_SDV_{i:06d}_{j:04d}"
                        record["client_idcode"] = f"PATSDV_{i:06d}"
                        record["source_table"] = (
                            source_tables[j % len(source_tables)]
                            if source_tables and len(source_tables) > 0
                            else "generated"
                        )
                        patient_records.append(record)

                    cohort.append(
                        {
                            "patient_id": f"PATSDV_{i:06d}",
                            "num_records": len(patient_records),
                            "records": patient_records,
                            "time_range": {
                                "start": (
                                    datetime.now() - pd.Timedelta(days=365)
                                ).isoformat(),
                                "end": datetime.now().isoformat(),
                            },
                        },
                    )

                return cohort

            except Exception as e:
                logger.warning(
                    f"SDV sampling failed: {e}, falling back to marginal sampling",
                )
                self._sdv_enabled = False
                self._sdv_synthesizer = None

        # Fall back to marginal sampling if SDV not available or fails
        return self.joint_sampler.generate_cohort(
            num_patients=num_patients,
            records_per_patient=records_per_patient,
            columns=columns or None,
            categorical_columns=categorical_columns
            or [
                "obscatalogmasteritem_displayname",
                "source_table",
            ],
            time_span_days=time_span_days,
            random_state=random_state,
            source_tables=source_tables,
        )

    def save_results(
        self,
        output_dir: str,
        results: list[dict[str, Any]],
        output_format: str = "json",
    ) -> str:
        """Save generated cohort to file.

        Args:
            output_dir: Directory to save results.
            results: Generated patient data.
            format: Output format ("json", "csv", or "db").

        Returns:
            Path to saved file or database path.

        """
        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"synthetic_cohort_{timestamp}"

        if output_format == "json":
            import json

            filepath = str(output_path / f"{filename}.json")
            with open(filepath, "w") as f:
                json.dump(results, f, indent=2, default=str)
        elif output_format == "csv":
            # Convert nested structure to flat CSV
            rows = []
            for patient in results:
                base_row = {
                    "patient_id": patient["patient_id"],
                    "num_records": patient["num_records"],
                    "start_date": patient["time_range"]["start"],
                    "end_date": patient["time_range"]["end"],
                }
                for _i, record in enumerate(patient.get("records", [])):
                    row = {**base_row}
                    row.update(
                        {
                            f"record_{k}": v
                            for k, v in record.items()
                            if k != "patient_id"
                        },
                    )
                    rows.append(row)
            filepath = str(output_path / f"{filename}.csv")
            pd.DataFrame(rows).to_csv(filepath, index=False)
        elif output_format == "db":
            # Save to SQLite database
            import sqlite3

            db_path = str(output_path / f"{filename}.sqlite")
            with sqlite3.connect(db_path) as conn:
                tables_created = set()
                for patient in results:
                    for record in patient.get("records", []):
                        source_table = record.get("source_table", "generated_records")
                        if not source_table:  # Skip empty source_table
                            continue
                        if source_table not in tables_created:
                            columns = ["record_id", "patient_id"] + [
                                k
                                for k, v in record.items()
                                if k not in ["record_id", "patient_id"]
                            ]
                            col_def = ", ".join(
                                ["patient_id TEXT", "record_id TEXT PRIMARY KEY"]
                                + [f"{c} TEXT" for c in columns[2:]],
                            )
                            conn.execute(
                                f"CREATE TABLE IF NOT EXISTS {source_table} ({col_def})",
                            )
                            tables_created.add(source_table)

                for patient in results:
                    for record in patient.get("records", []):
                        source_table = record.get("source_table", "generated_records")
                        columns = ["record_id", "patient_id"] + [
                            k
                            for k, v in record.items()
                            if k not in ["record_id", "patient_id"]
                        ]
                        values = [record.get(c) for c in columns]

                        placeholders = ", ".join(["?" for _ in columns])
                        col_str = ", ".join(columns)

                        conn.execute(
                            f"INSERT INTO {source_table} ({col_str}) VALUES ({placeholders})",
                            values,
                        )
            filepath = db_path
        else:
            msg = f"Unsupported format: {output_format}"
            raise ValueError(msg)

        logger.info(f"Saved results to {filepath}")
        return filepath
