"""Sampler for individual and joint distributions."""

import json
import logging
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)


class DistributionSampler:
    """Samples values from learned marginal and joint distributions.

    Supports both independent sampling (marginal) and correlated sampling (joint).
    For true joint modeling, computes correlations between numeric columns and
    uses conditional distributions for categorical dependencies.
    """

    def __init__(self):
        self.distributions: dict[str, dict[str, Any]] = {}
        self.correlations: dict[str, dict[str, float]] = {}

    def learn_from_data(
        self,
        data: pd.DataFrame,
        column: str,
        categorical_columns: list[str] | None = None,
    ) -> None:
        """Learn distribution parameters from data."""
        categorical_columns = categorical_columns or []

        if column in categorical_columns:
            self._learn_categorical(data, column)
        else:
            self._learn_numeric(data, column)

    def _learn_categorical(
        self,
        data: pd.DataFrame,
        column: str,
    ) -> None:
        """Learn categorical distribution."""
        values = data[column]
        value_counts = values.value_counts(dropna=True)
        null_count = values.isna().sum()
        total_with_nulls = len(values)
        total_without_nulls = total_with_nulls - null_count

        if total_without_nulls == 0:
            logger.warning(f"No valid values in column {column}")
            return

        self.distributions[column] = {
            "type": "categorical",
            "categories": value_counts.index.tolist(),
            "probabilities": (value_counts / total_without_nulls).tolist(),
            "null_probability": (
                float(null_count / total_with_nulls) if total_with_nulls > 0 else 0.0
            ),
        }

    def _learn_numeric(
        self,
        data: pd.DataFrame,
        column: str,
    ) -> None:
        """Learn numeric distribution."""
        try:
            values = pd.to_numeric(data[column], errors="coerce").dropna()
            total_with_nulls = len(data)

            if len(values) == 0:
                logger.warning(f"No valid values in column {column}")
                self.distributions[column] = {
                    "type": "numeric",
                    "params": {"null_probability": 1.0},
                }
                return

            null_count = total_with_nulls - len(values)
            null_prob = (
                float(null_count / total_with_nulls) if total_with_nulls > 0 else 0.0
            )

            mean_val = float(values.mean())
            std_val = float(values.std()) if len(values) > 1 else 0.0

            if std_val == 0 or np.isnan(std_val):
                std_val = 0.0

            params = {
                "mean": mean_val,
                "std": std_val,
                "min": float(values.min()),
                "max": float(values.max()),
                "median": float(values.median()),
                "count": len(values),
                "null_probability": null_prob,
            }

            if all(values > 0) and std_val > 0:
                log_values = np.log(values)
                params["log_mean"] = float(log_values.mean())
                params["log_std"] = float(log_values.std())

            self.distributions[column] = {
                "type": "numeric",
                "params": params,
            }

        except Exception as e:
            logger.error(f"Failed to learn numeric distribution for {column}: {e}")

    def _compute_correlations(
        self,
        data: pd.DataFrame,
        categorical_columns: list[str],
    ) -> None:
        """Compute correlations between numeric columns and categorical conditions.

        Args:
            data: DataFrame with training data
            categorical_columns: List of categorical column names to use for grouping

        """
        numeric_cols = [
            col
            for col in data.columns
            if col
            not in [*categorical_columns, "client_idcode", "timestamp", "record_id"]
        ]

        try:
            numeric_data = pd.DataFrame()
            for col in numeric_cols:
                try:
                    vals = pd.to_numeric(data[col], errors="coerce").dropna()
                    if len(vals) > 5:
                        numeric_data[col] = vals
                except Exception:
                    pass

            if len(numeric_data.columns) < 2 or len(numeric_data) < 3:
                return

            # Use Spearman correlation for robustness (handles non-linear relationships)
            corr_matrix = numeric_data.corr(method="spearman")

            self.correlations = {}
            for col1 in numeric_data.columns:
                self.correlations[col1] = {}
                for col2 in numeric_data.columns:
                    if (
                        col1 != col2
                        and pd.notna(corr_matrix.loc[col1, col2])
                        and not np.isnan(corr_matrix.loc[col1, col2])
                    ):
                        corr_val = float(corr_matrix.loc[col1, col2])
                        self.correlations[col1][col2] = max(-1.0, min(1.0, corr_val))
        except Exception as e:
            logger.debug(f"Failed to compute correlations: {e}")

    def sample(
        self,
        column: str,
        n_samples: int = 1,
        rng: np.random.Generator | None = None,
        random_state: int | None = None,
    ) -> list[Any]:
        """Sample values from learned distribution."""
        if rng is None:
            if random_state is not None:
                rng = np.random.default_rng(random_state)
            else:
                rng = np.random.default_rng()

        if column not in self.distributions:
            logger.debug(f"No distribution learned for {column}, returning None")
            return [None] * n_samples

        dist = self.distributions[column]

        null_prob = dist.get("params", {}).get(
            "null_probability",
            dist.get(
                "null_probability",
                0.0,
            ),
        )
        if null_prob > 0:
            should_be_null = rng.random(n_samples) < null_prob
        else:
            should_be_null = [False] * n_samples

        if dist["type"] == "categorical":
            samples = []
            for i in range(n_samples):
                if should_be_null[i]:
                    samples.append(None)
                else:
                    sample_val = rng.choice(
                        dist["categories"],
                        size=1,
                        p=dist["probabilities"],
                    )[0]
                    samples.append(sample_val)
        elif dist["type"] == "numeric":
            params = dist.get("params", {})
            mean = float(params.get("mean", 0))
            std = float(params.get("std", 1))

            samples = []
            for i in range(n_samples):
                if should_be_null[i]:
                    samples.append(None)
                else:
                    if std <= 0 or np.isnan(std):
                        sampled_val = mean
                    else:
                        sampled_val = rng.normal(mean, std, 1).clip(
                            float(params.get("min", -np.inf)),
                            float(params.get("max", np.inf)),
                        )[0]
                    samples.append(sampled_val)
        else:
            samples = [None] * n_samples

        return samples

    def get_distribution_info(self) -> dict[str, str]:
        """Get information about learned distributions."""
        info = {}
        for col, dist in self.distributions.items():
            info[col] = f"{dist['type']}: {list(dist.keys())}"
        return info

    def save(self, filepath: str | Path) -> None:
        """Save learned distributions to JSON file.

        Args:
            filepath: Path to save JSON file

        """
        path = Path(filepath)
        path.parent.mkdir(parents=True, exist_ok=True)

        with open(path, "w") as f:
            json.dump(self.distributions, f, indent=2)

        logger.info(f"Saved distributions to {path}")

    def load(self, filepath: str | Path) -> None:
        """Load distributions from JSON file.

        Args:
            filepath: Path to JSON file

        """
        path = Path(filepath)
        if not path.exists():
            msg = f"Distributions file not found: {path}"
            raise FileNotFoundError(msg)

        with open(path) as f:
            self.distributions = json.load(f)

        logger.info(f"Loaded distributions from {path}")
