"""Analyzer for marginal distributions of clinical data."""

import logging
from typing import Any

import numpy as np
import pandas as pd
from scipy import stats

logger = logging.getLogger(__name__)


class MarginalDistributionAnalyzer:
    """Analyzes marginal distributions of values across different observation types."""

    def __init__(
        self,
        data: pd.DataFrame,
        value_column: str = "observation_valuetext_analysed",
        category_column: str | None = None,
    ):
        self.data = data.copy()
        self.value_column = value_column
        self.category_column = category_column

    def analyze_categorical(
        self,
        column: str = "obscatalogmasteritem_displayname",
    ) -> dict[str, dict[str, float]]:
        """Analyze marginal distribution of categorical values."""
        if column not in self.data.columns:
            logger.warning(f"Column {column} not found in data")
            return {}

        value_counts = self.data[column].value_counts(dropna=True)
        total = len(self.data.dropna(subset=[column]))
        distribution = {str(k): v / total for k, v in value_counts.items()}
        logger.info(f"Analyzed {len(distribution)} categories from {column}")
        return distribution

    def analyze_numeric(
        self,
        column: str = "observation_valuetext_analysed",
    ) -> dict[str, Any]:
        """Analyze marginal distribution of numeric values."""
        if column not in self.data.columns:
            logger.warning(f"Column {column} not found in data")
            return {}

        try:
            values = pd.to_numeric(self.data[column], errors="coerce").dropna()

            if len(values) == 0:
                logger.warning(f"No valid numeric values in column {column}")
                return {}

            distribution = {
                "count": len(values),
                "mean": float(values.mean()),
                "std": float(values.std()),
                "min": float(values.min()),
                "max": float(values.max()),
                "median": float(values.median()),
                "skewness": float(values.skew()),
                "kurtosis": float(values.kurtosis()),
            }

            try:
                distribution["fitted_normal"] = {
                    "mean": float(values.mean()),
                    "std": float(values.std()),
                }
            except Exception as e:
                logger.debug(f"Normal fit failed: {e}")

            if all(values > 0):
                try:
                    log_values = np.log(values)
                    distribution["fitted_lognormal"] = {
                        "meanlog": float(log_values.mean()),
                        "stdlog": float(log_values.std()),
                    }
                except Exception as e:
                    logger.debug(f"Lognormal fit failed: {e}")

            return distribution

        except Exception as e:
            logger.error(f"Failed to analyze numeric column {column}: {e}")
            return {}

    def group_by_category(
        self,
        category_column: str | None = None,
    ) -> dict[Any, pd.DataFrame]:
        """Split data by category for separate analysis."""
        col = category_column or self.category_column
        if not col or col not in self.data.columns:
            return {"all": self.data}

        groups = {}
        for cat, group in self.data.groupby(col):
            groups[cat] = group.reset_index(drop=True)

        logger.info(f"Grouped data into {len(groups)} categories")
        return groups

    def compare_distributions(
        self,
        distribution1: dict[str, Any],
        distribution2: dict[str, Any],
    ) -> dict[str, float]:
        """Compare two distributions and compute similarity metrics."""
        common_keys = set(distribution1.keys()) & set(distribution2.keys())

        if len(common_keys) == 0:
            return {
                "similarity": 0.0,
                "js_distance": 1.0,
                "overlap_ratio": 0.0,
            }

        p = np.array([float(distribution1[k]) for k in common_keys])
        q = np.array([float(distribution2[k]) for k in common_keys])

        p_sum = p.sum()
        q_sum = q.sum()

        if p_sum <= 0 or q_sum <= 0:
            return {
                "similarity": 0.0,
                "js_distance": 1.0,
                "overlap_ratio": float(
                    len(common_keys) / max(len(distribution1), len(distribution2), 1),
                ),
            }

        p = p / p_sum
        q = q / q_sum

        m = (p + q) / 2

        try:
            js_distance = np.sqrt(0.5 * (stats.entropy(p, m) + stats.entropy(q, m)))
        except ValueError:
            js_distance = 1.0

        return {
            "js_distance": float(js_distance),
            "similarity": float(max(0.0, 1 - js_distance)),
            "overlap_ratio": float(
                len(common_keys) / max(len(distribution1), len(distribution2), 1),
            ),
        }
