"""Analyzer for correlations between different data sources."""

import logging
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


class CorrelationAnalyzer:
    """Analyzes correlations between different observation types and time patterns."""

    def __init__(self, data: pd.DataFrame):
        self.data = data.copy()
        self.feature_columns: list[str] = []

    def identify_numeric_features(self) -> list[str]:
        """Identify numeric columns that can be used for correlation analysis."""
        numeric_cols = []
        for col in self.data.columns:
            if col == "source_table":
                continue
            try:
                temp = pd.to_numeric(self.data[col], errors="coerce")
                if temp.notna().sum() > 0:
                    numeric_cols.append(col)
            except Exception:
                pass
        self.feature_columns = numeric_cols
        return numeric_cols

    def compute_correlation_matrix(
        self,
        value_col: str = "observation_valuetext_analysed",
        category_col: str | None = "obscatalogmasteritem_displayname",
    ) -> pd.DataFrame:
        """Compute correlation matrix between different observation types."""
        if category_col not in self.data.columns or value_col not in self.data.columns:
            return pd.DataFrame()

        try:
            values = pd.to_numeric(self.data[value_col], errors="coerce")
            categories = self.data[category_col].astype(str)

            pivot_df = pd.DataFrame(
                {
                    "category": categories,
                    "value": values,
                },
            )

            correlations = {}
            unique_categories = pivot_df["category"].unique()

            for cat1 in unique_categories:
                correlations[cat1] = {}
                vals1 = pivot_df[pivot_df["category"] == cat1]["value"]

                if len(vals1) < 2:
                    for cat2 in unique_categories:
                        correlations[cat1][cat2] = 0.0
                    continue

                for cat2 in unique_categories:
                    vals2 = pivot_df[pivot_df["category"] == cat2]["value"]

                    if len(vals2) < 2:
                        correlations[cat1][cat2] = 0.0
                    else:
                        corr = vals1.corr(vals2)
                        correlations[cat1][cat2] = (
                            float(corr) if pd.notna(corr) else 0.0
                        )

            return pd.DataFrame(correlations)

        except Exception as e:
            logger.error(f"Failed to compute correlation matrix: {e}")
            return pd.DataFrame()

    def analyze_time_patterns(
        self,
        time_col: str = "observationdocument_recordeddtm",
    ) -> dict[str, Any]:
        """Analyze temporal patterns in the data."""
        if time_col not in self.data.columns:
            return {}

        try:
            timestamps = pd.to_datetime(self.data[time_col], errors="coerce")

            # Ensure timezone-aware (UTC) for consistent processing
            if hasattr(timestamps.dtype, "tz") and timestamps.dtype.tz is not None:
                timestamps = timestamps.dt.tz_convert("UTC")
            else:
                timestamps = pd.to_datetime(timestamps, utc=True)

            valid_timestamps = timestamps.dropna()

            if len(valid_timestamps) == 0:
                return {}

            distribution = {
                "total_records": len(timestamps),
                "valid_records": len(valid_timestamps),
                "start_date": (
                    valid_timestamps.min().isoformat()
                    if len(valid_timestamps) > 0
                    else None
                ),
                "end_date": (
                    valid_timestamps.max().isoformat()
                    if len(valid_timestamps) > 0
                    else None
                ),
            }

            hourly = valid_timestamps.dt.hour.value_counts(normalize=True).to_dict()
            daily = valid_timestamps.dt.dayofweek.value_counts(normalize=True).to_dict()
            monthly = valid_timestamps.dt.month.value_counts(normalize=True).to_dict()

            distribution["hourly_distribution"] = {
                str(k): float(v) for k, v in hourly.items()
            }
            distribution["daily_distribution"] = {
                str(k): float(v) for k, v in daily.items()
            }
            distribution["monthly_distribution"] = {
                str(k): float(v) for k, v in monthly.items()
            }

            return distribution

        except Exception as e:
            logger.error(f"Failed to analyze time patterns: {e}")
            return {}

    def compute_cross_table(
        self,
        col1: str,
        col2: str,
    ) -> pd.DataFrame:
        """Compute cross-tabulation of two categorical columns."""
        if col1 not in self.data.columns or col2 not in self.data.columns:
            return pd.DataFrame()

        try:
            return pd.crosstab(
                self.data[col1],
                self.data[col2],
                normalize="index",
            )
        except Exception as e:
            logger.error(f"Failed to compute cross-tabulation: {e}")
            return pd.DataFrame()
