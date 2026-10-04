"""Time series feature engineering for pat2vec.

Provides:
- Time-varying covariates with lag/lead options
- Moving average and trend features
- Irregular time series interpolation

Usage example:
    from pat2vec.time_series.features import TimeSeriesFeatures

    ts_features = TimeSeriesFeatures()

    # Add time-varying covariates with lag options
    df_with_lags = ts_features.add_time_varying_covariates(
        df,
        target_column="blood_glucose",
        lags=[1, 2, 3],
        leads=[1, 2]
    )

    # Add moving average features
    df_with_ma = ts_features.add_moving_average_features(
        df,
        column="blood_glucose",
        windows=[7, 14, 30]
    )

    # Interpolate irregular time series to regular intervals
    df_regular = ts_features.interpolate_to_regular_intervals(
        df,
        time_column="datetime",
        target_frequency="h"  # hourly
    )
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd

_logger = logging.getLogger(__name__)


@dataclass
class TimeSeriesFeatureResult:
    """Result of a time series feature engineering operation."""

    feature_name: str
    original_columns: list[str]
    new_columns: list[str]
    method: str
    parameters: dict[str, Any]
    timestamp: str = field(default_factory=lambda: datetime.now().isoformat())

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for serialization."""
        return {
            "feature_name": self.feature_name,
            "original_columns": self.original_columns,
            "new_columns": self.new_columns,
            "method": self.method,
            "parameters": self.parameters,
            "timestamp": self.timestamp,
        }


class TimeSeriesFeatures:
    """Time series feature engineering for pat2vec.

    Provides:
    - Time-varying covariates with lag/lead options
    - Moving average and trend features
    - Irregular time series interpolation

    Usage example:
        >>> ts_features = TimeSeriesFeatures()
        >>> df_with_lags = ts_features.add_time_varying_covariates(
        ...     df, target_column="blood_glucose", lags=[1, 2, 3]
        ... )
    """

    def __init__(self):
        """Initialize time series feature engineer."""
        self._feature_history: list[TimeSeriesFeatureResult] = []

    def add_time_varying_covariates(
        self,
        df: pd.DataFrame,
        target_column: str,
        lags: list[int] | None = None,
        leads: list[int] | None = None,
        group_by: str | None = None,
        prefix: str = "tv",
    ) -> pd.DataFrame:
        """Add time-varying covariates with lag/lead options.

        Creates lagged (past) and leaded (future) versions of the target column.
        Useful for capturing temporal dependencies in EHR data.

        Args:
            df: Input DataFrame with time series data
            target_column: Column to create lagged/leaded versions of
            lags: List of lag periods (positive integers). Defaults to [1, 2, 3]
            leads: List of lead periods (positive integers). Defaults to None
            group_by: Optional column name for grouping before lagging.
                e.g., 'client_idcode' to create per-patient lags. Defaults to None
            prefix: Prefix for new column names. Defaults to "tv"

        Returns:
            DataFrame with additional lagged/leaded columns

        Note:
            - Lags use shift() which creates NaN values at the start
            - Leads use shift(-n) which creates NaN values at the end
            - For batch processing, ensure data is sorted appropriately

        Example:
            >>> df = pd.DataFrame({
            ...     "datetime": pd.date_range("2024-01-01", periods=5),
            ...     "blood_glucose": [90, 95, 100, 105, 110]
            ... })
            >>> ts = TimeSeriesFeatures()
            >>> result = ts.add_time_varying_covariates(
            ...     df, target_column="blood_glucose", lags=[1, 2], leads=[1]
            ... )
            >>> print(result.columns)
            # datetime, blood_glucose, tv_blood_glucose_lag_1,
            # tv_blood_glucose_lag_2, tv_blood_glucose_lead_1

        """
        if lags is None:
            lags = [1, 2, 3]
        if leads is None:
            leads = []

        df_result = df.copy()
        original_columns = list(df.columns)

        # Create lagged features (past values)
        for lag in lags:
            col_name = f"{prefix}_{target_column}_lag_{lag}"
            if group_by:
                df_result[col_name] = df_result.groupby(group_by)[target_column].shift(
                    lag,
                )
            else:
                df_result[col_name] = df_result[target_column].shift(lag)

        # Create leaded features (future values)
        for lead in leads:
            col_name = f"{prefix}_{target_column}_lead_{lead}"
            if group_by:
                df_result[col_name] = df_result.groupby(group_by)[target_column].shift(
                    -lead,
                )
            else:
                df_result[col_name] = df_result[target_column].shift(-lead)

        new_columns = [f"{prefix}_{target_column}_lag_{lag}" for lag in lags] + [
            f"{prefix}_{target_column}_lead_{lead}" for lead in leads
        ]

        self._feature_history.append(
            TimeSeriesFeatureResult(
                feature_name=f"time_varying_covariates_{target_column}",
                original_columns=original_columns,
                new_columns=new_columns,
                method="shift_with_groupby",
                parameters={
                    "lags": lags,
                    "leads": leads,
                    "group_by": group_by,
                    "prefix": prefix,
                },
            ),
        )

        return df_result

    def add_moving_average_features(
        self,
        df: pd.DataFrame,
        column: str,
        windows: list[int] | None = None,
        min_periods: int | None = None,
        center: bool = False,
        group_by: str | None = None,
        prefix: str = "mv",
    ) -> pd.DataFrame:
        """Add moving average and rolling statistics features.

        Creates rolling window statistics for time series data, capturing
        temporal trends and patterns.

        Args:
            df: Input DataFrame with time series data
            column: Column to calculate rolling statistics for
            windows: List of window sizes in periods. Defaults to [7, 14, 30]
            min_periods: Minimum observations in window. Defaults to minimum window size
            center: Whether to label window at center point. Defaults to False
            group_by: Optional column for per-group rolling calculations
            prefix: Prefix for new column names. Defaults to "mv"

        Returns:
            DataFrame with additional rolling feature columns

        Note:
            - Rolling mean is the primary output
            - Windows should be chosen based on clinical relevance
              (e.g., 7 days = weekly, 30 days = monthly)
            - For irregular time series, ensure proper sorting before calling

        Example:
            >>> df = pd.DataFrame({
            ...     "datetime": pd.date_range("2024-01-01", periods=10),
            ...     "blood_pressure": [120, 122, 125, 123, 128, 130, 127, 125, 124, 126]
            ... })
            >>> ts = TimeSeriesFeatures()
            >>> result = ts.add_moving_average_features(
            ...     df, column="blood_pressure", windows=[3, 7]
            ... )

        """
        if windows is None:
            windows = [7, 14, 30]
        if min_periods is None:
            min_periods = min(windows)

        df_result = df.copy()
        original_columns = list(df.columns)

        # Calculate rolling statistics for each window size
        for window in windows:
            if group_by:
                rolling_obj = df_result.groupby(group_by)[column].rolling(
                    window=window,
                    min_periods=min_periods,
                    center=center,
                )
            else:
                rolling_obj = df_result[column].rolling(
                    window=window,
                    min_periods=min_periods,
                    center=center,
                )

            # Rolling mean
            col_name = f"{prefix}_{column}_mean_w{window}"
            df_result[col_name] = rolling_obj.mean()

            # Rolling standard deviation ( Volatility measure )
            col_name = f"{prefix}_{column}_std_w{window}"
            df_result[col_name] = rolling_obj.std()

            # Rolling min/max
            col_name = f"{prefix}_{column}_min_w{window}"
            df_result[col_name] = rolling_obj.min()

            col_name = f"{prefix}_{column}_max_w{window}"
            df_result[col_name] = rolling_obj.max()

        new_columns = []
        for window in windows:
            new_columns.extend(
                [
                    f"{prefix}_{column}_mean_w{window}",
                    f"{prefix}_{column}_std_w{window}",
                    f"{prefix}_{column}_min_w{window}",
                    f"{prefix}_{column}_max_w{window}",
                ],
            )

        self._feature_history.append(
            TimeSeriesFeatureResult(
                feature_name=f"moving_average_{column}",
                original_columns=original_columns,
                new_columns=new_columns,
                method="rolling_stats",
                parameters={
                    "windows": windows,
                    "min_periods": min_periods,
                    "center": center,
                    "group_by": group_by,
                    "prefix": prefix,
                },
            ),
        )

        return df_result

    def add_trend_features(
        self,
        df: pd.DataFrame,
        column: str,
        window: int = 7,
        group_by: str | None = None,
        prefix: str = "tr",
    ) -> pd.DataFrame:
        """Add trend and rate of change features.

        Calculates time series trends including slope, acceleration,
        and first/second derivative approximations.

        Args:
            df: Input DataFrame with time series data
            column: Column to calculate trend features for
            window: Window size for trend calculation. Defaults to 7
            group_by: Optional column for per-group trend calculation
            prefix: Prefix for new column names. Defaults to "tr"

        Returns:
            DataFrame with additional trend feature columns

        Example:
            >>> df = pd.DataFrame({
            ...     "datetime": pd.date_range("2024-01-01", periods=15),
            ...     "heart_rate": [70, 72, 75, 80, 78, 82, 85, 90, 88, 85,
            ...                    82, 80, 78, 76, 74]
            ... })
            >>> ts = TimeSeriesFeatures()
            >>> result = ts.add_trend_features(df, column="heart_rate", window=5)

        """
        df_result = df.copy()
        original_columns = list(df.columns)

        # First derivative (rate of change)
        if group_by:
            df_result[f"{prefix}_{column}_change"] = df_result.groupby(group_by)[
                column
            ].diff()
        else:
            df_result[f"{prefix}_{column}_change"] = df_result[column].diff()

        # Second derivative (acceleration)
        if group_by:
            df_result[f"{prefix}_{column}_acceleration"] = df_result.groupby(group_by)[
                f"{prefix}_{column}_change"
            ].diff()
        else:
            df_result[f"{prefix}_{column}_acceleration"] = df_result[
                f"{prefix}_{column}_change"
            ].diff()

        # Rolling trend slope (linear regression approximation)
        def calc_slope(x: pd.Series) -> float:
            """Calculate simple linear regression slope."""
            if len(x) < 2:
                return np.nan
            x_vals = np.arange(len(x))
            try:
                y_vals = np.asarray(x)
                coefficients = np.polyfit(x_vals, y_vals, 1)
                return coefficients[0]  # Slope
            except (ValueError, TypeError):
                return np.nan

        if group_by:
            df_result[f"{prefix}_{column}_trend_slope"] = (
                df_result.groupby(group_by)[column]
                .rolling(window=window, min_periods=2)
                .apply(calc_slope, raw=True)
            )
        else:
            df_result[f"{prefix}_{column}_trend_slope"] = (
                df_result[column]
                .rolling(window=window, min_periods=2)
                .apply(calc_slope, raw=True)
            )

        new_columns = [
            f"{prefix}_{column}_change",
            f"{prefix}_{column}_acceleration",
            f"{prefix}_{column}_trend_slope",
        ]

        self._feature_history.append(
            TimeSeriesFeatureResult(
                feature_name=f"trend_features_{column}",
                original_columns=original_columns,
                new_columns=new_columns,
                method="trend_calculation",
                parameters={
                    "window": window,
                    "group_by": group_by,
                    "prefix": prefix,
                },
            ),
        )

        return df_result

    def interpolate_to_regular_intervals(
        self,
        df: pd.DataFrame,
        time_column: str,
        target_frequency: str,
        method: str = "linear",
        limit_direction: str = "both",
        group_by: str | None = None,
    ) -> pd.DataFrame:
        """Interpolate irregular time series to regular intervals.

        Converts irregularly-sampled EHR data to regularly-spaced intervals
        (e.g., hourly, daily) using interpolation methods.

        Args:
            df: Input DataFrame with irregular time series data
            time_column: Column containing datetime values
            target_frequency: Target sampling frequency
                (e.g., 'h' for hourly, 'd' for daily, 'w' for weekly)
            method: Interpolation method. Options:
                - 'linear': Linear interpolation
                - 'time': Time-based interpolation
                - 'polynomial': Polynomial interpolation
                - 'spline': Spline interpolation
            limit_direction: Direction to fill NaN values. Options:
                - 'both': Fill both directions
                - 'forward': Forward fill only
                - 'backward': Backward fill only
            group_by: Optional column for per-group resampling

        Returns:
            DataFrame with regularly-spaced time series data

        Note:
            - For patient data, use `group_by='client_idcode'` to maintain
              separate time series per patient
            - Interpolation cannot create information, only estimate between
              known values
            - Consider using 'time' method for irregular EHR data with
              variable sampling rates

        Example:
            >>> df = pd.DataFrame({
            ...     "datetime": [
            ...         "2024-01-01 08:00", "2024-01-01 10:30",
            ...         "2024-01-01 14:00", "2024-01-01 16:45"
            ...     ],
            ...     "temperature": [36.5, 37.2, 38.1, 37.8],
            ...     "patient_id": ["P001", "P001", "P001", "P001"]
            ... })
            >>> df["datetime"] = pd.to_datetime(df["datetime"])
            >>> ts = TimeSeriesFeatures()
            >>> result = ts.interpolate_to_regular_intervals(
            ...     df, time_column="datetime", target_frequency="h",
            ...     group_by="patient_id"
            ... )

        """
        if pd.api.types.is_string_dtype(df[time_column]):
            df = df.copy()
            df[time_column] = pd.to_datetime(df[time_column])

        original_columns = list(df.columns)

        def resample_with_interpolation(group: pd.DataFrame) -> pd.DataFrame:
            """Resample a single group to regular intervals."""
            group_sorted = group.set_index(time_column).sort_index()

            # Preserve grouping column value(s)
            if group_by:
                group_value = group[group_by].iloc[0]

            # Create reindex with target frequency
            start_time = group_sorted.index.min()
            end_time = group_sorted.index.max()
            new_index = pd.date_range(
                start=start_time,
                end=end_time,
                freq=target_frequency,
            )

            group_resampled = group_sorted.reindex(
                group_sorted.index.union(new_index),
            )
            group_resampled = group_resampled.sort_index()

            # Interpolate missing values
            group_resampled = group_resampled.interpolate(
                method=method,
                limit_direction=limit_direction,
            )

            # Filter to only the target frequency points and reset index with correct column name
            result = (
                group_resampled.loc[new_index]
                .reset_index()
                .rename(columns={"index": time_column})
            )

            # Restore grouping column if present
            if group_by:
                result[group_by] = group_value

            return result

        if group_by:
            df_result_list = []
            for _name, group in df.groupby(group_by):
                df_result_list.append(resample_with_interpolation(group))

            df_result = pd.concat(df_result_list, ignore_index=True)
        else:
            df_result = resample_with_interpolation(df.copy())

        new_columns = [col for col in df_result.columns if col not in original_columns]

        self._feature_history.append(
            TimeSeriesFeatureResult(
                feature_name="irregular_to_regular",
                original_columns=original_columns,
                new_columns=new_columns,
                method=f"interpolate_{method}",
                parameters={
                    "time_column": time_column,
                    "target_frequency": target_frequency,
                    "method": method,
                    "limit_direction": limit_direction,
                    "group_by": group_by,
                },
            ),
        )

        return df_result

    def get_feature_history(self) -> list[TimeSeriesFeatureResult]:
        """Get history of all feature engineering operations.

        Returns:
            List of TimeSeriesFeatureResult objects in the order they were applied

        """
        return self._feature_history.copy()
