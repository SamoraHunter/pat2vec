"""Tests for pat2vec.time_series module.

Tests time-varying covariates, moving average features, trend analysis,
and irregular time series interpolation functionality.
"""

import unittest
from datetime import timedelta

import numpy as np
import pandas as pd

from pat2vec.util.time_series import TimeSeriesFeatures, TimeSeriesFeatureResult


class TestTimeSeriesFeatures(unittest.TestCase):
    """Test cases for TimeSeriesFeatures class."""

    def setUp(self):
        """Set up test fixtures."""
        self.ts = TimeSeriesFeatures()
        # Create sample time series data
        dates = pd.date_range("2024-01-01", periods=10, freq="D")
        self.df = pd.DataFrame(
            {
                "datetime": dates,
                "value": [10, 12, 15, 14, 18, 20, 22, 21, 25, 27],
            }
        )

    def test_add_time_varying_covariates_basic_lags(self):
        """Test basic lag feature creation."""
        result = self.ts.add_time_varying_covariates(
            self.df,
            target_column="value",
            lags=[1, 2],
            leads=[],
        )

        # Check new columns exist
        self.assertIn("tv_value_lag_1", result.columns)
        self.assertIn("tv_value_lag_2", result.columns)

        # Check lag values are correct (shifted by 1 and 2 positions)
        expected_lag_1 = [np.nan, 10.0, 12.0, 15.0, 14.0, 18.0, 20.0, 22.0, 21.0, 25.0]
        pd.testing.assert_series_equal(
            result["tv_value_lag_1"],
            pd.Series(expected_lag_1, name="tv_value_lag_1"),
            check_names=False,
        )

    def test_add_time_varying_covariates_with_leads(self):
        """Test lead feature creation."""
        result = self.ts.add_time_varying_covariates(
            self.df,
            target_column="value",
            lags=[],
            leads=[1, 2],
        )

        # Check new columns exist
        self.assertIn("tv_value_lead_1", result.columns)
        self.assertIn("tv_value_lead_2", result.columns)

        # Check lead values are correct (shifted backward by 1 and 2 positions)
        expected_lead_1 = [12.0, 15.0, 14.0, 18.0, 20.0, 22.0, 21.0, 25.0, 27.0, np.nan]
        pd.testing.assert_series_equal(
            result["tv_value_lead_1"],
            pd.Series(expected_lead_1, name="tv_value_lead_1"),
            check_names=False,
        )

    def test_add_time_varying_covariates_with_groupby(self):
        """Test lag/lead with groupby parameter."""
        df = pd.DataFrame(
            {
                "patient_id": ["P1", "P1", "P1", "P2", "P2", "P2"],
                "datetime": pd.date_range("2024-01-01", periods=6, freq="D"),
                "value": [10, 12, 15, 20, 22, 25],
            }
        )

        result = self.ts.add_time_varying_covariates(
            df,
            target_column="value",
            lags=[1],
            group_by="patient_id",
        )

        # Check that lag resets for each patient
        p1_index = result[result["patient_id"] == "P1"].index
        p2_index = result[result["patient_id"] == "P2"].index

        # P1: First row should have NaN, second row should be 10.0
        self.assertTrue(pd.isna(result.loc[p1_index[0], "tv_value_lag_1"]))
        self.assertEqual(result.loc[p1_index[1], "tv_value_lag_1"], 10.0)

        # P2: First row should have NaN, second row should be 20.0
        self.assertTrue(pd.isna(result.loc[p2_index[0], "tv_value_lag_1"]))
        self.assertEqual(result.loc[p2_index[1], "tv_value_lag_1"], 20.0)

    def test_add_moving_average_features_basic(self):
        """Test basic moving average feature creation."""
        result = self.ts.add_moving_average_features(
            self.df,
            column="value",
            windows=[3],
        )

        # Check new columns exist
        self.assertIn("mv_value_mean_w3", result.columns)
        self.assertIn("mv_value_std_w3", result.columns)
        self.assertIn("mv_value_min_w3", result.columns)
        self.assertIn("mv_value_max_w3", result.columns)

        # Check rolling mean at index 2 (window includes indices 0,1,2: values 10,12,15)
        # Mean = (10+12+15)/3 = 12.33
        expected_mean = round(result.loc[2, "mv_value_mean_w3"], 2)
        self.assertEqual(expected_mean, 12.33)

    def test_add_moving_average_features_window_sizes(self):
        """Test multiple window sizes."""
        result = self.ts.add_moving_average_features(
            self.df,
            column="value",
            windows=[3, 5],
        )

        # Check both window sizes present
        for prefix in ["mv_value_mean_w3", "mv_value_mean_w5"]:
            self.assertIn(prefix, result.columns)

    def test_add_trend_features_basic(self):
        """Test basic trend feature creation."""
        result = self.ts.add_trend_features(
            self.df,
            column="value",
            window=3,
        )

        # Check new columns exist
        self.assertIn("tr_value_change", result.columns)
        self.assertIn("tr_value_acceleration", result.columns)
        self.assertIn("tr_value_trend_slope", result.columns)

    def test_interpolate_to_regular_intervals_hourly(self):
        """Test interpolation to hourly intervals."""
        # Create irregular time series
        dates = pd.to_datetime(
            [
                "2024-01-01 08:00",
                "2024-01-01 10:30",
                "2024-01-01 14:00",
            ]
        )
        df = pd.DataFrame(
            {
                "datetime": dates,
                "temperature": [36.5, 37.2, 38.1],
            }
        )

        result = self.ts.interpolate_to_regular_intervals(
            df,
            time_column="datetime",
            target_frequency="h",
        )

        # Check that hourly intervals are present
        hours = result["datetime"].dt.hour.unique()
        self.assertIn(8, hours)
        self.assertIn(9, hours)  # Interpolated hour
        self.assertIn(10, hours)
        self.assertIn(14, hours)

    def test_interpolate_to_regular_intervals_with_groupby(self):
        """Test interpolation with per-patient resampling."""
        dates1 = pd.to_datetime(
            [
                "2024-01-01 08:00",
                "2024-01-01 12:00",
            ]
        )
        dates2 = pd.to_datetime(
            [
                "2024-01-01 09:00",
                "2024-01-01 13:00",
            ]
        )

        df = pd.DataFrame(
            {
                "datetime": list(dates1) + list(dates2),
                "patient_id": ["P1", "P1", "P2", "P2"],
                "value": [10, 15, 20, 25],
            }
        )

        result = self.ts.interpolate_to_regular_intervals(
            df,
            time_column="datetime",
            target_frequency="h",
            group_by="patient_id",
        )

        # Check both patients have hourly data
        p1_hours = result[result["patient_id"] == "P1"]["datetime"].dt.hour.unique()
        p2_hours = result[result["patient_id"] == "P2"]["datetime"].dt.hour.unique()

        self.assertIn(8, p1_hours)
        self.assertIn(9, p1_hours)  # Interpolated
        self.assertIn(13, p2_hours)

    def test_feature_history_tracking(self):
        """Test that feature engineering steps are tracked."""
        df = pd.DataFrame(
            {
                "datetime": pd.date_range("2024-01-01", periods=5),
                "value": [10, 12, 15, 14, 18],
            }
        )

        # Apply multiple transformations
        df = self.ts.add_time_varying_covariates(
            df,
            target_column="value",
            lags=[1],
        )
        df = self.ts.add_moving_average_features(df, column="value", windows=[3])
        df = self.ts.add_trend_features(df, column="value", window=2)

        history = self.ts.get_feature_history()

        # Check all steps were recorded
        self.assertEqual(len(history), 3)
        self.assertEqual(history[0].feature_name, "time_varying_covariates_value")
        self.assertEqual(history[1].feature_name, "moving_average_value")
        self.assertEqual(history[2].feature_name, "trend_features_value")

    def test_time_series_feature_result_serialization(self):
        """Test TimeSeriesFeatureResult to_dict method."""
        result = TimeSeriesFeatureResult(
            feature_name="test",
            original_columns=["a", "b"],
            new_columns=["c", "d"],
            method="shift",
            parameters={"window": 3},
        )

        dict_result = result.to_dict()

        self.assertEqual(dict_result["feature_name"], "test")
        self.assertEqual(dict_result["original_columns"], ["a", "b"])
        self.assertEqual(dict_result["new_columns"], ["c", "d"])
        self.assertEqual(dict_result["method"], "shift")
        self.assertIn("timestamp", dict_result)

    def test_linear_interpolation_accuracy(self):
        """Test that linear interpolation gives correct values."""
        df = pd.DataFrame(
            {
                "datetime": pd.to_datetime(
                    [
                        "2024-01-01 08:00",
                        "2024-01-01 10:00",  # Exactly between 8 and 12
                        "2024-01-01 12:00",
                    ]
                ),
                "value": [10, np.nan, 18],
            }
        )

        result = self.ts.interpolate_to_regular_intervals(
            df,
            time_column="datetime",
            target_frequency="h",
            method="linear",
        )

        # At index 3 (10:00), should be exactly halfway between 10 and 18
        interpolated_value = result.loc[2, "value"]
        self.assertEqual(interpolated_value, 14.0)

    def test_perfect_trend_recovery(self):
        """Test trend slope recovery for perfectly linear data."""
        df = pd.DataFrame(
            {
                "datetime": pd.date_range("2024-01-01", periods=9, freq="D"),
                "value": list(range(10, 100, 10)),  # Perfect slope of 10 per day
            }
        )

        result = self.ts.add_trend_features(df, column="value", window=5)

        # Trend slope should be close to 10 (the actual slope)
        trend_slope = result["tr_value_trend_slope"].dropna()
        self.assertGreater(trend_slope.mean(), 9.0)


if __name__ == "__main__":
    unittest.main()
