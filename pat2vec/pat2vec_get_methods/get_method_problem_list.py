"""
Patient problem list extraction methods.

This module provides methods to extract and process patient problem list data from batch records,
generating count features for different problem statuses and temporal statistics.

Key Functions:
    - get_current_pat_problem_list(): Extract problem list features for a patient

Notes:
    - Processes pre-loaded batch data (not direct Elasticsearch search)
    - Uses updatetime as default time field for filtering
    - Returns problem status counts and days-since-last-record features

"""

import logging
from typing import Any

import pandas as pd

from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month

logger = logging.getLogger(__name__)


def get_current_pat_problem_list(
    current_pat_client_id_code: str,
    target_date_range: tuple[Any, Any],
    pat_batch: pd.DataFrame,
    config_obj: Any,
) -> pd.DataFrame:
    """Extracts features for the patient's problem list.

    Args:
    ----
        current_pat_client_id_code: The patient's ID code.
        target_date_range: A tuple of (start_datetime, end_datetime).
        pat_batch: DataFrame containing a batch of problem list records.
        config_obj: The configuration object.

    Returns:
    -------
        pd.DataFrame: A single-row DataFrame containing problem list features.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise AttributeError(msg)

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    time_field = getattr(config_obj, "problem_list_time_field", "updatetime")

    if pat_batch.empty and len(pat_batch.columns) == 0:
        current_pat_problem_list = pd.DataFrame()
    else:
        current_pat_problem_list = filter_dataframe_by_timestamp(
            pat_batch,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            timestamp_string=time_field,
        ).copy()

    if current_pat_problem_list.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    df = current_pat_problem_list[
        current_pat_problem_list["client_idcode"] == current_pat_client_id_code
    ].copy()

    if df.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    # Coerce numeric values once after merge
    df["problem_status"] = pd.to_numeric(df["problem_status"], errors="coerce")

    # Use window end as reference date for reproducible features
    reference_date = pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    # Group by instead of manual per-item filtering
    grouped_data = df.groupby("problem_status")

    for status_value, group_df in grouped_data:
        status_str = str(status_value)
        cleaned_df = group_df.dropna(subset=["problem_status"]).copy()

        df_len = len(cleaned_df)

        feature_dict[f"problem_status_{status_str}"] = [df_len]

    # Compute stats once and reuse
    total_count = len(df)
    feature_dict["problem_list_count"] = [float(total_count)]

    if "updatetime" in df.columns:
        df["datetime"] = pd.to_datetime(
            df["updatetime"],
            errors="coerce",
            utc=True,
            format="mixed",
        )

        valid_datetimes = df.dropna(subset=["datetime"])

        if len(valid_datetimes) >= 1:
            sorted_df = valid_datetimes.sort_values(by="datetime", kind="stable")
            latest_date_object = sorted_df.iloc[-1]["datetime"]
            delta_days_since_last = max(0, (reference_date - latest_date_object).days)
            feature_dict["problem_list_days_since_last"] = [delta_days_since_last]

            if len(valid_datetimes) >= 2:
                oldest_date_object = sorted_df.iloc[0]["datetime"]
                delta_between_first_last = (
                    latest_date_object - oldest_date_object
                ).days
                feature_dict["problem_list_days_between_first_last"] = [
                    delta_between_first_last,
                ]

    return pd.DataFrame(feature_dict)
