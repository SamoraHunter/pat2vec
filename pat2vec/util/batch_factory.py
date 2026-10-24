"""Factory functions for creating empty DataFrames for batch operations."""

import pandas as pd


def create_empty_epr_batch() -> pd.DataFrame:
    """Create an empty EPR batch DataFrame with required columns.

    Returns:
        Empty DataFrame with columns: updatetime, body_analysed

    """
    return pd.DataFrame(columns=["updatetime", "body_analysed"])


def create_empty_mct_batch() -> pd.DataFrame:
    """Create an empty MCT batch DataFrame with required columns.

    Returns:
        Empty DataFrame with columns:
            - observationdocument_recordeddtm
            - observation_valuetext_analysed

    """
    return pd.DataFrame(
        columns=[
            "observationdocument_recordeddtm",
            "observation_valuetext_analysed",
        ],
    )


def create_empty_textual_obs_batch() -> pd.DataFrame:
    """Create an empty textual observation batch DataFrame with required columns.

    Returns:
        Empty DataFrame with columns: basicobs_entered, textualObs

    """
    return pd.DataFrame(columns=["basicobs_entered", "textualObs"])


def create_empty_reports_batch() -> pd.DataFrame:
    """Create an empty reports batch DataFrame with required columns.

    Returns:
        Empty DataFrame with columns: updatetime, observation_valuetext_analysed

    """
    return pd.DataFrame(columns=["updatetime", "observation_valuetext_analysed"])


def create_empty_batch() -> pd.DataFrame:
    """Create a generic empty DataFrame.

    Returns:
        Empty DataFrame with no columns

    """
    return pd.DataFrame()
