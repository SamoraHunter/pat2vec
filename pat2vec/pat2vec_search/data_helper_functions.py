from datetime import date, datetime

import numpy as np
import pandas as pd


def appendAge(dataFrame: pd.DataFrame) -> pd.DataFrame:
    """Calculates current age and appends it as a new 'age' column.

    Args:
    ----
        dataFrame: A DataFrame containing a 'client_dob' column with
            date of birth strings.

    Returns:
    -------
        The DataFrame with an added 'age' column.

    """

    def age(born):
        if pd.isna(born) or not str(born).strip():
            return np.nan
        try:
            born_str = str(born).split(".")[0].strip()
            born = datetime.strptime(born_str, "%Y-%m-%dT%H:%M:%S").date()
            today = date.today()
            return (
                today.year
                - born.year
                - ((today.month, today.day) < (born.month, born.day))
            )
        except (ValueError, AttributeError):
            return np.nan

    dataFrame["age"] = dataFrame["client_dob"].apply(age)

    return dataFrame


def appendAgeAtRecord(dataFrame: pd.DataFrame) -> pd.DataFrame:
    """Calculates age at the time of record and appends it as 'ageAtRecord'.

    Args:
    ----
        dataFrame: A DataFrame with 'client_dob' and 'updatetime' columns.

    Returns:
    -------
        The DataFrame with an added 'ageAtRecord' column.

    """

    def ageAtRecord(row):
        dob_str = (
            str(row["client_dob"]).split(".")[0].strip()
            if row["client_dob"] is not None
            else ""
        )
        updt_str = (
            str(row["updatetime"]).split(".")[0].strip()
            if row["updatetime"] is not None
            else ""
        )

        if not dob_str or not updt_str:
            return np.nan

        try:
            born = datetime.strptime(dob_str, "%Y-%m-%dT%H:%M:%S").date()
            updateTime = datetime.strptime(updt_str, "%Y-%m-%dT%H:%M:%S").date()

            today = updateTime
            return (
                today.year
                - born.year
                - ((today.month, today.day) < (born.month, born.day))
            )
        except (ValueError, AttributeError):
            return np.nan

    dataFrame["ageAtRecord"] = dataFrame.apply(ageAtRecord, axis=1)
    return dataFrame


def append_age_at_record_series(series: pd.Series) -> pd.Series:
    """Calculates age at record time for a single row (passed as a Series).

    Args:
    ----
        series: A pandas Series representing a single row, containing
            'client_dob' and 'updatetime'.

    Returns:
    -------
        The input Series with an added 'age' value.

    """

    def age_at_record(row):
        dob_value = row["client_dob"]
        if isinstance(dob_value, pd.Series):
            dob_value = dob_value.iloc[0] if len(dob_value) > 0 else None
        if isinstance(dob_value, datetime) or hasattr(dob_value, "strftime"):
            dob_value = dob_value.strftime("%Y-%m-%dT%H:%M:%S")

        if "updatetime" not in row.index:
            return np.nan
        updatedt_value = row["updatetime"]
        if isinstance(updatedt_value, pd.Series):
            updatedt_value = updatedt_value.iloc[0] if len(updatedt_value) > 0 else None
        if isinstance(updatedt_value, datetime) or hasattr(updatedt_value, "strftime"):
            updatedt_value = updatedt_value.strftime("%Y-%m-%dT%H:%M:%S")

        dob_str = str(dob_value).split(".")[0].strip() if dob_value is not None else ""
        updt_str = (
            str(updatedt_value).split(".")[0].strip()
            if updatedt_value is not None
            else ""
        )

        if not dob_str or not updt_str:
            return np.nan

        born = datetime.strptime(
            dob_str.replace(" ", "T"),
            "%Y-%m-%dT%H:%M:%S",
        ).date()

        updateTime = datetime.strptime(
            updt_str.replace(" ", "T"),
            "%Y-%m-%dT%H:%M:%S",
        ).date()

        today = updateTime
        return (
            today.year - born.year - ((today.month, today.day) < (born.month, born.day))
        )

    series["age"] = age_at_record(series)

    return series


def df_column_uniquify(df: pd.DataFrame) -> pd.DataFrame:
    """Ensures all column names in a DataFrame are unique.

    If duplicate column names are found, they are made unique by appending a
    suffix (e.g., 'col_1', 'col_2').

    Args:
    ----
        df: The DataFrame to process.

    Returns:
    -------
        The DataFrame with unique column names.

    """
    df_columns = df.columns
    new_columns = []
    for item in df_columns:
        counter = 0
        newitem = item
        while newitem in new_columns:
            counter += 1
            newitem = f"{item}_{counter}"
        new_columns.append(newitem)
    df.columns = new_columns
    return df
