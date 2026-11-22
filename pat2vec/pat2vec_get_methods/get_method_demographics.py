import logging
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_demo import search_demographics
from pat2vec.pat2vec_search.data_helper_functions import append_age_at_record_series
from pat2vec.util.ethnicity_abstractor import EthnicityAbstractor
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month

logger = logging.getLogger(__name__)

# Fields carried forward from a patient's earlier records when missing.
_FILL_COLUMNS = [
    "client_firstname",
    "client_lastname",
    "client_dob",
    "client_gendercode",
    "client_racecode",
    "client_deceaseddtm",
]
_TIME_COLUMN = "updatetime"
_SORT_COLUMN = "_updatetime_dt"
_DEMO_COLUMNS = [*_FILL_COLUMNS, _TIME_COLUMN]

_CENSUS_COLUMNS = [
    "census_white",
    "census_asian_or_asian_british",
    "census_black_african_caribbean_or_black_british",
    "census_mixed_or_multiple_ethnic_groups",
    "census_other_ethnic_group",
]
_FEATURE_COLUMNS = ["client_idcode", "male", "age", "dead", *_CENSUS_COLUMNS]


def _maybe_display(df: pd.DataFrame) -> None:
    """Display a frame if IPython is available; otherwise do nothing."""
    try:
        from IPython.display import display
    except ImportError:
        return
    display(df)


def _empty_demo(patlist: list[str]) -> pd.DataFrame:
    """One all-NaN demographics row per patient."""
    return pd.DataFrame({"client_idcode": list(patlist)}).assign(
        **dict.fromkeys(_DEMO_COLUMNS, np.nan),
    )


def _prepare_demo_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Sort a patient's records by time and forward-fill the critical fields.

    Adds a parsed UTC timestamp column (`_updatetime_dt`). Records with an
    unparseable time sort first, so they are never picked as the latest.
    """
    df = df.copy()
    for col in _DEMO_COLUMNS:
        if col not in df.columns:
            df[col] = np.nan

    df[_SORT_COLUMN] = pd.to_datetime(
        df[_TIME_COLUMN],
        errors="coerce",
        utc=True,
        format="mixed",
    )
    df = df.sort_values(["client_idcode", _SORT_COLUMN], na_position="first")
    df = df.reset_index(drop=True)

    # If a critical field is missing, impute it from the most recent non-null
    # value in the same patient's earlier records.
    df[_FILL_COLUMNS] = df.groupby("client_idcode", dropna=False)[_FILL_COLUMNS].ffill()
    return df


def _latest_per_patient(df: pd.DataFrame, patlist: list[str]) -> pd.DataFrame:
    """Keep each patient's latest record, with a NaN row for patients with none."""
    if df.empty:
        return _empty_demo(patlist)

    df = df.sort_values(["client_idcode", _SORT_COLUMN], na_position="first").copy()
    df[_TIME_COLUMN] = df.pop(_SORT_COLUMN)

    latest = df.drop_duplicates(subset="client_idcode", keep="last")
    latest.index = latest["client_idcode"].astype(str)

    result = latest.reindex([str(p) for p in patlist])
    result["client_idcode"] = list(patlist)
    return result.reset_index(drop=True)


def get_demo(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves demographic features for a patient.

    Takes the patient's latest demographic record in the target window (see
    `get_demographics3_batch`) and derives age, sex, deceased status and
    one-hot census ethnicity from it.

    Args:
        current_pat_client_id_code: The client ID code for the patient.
        target_date_range: The date range, in whatever form
            `get_start_end_year_month` accepts.
        pat_batch: The batch DataFrame containing demographic data.
        config_obj: Configuration object (`batch_mode`, `verbosity`, ...).
        cohort_searcher_with_terms_and_search: The function for cohort searching,
            used when `batch_mode` is off.

    Returns:
        A single-row DataFrame with `client_idcode` and the float columns `male`,
        `age`, `dead` and the five `census_*` columns, always in that order. If
        the patient has no demographic data, every feature is NaN.

    Raises:
        ValueError: If `config_obj` is None, or if more than one row results.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    verbosity = getattr(config_obj, "verbosity", 0)

    demo = get_demographics3_batch(
        [current_pat_client_id_code],
        target_date_range,
        pat_batch,
        config_obj=config_obj,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
    ).reset_index(drop=True)

    if verbosity >= 1:
        logger.debug(
            "get_demo: %d demographic row(s) for %s",
            len(demo),
            current_pat_client_id_code,
        )

    data_columns = [col for col in demo.columns if col != "client_idcode"]
    if demo[data_columns].isna().all().all():
        features = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})
        features = features.assign(
            **{col: np.nan for col in _FEATURE_COLUMNS if col != "client_idcode"},
        )
    else:
        if demo["client_dob"].notna().all():
            demo = _process_age(demo)
        else:
            demo["age"] = np.nan

        if demo["client_gendercode"].notna().all():
            demo = _process_sex(demo)
        else:
            demo["male"] = np.nan

        if demo["client_deceaseddtm"].notna().all():
            demo = _process_dead(demo)
        else:
            demo["dead"] = 0

        if demo["client_racecode"].notna().all():
            demo = _process_ethnicity(demo)
        else:
            for col in _CENSUS_COLUMNS:
                demo[col] = np.nan

        features = demo[_FEATURE_COLUMNS].copy()

    features = features.astype(
        {col: "float" for col in _FEATURE_COLUMNS if col != "client_idcode"},
    ).reset_index(drop=True)

    if len(features) != 1:
        msg = f"Expected one demographics row for {current_pat_client_id_code}, got {len(features)}."
        raise ValueError(msg)

    if verbosity >= 6:
        _maybe_display(features)

    return features


def _process_age(demo_dataframe: pd.DataFrame) -> pd.DataFrame:
    """Append the patient's age at the time of the record.

    Args:
        demo_dataframe: Demographics with `client_dob` and `updatetime` columns.

    Returns:
        The DataFrame with an added `age` column.

    """
    return append_age_at_record_series(demo_dataframe)


def _process_ethnicity(demo_dataframe: pd.DataFrame) -> pd.DataFrame:
    """Abstract and one-hot encode ethnicity into the census columns.

    Args:
        demo_dataframe: Demographics with a `client_racecode` column.

    Returns:
        A copy of the DataFrame with the five `census_*` columns added. Census
        groups that are not present are filled with 0.

    """
    ethnicity_df = EthnicityAbstractor.abstractEthnicity(
        demo_dataframe.copy(),
        outputNameString="_census",
        ethnicityColumnString="client_racecode",
    )

    encoded = pd.get_dummies(ethnicity_df["census"], prefix="census", dtype=int)
    encoded = encoded.reindex(columns=_CENSUS_COLUMNS, fill_value=0)

    out = demo_dataframe.copy()
    for col in _CENSUS_COLUMNS:
        out[col] = encoded[col]
    return out


def _process_sex(demo_dataframe: pd.DataFrame) -> pd.DataFrame:
    """Map `client_gendercode` to a binary `male` column.

    Matching is case-insensitive. Anything other than male or female becomes NaN.

    Args:
        demo_dataframe: Demographics with a `client_gendercode` column.

    Returns:
        A copy of the DataFrame with a `male` column (1 male, 0 female).

    """
    out = demo_dataframe.copy()
    normalised = out["client_gendercode"].astype(str).str.strip().str.lower()
    out["male"] = normalised.map({"male": 1, "female": 0})

    n_unmapped = int(out["male"].isna().sum())
    if n_unmapped:
        logger.warning(
            "%d record(s) with an unrecognised client_gendercode",
            n_unmapped,
        )
    return out


def _is_deceased(value: Any) -> int:
    """1 if a deceased date or flag is present, else 0."""
    return int(pd.notna(value) and str(value).strip() != "")


def _process_dead(demo_dataframe: pd.DataFrame) -> pd.DataFrame:
    """Map `client_deceaseddtm` to a binary `dead` column.

    Any non-empty value counts as deceased, whether it is a string or a
    datetime.

    Args:
        demo_dataframe: Demographics with a `client_deceaseddtm` column.

    Returns:
        A copy of the DataFrame with a `dead` column (1 deceased, 0 otherwise).

    """
    out = demo_dataframe.copy()
    out["dead"] = out["client_deceaseddtm"].map(_is_deceased)
    return out


def get_demographics3_batch(
    patlist: list[str],
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves the latest demographic record for each patient in a window.

    In batch mode the records come from `pat_batch`; otherwise they are searched
    for. Missing critical fields are forward-filled from the patient's earlier
    records. In batch mode that uses the patient's full history before the date
    window is applied; in search mode only records inside the window exist.

    Args:
        patlist: Patient client ID codes.
        target_date_range: The date range, in whatever form
            `get_start_end_year_month` accepts.
        pat_batch: The DataFrame containing patient data for batch mode. Ignored
            when `batch_mode` is off.
        config_obj: Configuration object (`batch_mode`, `verbosity`, ...).
        cohort_searcher_with_terms_and_search: The function for cohort searching,
            used when `batch_mode` is off.

    Returns:
        One row per patient in `patlist`, in `patlist` order: the patient's
        latest record in the window, or an all-NaN row (apart from
        `client_idcode`) if they have none.

    Raises:
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    patlist = list(patlist)
    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    if batch_mode:
        if pat_batch.empty or "client_idcode" not in pat_batch.columns:
            return _empty_demo(patlist)

        wanted = {str(p) for p in patlist}
        pat_rows = pat_batch[pat_batch["client_idcode"].astype(str).isin(wanted)]
        if pat_rows.empty:
            return _empty_demo(patlist)

        # Forward-fill over each patient's full history, then apply the window.
        prepared = _prepare_demo_frame(pat_rows)
        demo = filter_dataframe_by_timestamp(
            prepared,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            _TIME_COLUMN,
        ).copy()
    else:
        found = search_demographics(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=patlist,
            demographics_time_field=_TIME_COLUMN,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            output_filename=None,
            config_obj=config_obj,
        )
        if found.empty or "client_idcode" not in found.columns:
            demo = pd.DataFrame()
        else:
            demo = _prepare_demo_frame(found)

    if demo.empty and verbosity >= 1:
        logger.info("No demographics data found for %s", patlist)

    return _latest_per_patient(demo, patlist)
