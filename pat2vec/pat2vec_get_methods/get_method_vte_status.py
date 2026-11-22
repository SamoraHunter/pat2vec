import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import VTE_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)
SEARCH_TERM = "CORE_VTE_STATUS"
VTE_TIME_FIELD = "observationdocument_recordeddtm"


def search_vte(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    observations_time_field: str = "observationdocument_recordeddtm",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string: str | None = None,
    client_idcode_term_name: str = "client_idcode.keyword",
    index_name: str = "observations",
    output_filename: str | None = "vte_search_results.csv",
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Searches for CORE_VTE_STATUS observations.

    Args:
    ----
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        observations_time_field (str): The timestamp field for filtering
            observations. Defaults to 'observationdocument_recordeddtm'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `VTE_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to '1995'.
        start_month (Union[int, str]): Start month for the search. Defaults to '01'.
        start_day (Union[int, str]): Start day for the search. Defaults to '01'.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        client_idcode_term_name (str): The name of the client ID code field in
            the index. Defaults to "client_idcode.keyword".
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to "vte_search_results.csv".
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the raw VTE status observation data.

    Raises:
    ------
        ValueError: If `cohort_searcher_with_terms_and_search` or `client_id_codes`
            is None, or if end_year, end_month, and end_day are partially provided.

    """
    now = pd.Timestamp.now(tz="UTC").normalize()

    if end_year is None and end_month is None and end_day is None:
        end_year, end_month, end_day = now.year, now.month, now.day
    elif end_year is None or end_month is None or end_day is None:
        msg = "end_year, end_month, and end_day must all be None or all be provided."
        raise ValueError(msg)

    if (
        output_filename
        and config_obj
        and hasattr(config_obj, "root_path")
        and hasattr(config_obj, "proj_name")
    ):
        output_filename = os.path.join(
            config_obj.root_path,
            config_obj.proj_name,
            output_filename,
        )

    if output_filename and os.path.exists(output_filename) and not overwrite:
        logger.debug("Loading existing VTE data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)

    if isinstance(client_id_codes, str):
        client_id_codes = [client_id_codes]

    start_year, start_month, start_day, end_yr, end_mon, end_dy = validate_input_dates(
        int(start_year),
        int(start_month),
        int(start_day),
        int(end_year),
        int(end_month),
        int(end_day),
    )

    search_string = build_search_string(
        time_field=observations_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term=SEARCH_TERM,
    )

    fields_to_use = VTE_FIELDS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=observations_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=client_idcode_term_name,
    )


def prepare_vte_data(raw_data: pd.DataFrame) -> pd.DataFrame:
    """Filters for valid CORE_VTE_STATUS records and drops NAs.

    Args:
        raw_data (pd.DataFrame): The raw observation data.

    Returns:
        pd.DataFrame: A cleaned DataFrame containing only valid VTE status records.

    Raises:
        KeyError: If required columns are missing from the input DataFrame.
        ValueError: If `raw_data` is None or empty.

    """
    if raw_data is None or raw_data.empty:
        msg = "raw_data cannot be None or empty."
        raise ValueError(msg)
    if "obscatalogmasteritem_displayname" not in raw_data.columns:
        msg = "Missing required column: obscatalogmasteritem_displayname"
        raise KeyError(msg)

    filtered_df = raw_data[
        raw_data["obscatalogmasteritem_displayname"] == SEARCH_TERM
    ].copy()

    if filtered_df.empty:
        for col in [
            "observation_valuetext_analysed",
            "observationdocument_recordeddtm",
        ]:
            if col not in filtered_df.columns:
                filtered_df[col] = np.nan

    return filtered_df


def calculate_vte_features(
    features_data: pd.DataFrame,
    current_pat_client_id_code: str,
    negate_biochem: bool = False,
) -> pd.DataFrame:
    """Generates numeric summary features from VTE observations.

    Maps VTE status strings to binary values and calculates summary statistics
    (mean, median, std, etc.).

    Args:
        features_data (pd.DataFrame): The prepared VTE status data.
        current_pat_client_id_code (str): The patient's client ID.
        negate_biochem (bool): If True, returns features with NaN values when
            no data is available. Defaults to False.

    Returns:
        pd.DataFrame: A single-row DataFrame with summary statistics for VTE status.

    Raises:
        KeyError: If required columns are missing from the input DataFrame.

    """
    term = "vte_status"
    mapping = {
        "High risk of VTE High risk of bleeding": 1,
        "High risk of VTE Low risk of bleeding": 0,
    }

    features = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if (
        features_data.empty
        or "observation_valuetext_analysed" not in features_data.columns
    ):
        if negate_biochem:
            for stat in ["mean", "median", "std", "max", "min", "n"]:
                features[f"{term}_{stat}"] = np.nan
        return features

    value_array = (
        features_data["observation_valuetext_analysed"]
        .map(mapping)
        .dropna()
        .pipe(pd.to_numeric, errors="coerce")
    )

    if len(value_array) > 0:
        mean_val = value_array.mean()
        median_val = value_array.median()
        std_val = value_array.std() if len(value_array) >= 2 else np.nan
        max_val = value_array.max()
        min_val = value_array.min()

        features[f"{term}_mean"] = [mean_val]
        features[f"{term}_median"] = [median_val]
        features[f"{term}_std"] = [std_val]
        features[f"{term}_max"] = [max_val]
        features[f"{term}_min"] = [min_val]
        features[f"{term}_n"] = [len(value_array)]
    elif negate_biochem:
        for stat in ["mean", "median", "std", "max", "min", "n"]:
            features[f"{term}_{stat}"] = np.nan

    return features


def get_vte_status(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves CORE_VTE_STATUS features for a patient within a date range.

    This function fetches VTE status observation data, either from a pre-loaded
    batch or by searching. It then maps the statuses to numeric values and
    calculates summary statistics.

    Args:
    ----
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple): A tuple representing the target date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object with settings like
            `batch_mode` and `negate_biochem`. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing VTE status features for the patient.

    Raises:
    ------
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None. Provide a valid configuration."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    observations_time_field = getattr(
        config_obj,
        "observations_time_field",
        VTE_TIME_FIELD,
    )

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching VTE data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["vte"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            raw_data = pd.DataFrame()
        else:
            raw_data = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                observations_time_field,
            ).copy()
    else:
        raw_data = search_vte(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=observations_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            client_idcode_term_name=getattr(
                config_obj,
                "client_idcode_term_name",
                "client_idcode.keyword",
            ),
            output_filename=None,
            config_obj=config_obj,
        )

    if verbosity >= 1:
        logger.info(
            "After VTE load: %d rows for %s",
            len(raw_data),
            current_pat_client_id_code,
        )

    required_columns = {
        "obscatalogmasteritem_displayname": np.nan,
        "observation_valuetext_analysed": np.nan,
        observations_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in raw_data.columns:
            raw_data[col] = fill

    if observations_time_field in raw_data.columns:
        raw_data["datetime"] = pd.to_datetime(
            raw_data[observations_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    if raw_data.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    features_data = prepare_vte_data(raw_data)
    if features_data.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    features = calculate_vte_features(
        features_data,
        current_pat_client_id_code,
        negate_biochem=bool(getattr(config_obj, "negate_biochem", False)),
    )

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(features)
        except ImportError:
            pass

    return features


def get_vte_status_features(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves VTE status features for a patient within a date range.

    This function fetches VTE status observation data, either from a pre-loaded
    batch or by searching, and returns feature columns (not just client_idcode).

    Args:
    ----
        current_pat_client_id_code (str): The patient's client ID.
        target_date_range (Tuple[int, int, int, int, int, int]): A tuple representing
            the target date range as (start_year, start_month, end_year, end_month,
            start_day, end_day).
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object with settings like
            `batch_mode`. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing VTE status features for the patient.

    Raises:
    ------
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    observations_time_field = getattr(
        config_obj,
        "observations_time_field",
        VTE_TIME_FIELD,
    )

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching VTE features",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["vte"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_raw = pd.DataFrame()
        else:
            current_pat_raw = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                observations_time_field,
            ).copy()
    else:
        current_pat_raw = search_vte(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=observations_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            additional_custom_search_string=None,
            client_idcode_term_name=getattr(
                config_obj,
                "client_idcode_term_name",
                "client_idcode.keyword",
            ),
            index_name="observations",
            output_filename=None,
            config_obj=config_obj,
        )

    if verbosity >= 1:
        logger.info(
            "After VTE features load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    required_columns = {
        "obscatalogmasteritem_displayname": np.nan,
        "observation_valuetext_analysed": np.nan,
        observations_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_raw.columns:
            current_pat_raw[col] = fill

    if observations_time_field in current_pat_raw.columns:
        current_pat_raw["datetime"] = pd.to_datetime(
            current_pat_raw[observations_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    if current_pat_raw.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    features_data = prepare_vte_data(current_pat_raw)
    if features_data.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    features = calculate_vte_features(
        features_data,
        current_pat_client_id_code,
        negate_biochem=bool(getattr(config_obj, "negate_biochem", False)),
    )

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(features)
        except ImportError:
            pass

    return features
