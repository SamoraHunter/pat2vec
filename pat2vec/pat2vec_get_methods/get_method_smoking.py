import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import SMOKING_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)
SEARCH_TERM = "CORE_SmokingStatus"


def calculate_smoking_features(
    features_data: pd.DataFrame,
    current_pat_client_id_code: str,
    negate_biochem: bool = False,
) -> dict[str, Any]:
    """Generates binary smoking status features from observation values.

    Creates binary flags indicating if a patient has records for being a
    'Current Smoker' or 'Non-Smoker'.

    Args:
        features_data (pd.DataFrame): The prepared smoking status data.
        current_pat_client_id_code (str): The patient's client ID.
        negate_biochem (bool): If True, returns features with NaN values when
            no data is available. Defaults to False.

    Returns:
        dict[str, Any]: A dictionary of calculated features for smoking status.

    """
    term = "smoking_status"
    categories = {
        "current": "Current smoker|Smoker",
        "non": "Never smoked|Ex-smoker",
    }

    features: dict[str, Any] = {"client_idcode": current_pat_client_id_code}

    if len(features_data) > 0 and len(features_data.columns) > 0:
        if "observation_valuetext_analysed" in features_data.columns:
            value_array = (
                features_data["observation_valuetext_analysed"].dropna().astype(str)
            )
            for suffix, match_str in categories.items():
                matches = value_array.str.contains(match_str, na=False).astype(int)
                if not matches.empty:
                    features[f"{term}_{suffix}"] = int(matches.max())
                else:
                    features[f"{term}_{suffix}"] = 0
    elif negate_biochem:
        for suffix in categories:
            features[f"{term}_{suffix}"] = np.nan

    return features


def search_smoking(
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
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Searches for CORE_SmokingStatus observations.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        observations_time_field (str): The timestamp field for filtering
            observations. Defaults to 'observationdocument_recordeddtm'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `SMOKING_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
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
            load from or save to. Defaults to None (no caching).
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the raw smoking status observation data.

    Raises:
        ValueError: If `cohort_searcher_with_terms_and_search` or `client_id_codes`
            is None.

    """
    now = pd.Timestamp.now(tz="UTC").normalize()

    if end_year is None and end_month is None and end_day is None:
        end_year, end_month, end_day = now.year, now.month, now.day
    else:
        if end_year is None or end_month is None or end_day is None:
            msg = (
                "end_year, end_month, and end_day must all be None or all be provided."
            )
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
        logger.debug("Loading existing smoking data from %s", output_filename)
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

    fields_to_use = SMOKING_FIELDS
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


def get_current_pat_smoking(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves CORE_SmokingStatus features for a patient within a date range.

    This function fetches smoking status observation data, either from a pre-loaded
    batch or by searching Elasticsearch, and then creates binary features indicating
    the presence of records for different smoking statuses.

    Args:
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple): A tuple representing the target date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object with settings like
            `batch_mode` and `negate_biochem`. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing smoking status features for the patient.

    Raises:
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
        "observationdocument_recordeddtm",
    )

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching smoking data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["smoking"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        # Guard against empty_pat_batch with no columns before filtering
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_smoking = pd.DataFrame()
        else:
            current_pat_smoking = filter_dataframe_by_timestamp(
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
        current_pat_smoking = search_smoking(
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
            "After smoking load: %d rows for %s",
            len(current_pat_smoking),
            current_pat_client_id_code,
        )

    # Add required columns as scalars to maintain empty frame or existing column count
    required_columns = {
        "obscatalogmasteritem_displayname": np.nan,
        "observation_valuetext_analysed": np.nan,
        observations_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_smoking.columns:
            current_pat_smoking[col] = fill

    # Ensure 'datetime' column is always a proper datetime object
    if observations_time_field in current_pat_smoking.columns:
        current_pat_smoking["datetime"] = pd.to_datetime(
            current_pat_smoking[observations_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    smoking_itemname_list = list(
        current_pat_smoking["obscatalogmasteritem_displayname"].dropna().unique(),
    )

    if not smoking_itemname_list or SEARCH_TERM not in smoking_itemname_list:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    # Filter for valid CORE_SmokingStatus records
    current_pat_smoking = current_pat_smoking[
        current_pat_smoking["obscatalogmasteritem_displayname"] == SEARCH_TERM
    ].copy()

    if current_pat_smoking.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    value_series = (
        current_pat_smoking["observation_valuetext_analysed"].dropna().astype(str)
    )

    term = "smoking_status"
    categories = {
        "current": "Current smoker|Smoker",
        "non": "Never smoked|Ex-smoker",
    }

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    for suffix, match_str in categories.items():
        matches = value_series.str.contains(match_str, na=False).astype(int)
        if not matches.empty:
            feature_dict[f"{term}_{suffix}"] = [int(matches.max())]
        else:
            feature_dict[f"{term}_{suffix}"] = [0]

    df_unique_filtered = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered


get_smoking_features = get_current_pat_smoking
get_smoking = get_current_pat_smoking


def prepare_smoking_data(raw_data: pd.DataFrame) -> pd.DataFrame:
    """Filters for valid CORE_SmokingStatus records and drops NAs.

    Args:
        raw_data (pd.DataFrame): The raw observation data.

    Returns:
        pd.DataFrame: A cleaned DataFrame containing only valid smoking status records.

    Raises:
        KeyError: If required columns are missing from the input DataFrame.

    """
    if raw_data.empty or "obscatalogmasteritem_displayname" not in raw_data.columns:
        return pd.DataFrame()
    data = raw_data[raw_data["obscatalogmasteritem_displayname"] == SEARCH_TERM].copy()
    return data.dropna(subset=["observation_valuetext_analysed"])
