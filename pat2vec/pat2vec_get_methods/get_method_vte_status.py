import logging
import os
from collections.abc import Callable

import numpy as np
import pandas as pd
from IPython.display import display

from pat2vec.util.elasticsearch_index_config import VTE_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)
SEARCH_TERM = "CORE_VTE_STATUS"
VTE_TIME_FIELD = "observationdocument_recordeddtm"


def search_vte(
    cohort_searcher_with_terms_and_search: Callable | None = None,
    client_id_codes: str | list[str] | None = None,
    observations_time_field: str = "observationdocument_recordeddtm",
    fields_override: list[str] | None = None,
    start_year: str = "1995",
    start_month: str = "01",
    start_day: str = "01",
    end_year: str = "2025",
    end_month: str = "12",
    end_day: str = "12",
    additional_custom_search_string: str | None = None,
    client_idcode_term_name: str = "client_idcode.keyword",
    index_name: str = "observations",
    output_filename: str | None = "vte_search_results.csv",
    overwrite: bool = False,
    config_obj: object | None = None,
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
        start_year (str): Start year for the search. Defaults to '1995'.
        start_month (str): Start month for the search. Defaults to '01'.
        start_day (str): Start day for the search. Defaults to '01'.
        end_year (str): End year for the search. Defaults to '2025'.
        end_month (str): End month for the search. Defaults to '12'.
        end_day (str): End day for the search. Defaults to '12'.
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
            is None.

    """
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
        logger.debug(f"Loading existing VTE data from {output_filename}")
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)

    start_year, start_month, start_day, end_year, end_month, end_day = (
        validate_input_dates(
            start_year,
            start_month,
            start_day,
            end_year,
            end_month,
            end_day,
        )
    )

    search_string = build_search_string(
        time_field=observations_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term=SEARCH_TERM,
    )

    fields_to_use = VTE_FIELDS
    if fields_override:
        fields_to_use = fields_override

    results = execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=(
            client_id_codes if isinstance(client_id_codes, list) else [client_id_codes]
        ),
        time_field=observations_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=client_idcode_term_name,
    )

    return results


def prepare_vte_data(raw_data: pd.DataFrame) -> pd.DataFrame:
    """Filters for valid CORE_VTE_STATUS records and drops NAs.

    Args:
    ----
        raw_data (pd.DataFrame): The raw observation data.

    Returns:
    -------
        pd.DataFrame: A cleaned DataFrame containing only valid VTE status records.

    Raises:
    ------
        KeyError: If required columns are missing from the input DataFrame.
        ValueError: If `raw_data` is None or empty.

    """
    return raw_data[raw_data["obscatalogmasteritem_displayname"] == SEARCH_TERM].copy()


def calculate_vte_features(
    features_data: pd.DataFrame,
    current_pat_client_id_code: str,
    negate_biochem: bool = False,
) -> pd.DataFrame:
    """Generates numeric summary features from VTE observations.

    Maps VTE status strings to binary values and calculates summary statistics
    (mean, median, std, etc.).

    Args:
    ----
        features_data (pd.DataFrame): The prepared VTE status data.
        current_pat_client_id_code (str): The patient's client ID.
        negate_biochem (bool): If True, returns features with NaN values when
            no data is available. Defaults to False.

    Returns:
    -------
        pd.DataFrame: A single-row DataFrame with summary statistics for VTE status.

    Raises:
    ------
        KeyError: If required columns are missing from the input DataFrame.

    """
    term = "vte_status"
    mapping = {
        "High risk of VTE High risk of bleeding": 1,
        "High risk of VTE Low risk of bleeding": 0,
    }

    features = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    value_array = (
        features_data["observation_valuetext_analysed"]
        .map(mapping)
        .dropna()
        .astype(float)
    )

    if len(value_array) > 0:
        features[f"{term}_mean"] = value_array.mean()
        features[f"{term}_median"] = value_array.median()
        features[f"{term}_std"] = value_array.std()
        features[f"{term}_max"] = value_array.max()
        features[f"{term}_min"] = value_array.min()
        features[f"{term}_n"] = value_array.shape[0]
    elif negate_biochem:
        for stat in ["mean", "median", "std", "max", "min", "n"]:
            features[f"{term}_{stat}"] = np.nan

    return features


def get_vte_status(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: object | None = None,
    cohort_searcher_with_terms_and_search: Callable | None = None,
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

    batch_mode = config_obj.batch_mode
    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if pat_batch.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    # Retrieve data
    if batch_mode:
        raw_data = filter_dataframe_by_timestamp(
            pat_batch,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            "observationdocument_recordeddtm",
        )
    else:
        raw_data = search_vte(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field="observationdocument_recordeddtm",
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            client_idcode_term_name=config_obj.client_idcode_term_name,
            output_filename=None,
            config_obj=config_obj,
        )

    if len(raw_data) == 0:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    # Prepare & calculate features
    features_data = prepare_vte_data(raw_data)
    features = calculate_vte_features(
        features_data,
        current_pat_client_id_code,
        negate_biochem=config_obj.negate_biochem,
    )

    if config_obj.verbosity >= 6:
        display(features)

    return features


def get_vte_status_features(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: object | None = None,
    cohort_searcher_with_terms_and_search: Callable | None = None,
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
    batch_mode = config_obj.batch_mode

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if pat_batch.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if batch_mode:
        current_pat_raw = filter_dataframe_by_timestamp(
            pat_batch,
            start_year,
            start_month,
            end_day,
            end_month,
            VTE_TIME_FIELD,
        )
    else:
        current_pat_raw = search_vte(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=VTE_TIME_FIELD,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            additional_custom_search_string=None,
            client_idcode_term_name=config_obj.client_idcode_term_name,
            index_name="observations",
            output_filename=None,
            config_obj=config_obj,
        )

    if len(current_pat_raw) == 0:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    features_data = prepare_vte_data(current_pat_raw)
    features = calculate_vte_features(
        features_data,
        current_pat_client_id_code,
        negate_biochem=config_obj.negate_biochem,
    )

    if config_obj.verbosity >= 6:
        display(features)

    return features
