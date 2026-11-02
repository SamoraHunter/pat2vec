import logging
import os
from collections.abc import Callable

import numpy as np
import pandas as pd
from IPython.display import display

from pat2vec.util.elasticsearch_index_config import HOSP_SITE_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)
SEARCH_TERM = "CORE_HospitalSite"


def search_hospital_site(
    cohort_searcher_with_terms_and_search=None,
    client_id_codes=None,
    observations_time_field="observationdocument_recordeddtm",
    fields_override: list[str] | None = None,
    start_year="1995",
    start_month="01",
    start_day="01",
    end_year="2025",
    end_month="12",
    end_day="12",
    additional_custom_search_string=None,
    client_idcode_term_name="client_idcode.keyword",
    index_name: str = "observations",
    output_filename: str | None = "hosp_site_search_results.csv",
    overwrite: bool = False,
    config_obj: object | None = None,
):
    """Search hospital site observations via cohort search API.

    Searches for CORE_HospitalSite observations within a specified date range.
    Results can be cached to or loaded from a CSV file if specified.

    Args:
    ----
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (str): The client ID code(s) of the patient(s). Can be a single
            string or list of strings. Defaults to None.
        observations_time_field (str): The timestamp field for filtering
            observations. Defaults to 'observationdocument_recordeddtm'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `HOSP_SITE_FIELDS`. Defaults to None.
        start_year (str): Start year for the search. Defaults to '1995'.
        start_month (str): Start month for the search. Defaults to '01'.
        start_day (str): Start day for the search. Defaults to '01'.
        end_year (str): End year for the search. Defaults to '2025'.
        end_month (str): End month for the search. Defaults to '12'.
        end_day (str): End day for the search. Defaults to '12'.
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        client_idcode_term_name (str): The Elasticsearch term name for client ID code.
            Defaults to "client_idcode.keyword".
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to "hosp_site_search_results.csv".
        overwrite (bool): If True, perform the search even if `output_filename`
            exists and skip loading from cache. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path
            and proj_name for output file path construction. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing hospital site observation data with
            columns defined in HISP_SITE_FIELDS.

    Raises:
    ------
        ValueError: If `cohort_searcher_with_terms_and_search` or `client_id_codes` is None.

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
        logger.debug(f"Loading existing hosp site data from {output_filename}")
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

    fields_to_use = HOSP_SITE_FIELDS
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


def prepare_hospital_site_data(raw_data):
    """Filter to valid CORE_HospitalSite records and drop rows with missing values.

    Args:
    ----
        raw_data (pd.DataFrame): Raw hospital site observation data.

    Returns:
    -------
        pd.DataFrame: Filtered DataFrame containing only valid CORE_HospitalSite
            records with no missing values in any column.

    """
    data = raw_data[raw_data["obscatalogmasteritem_displayname"] == SEARCH_TERM].copy()
    return data.dropna()


def calculate_hospital_site_features(
    features_data,
    current_pat_client_id_code,
    negate_biochem=False,
):
    """Generate binary hospital site features from observation values.

    Creates binary indicators for hospital sites (DH and PRUH) based on whether
    the observation_valuetext_analysed contains the respective site codes.

    Args:
    ----
        features_data (pd.DataFrame): DataFrame containing filteredhospital site
            observation data with 'observation_valuetext_analysed' column.
        current_pat_client_id_code (str): The client ID code of the patient.
        negate_biochem (bool): If True, sets hospital site features to NaN when
            no data is available. Defaults to False.

    Returns:
    -------
        pd.DataFrame: A single-row DataFrame with binary indicators for hospital
            sites including 'client_idcode', '{term}_dh', and '{term}_ph'.

    """
    term = "hosp_site".lower()
    features = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if len(features_data) > 0:
        value_array = features_data["observation_valuetext_analysed"].dropna()
        features[f"{term}_dh"] = value_array.str.contains("DH").astype(int).max()
        features[f"{term}_ph"] = value_array.str.contains("PRUH").astype(int).max()

    elif negate_biochem:
        features[f"{term}_dh"] = np.nan
        features[f"{term}_ph"] = np.nan

    return features


def get_hosp_site(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: object | None = None,
    cohort_searcher_with_terms_and_search: Callable | None = None,
) -> pd.DataFrame:
    """Retrieves CORE_HospitalSite features for a patient within a date range.

    This function fetches hospital site observation data, either from a pre-loaded
    batch or by searching, and then creates binary features indicating the presence
    of records from specific hospital sites (DH and PRUH).

    Args:
    ----
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[int, int, int, int, int, int]): A tuple representing
            the target date range as (start_year, start_month, end_year, end_month,
            start_day, end_day).
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object with settings like
            `batch_mode`, `negate_biochem`, and `client_idcode_term_name`.
            Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A single-row DataFrame containing hospital site features for the
            patient including 'client_idcode', 'hosp_site_dh', and 'hosp_site_ph'.

    Raises:
    ------
        ValueError: If config_obj is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None. Please provide a valid configuration."
        raise ValueError(
            msg,
        )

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
        raw_data = search_hospital_site(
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
    features_data = prepare_hospital_site_data(raw_data)
    features = calculate_hospital_site_features(
        features_data,
        current_pat_client_id_code,
        negate_biochem=config_obj.negate_biochem,
    )

    if config_obj.verbosity >= 6:
        display(features)

    return features
