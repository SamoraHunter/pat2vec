import logging
import os

import numpy as np
import pandas as pd
from IPython.display import display

from pat2vec.util.elasticsearch_index_config import BMI_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_height_observations(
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
    index_name: str = "observations",
    output_filename: str | None = "height_search_results.csv",
    overwrite: bool = False,
    config_obj: object | None = None,
):
    """Searches for Height-related observation data within a date range.

    Uses a cohort searcher to find observations related to height.
    Results can be saved to or loaded from a CSV file if specified.

    Args:
    ----
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[str]): The client ID code(s) of the patient(s).
            Can be a single string or list of strings. Defaults to None.
        observations_time_field (str): The timestamp field for filtering
            observations. Defaults to 'observationdocument_recordeddtm'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `BMI_FIELDS`. Defaults to None.
        start_year (str): Start year for the search. Defaults to '1995'.
        start_month (str): Start month for the search. Defaults to '01'.
        start_day (str): Start day for the search. Defaults to '01'.
        end_year (str): End year for the search. Defaults to '2025'.
        end_month (str): End month for the search. Defaults to '12'.
        end_day (str): End day for the search. Defaults to '12'.
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to "height_search_results.csv".
        overwrite (bool): If True, perform the search even if `output_filename`
            exists and skip loading from cache. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path
            and proj_name for output file path construction. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the raw height observation data with
            columns defined in BMI_FIELDS.

    Raises:
    ------
        ValueError: If `cohort_searcher_with_terms_and_search`, `client_id_codes`,
            or `observations_time_field` is None.
        ValueError: If date components are all None.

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
        logger.debug(f"Loading existing height data from {output_filename}")
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)
    if observations_time_field is None:
        msg = "observations_time_field cannot be None."
        raise ValueError(msg)
    if any(
        x is None
        for x in [start_year, start_month, start_day, end_year, end_month, end_day]
    ):
        msg = "Date components cannot be None."
        raise ValueError(msg)

    if isinstance(client_id_codes, str):
        client_id_codes = [client_id_codes]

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
        search_filter_term="OBS Height",
    )

    fields_to_use = BMI_FIELDS
    if fields_override:
        fields_to_use = fields_override

    results = execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=observations_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )

    return results


def calculate_height_features(
    height_sample,
    term_prefix="height",
    negate_biochem=False,
):
    """Calculate statistical features from height observations.

    Args:
    ----
        height_sample (pd.DataFrame): DataFrame containing the observation data with
            'observation_valuetext_analysed' column.
        term_prefix (str): Prefix for feature column names. Defaults to "height".
        negate_biochem (bool): If True, returns features with NaN values when
            no data is available. Defaults to False.

    Returns:
    -------
        Dict[str, Union[float, int]]: A dictionary of calculated features including
            mean, median, std, max, and min.

    """
    features = {}

    if len(height_sample) > 0:
        value_array = height_sample["observation_valuetext_analysed"].astype(float)

        features[f"{term_prefix}_mean"] = value_array.mean()
        features[f"{term_prefix}_median"] = value_array.median()
        features[f"{term_prefix}_std"] = value_array.std()
        features[f"{term_prefix}_max"] = max(value_array)
        features[f"{term_prefix}_min"] = min(value_array)

    elif negate_biochem:
        base_features = [
            f"{term_prefix}_mean",
            f"{term_prefix}_median",
            f"{term_prefix}_std",
            f"{term_prefix}_max",
            f"{term_prefix}_min",
        ]

        for feature in base_features:
            features[feature] = np.nan

    return features


def get_height_features(
    current_pat_client_id_code,
    target_date_range,
    pat_batch,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
):
    """Retrieves height-related features for a patient within a specified date range.

    Args:
    ----
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[int, int, int, int, int, int]): A tuple
            representing the target date range as (start_year, start_month,
            end_year, end_month, start_day, end_day).
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object containing batch_mode,
            negate_biochem, and other settings. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A single-row DataFrame containing height-related features for the
            specified patient including client_idcode and statistical metrics.

    Raises:
    ------
        ValueError: If config_obj is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None. Please provide a valid configuration object."
        raise ValueError(msg)

    batch_mode = config_obj.batch_mode

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if pat_batch.empty:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if batch_mode:
        current_pat_raw_height = filter_dataframe_by_timestamp(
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
        current_pat_raw_height = search_height_observations(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field="observationdocument_recordeddtm",
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            output_filename=None,
            config_obj=config_obj,
        )

    height_sample = current_pat_raw_height[
        current_pat_raw_height["obscatalogmasteritem_displayname"] == "OBS Height"
    ]
    height_sample = height_sample[
        (height_sample["observation_valuetext_analysed"].astype(float) < 300)
        & (height_sample["observation_valuetext_analysed"].astype(float) > 30)
    ]

    height_stats = calculate_height_features(
        height_sample,
        "height",
        config_obj.negate_biochem,
    )

    height_features = pd.DataFrame(data={"client_idcode": [current_pat_client_id_code]})
    for key, value in height_stats.items():
        height_features[key] = value

    if config_obj.verbosity >= 6:
        display(height_features)

    return height_features
