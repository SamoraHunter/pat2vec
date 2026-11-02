import logging
import os

import pandas as pd

from pat2vec.util.elasticsearch_index_config import BED_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_bed_data(
    cohort_searcher_with_terms_and_search=None,
    client_id_codes=None,
    client_idcode_name="client_idcode.keyword",
    bed_time_field="observationdocument_recordeddtm",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str = 2025,
    end_month: int | str = 12,
    end_day: int | str = 12,
    search_term="CORE_BedNumber3",
    additional_custom_search_string=None,
    index_name: str = "observations",
    output_filename: str | None = "bed_search_results.csv",
    overwrite: bool = False,
    config_obj: object | None = None,
):
    """Searches for bed data for patients within a date range.

    Uses a cohort searcher to find bed data based on a search term and date range.

    Args:
    ----
        cohort_searcher_with_terms_and_search: The function for
            cohort searching. Defaults to None.
        client_id_codes: The client ID code(s) of
            the patient(s). Defaults to None.
        client_idcode_name (str): The name of the client ID code field in the
            index. Defaults to "client_idcode.keyword".
        bed_time_field (str): The timestamp field for filtering bed data.
            Defaults to 'observationdocument_recordeddtm'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `BED_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to 2025.
        end_month (Union[int, str]): End month for the search. Defaults to 12.
        end_day (Union[int, str]): End day for the search. Defaults to 12.
        search_term (str): The search term for bed data. Defaults to "CORE_BedNumber3".
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to "bed_search_results.csv".
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the raw bed data.

    Raises:
    ------
        ValueError: If `cohort_searcher_with_terms_and_search`, `client_id_codes`,
            or `bed_time_field` is None, or if any date component is None.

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
        logger.debug(f"Loading existing bed data from {output_filename}")
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)
    if bed_time_field is None:
        msg = "bed_time_field cannot be None."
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
        time_field=bed_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=f'obscatalogmasteritem_displayname:("{search_term}")',
    )

    fields_to_use = BED_FIELDS
    if fields_override:
        fields_to_use = fields_override

    results = execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=bed_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )

    if output_filename:
        if os.path.dirname(output_filename):
            os.makedirs(os.path.dirname(output_filename), exist_ok=True)
        logger.debug(f"Saving bed data to {output_filename}")
        results.to_csv(output_filename, index=False)

    return results


def get_bed(
    current_pat_client_id_code,
    target_date_range,
    pat_batch,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
):
    """Retrieves CORE_BedNumber3 features for a patient within a date range.

    This function fetches bed data, either from a pre-loaded batch DataFrame or
    by searching, and then creates one-hot encoded features for each unique
    bed number found.

    Args:
    ----
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple): A tuple representing the target date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing CORE_BedNumber3 features for the
            specified patient. If no data is found, a DataFrame with only the
            'client_idcode' is returned.

    Raises:
    ------
        ValueError: If `config_obj` is None.

    """
    batch_mode = config_obj.batch_mode

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )
    search_term = "CORE_BedNumber3"
    bed_time_field = "observationdocument_recordeddtm"

    if batch_mode and not pat_batch.empty:
        current_pat_raw = filter_dataframe_by_timestamp(
            pat_batch,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            bed_time_field,
        )
    elif cohort_searcher_with_terms_and_search is not None:
        current_pat_raw = search_bed_data(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            client_idcode_name=config_obj.client_idcode_term_name,
            bed_time_field=bed_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            search_term=search_term,
            output_filename=None,
            config_obj=config_obj,
        )
    elif config_obj.storage_backend == "database":
        from pat2vec.util.helper_functions import get_df_from_db

        safe_search_term = "".join(
            e for e in search_term if e.isalnum() or e == "_"
        ).lower()
        table_name_map = {
            "core_bednumber3": "raw_bed",
        }
        table_name = table_name_map.get(safe_search_term, f"raw_obs_{safe_search_term}")
        schema_name = "raw_data"

        try:
            current_pat_raw = get_df_from_db(
                config_obj,
                schema_name,
                table_name,
                patient_ids=[current_pat_client_id_code],
                warn_on_missing=False,
            )
        except Exception as e:
            _logger = None
            import logging

            _logger = logging.getLogger(__name__)
            if _logger:
                _logger.error(
                    f"Failed to fetch bed data from database: {e}. Returning empty DataFrame.",
                )
            current_pat_raw = pd.DataFrame()
    else:
        current_pat_raw = pd.DataFrame()

    features = pd.DataFrame(
        data=[[current_pat_client_id_code]],
        columns=["client_idcode"],
    )

    if len(current_pat_raw) == 0:
        return features

    features_data = current_pat_raw[
        current_pat_raw["obscatalogmasteritem_displayname"] == search_term
    ].copy()

    features_data = features_data.dropna(subset=["observation_valuetext_analysed"])

    if len(features_data) > 0:
        all_bed_terms = list(features_data["observation_valuetext_analysed"].unique())

        for bed_term in all_bed_terms:
            features[f"bed_{bed_term}"] = 1

    return features


def get_bed_features(
    current_pat_client_id_code,
    target_date_range,
    pat_batch,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
):
    """Retrieves BED-related features for a patient within a specified date range.

    This function fetches bed number data, either from a pre-loaded batch or by
    searching, and returns the results as a DataFrame with feature columns.

    Args:
    ----
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[int, int, int, int, int, int]): A tuple
            representing the target date range as (start_year, start_month,
            end_year, end_month, start_day, end_day).
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj (Optional[object]): Configuration object. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.

    Returns:
    -------
        pd.DataFrame: A single-row DataFrame containing BED-related features for the
            specified patient including client_idcode and bed feature columns.

    Raises:
    ------
        ValueError: If config_obj is None.

    """
    batch_mode = config_obj.batch_mode

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )
    search_term = "CORE_BedNumber3"
    bed_time_field = "observationdocument_recordeddtm"

    if batch_mode and not pat_batch.empty:
        current_pat_raw = filter_dataframe_by_timestamp(
            pat_batch,
            start_year,
            start_month,
            end_year,
            end_month,
            start_day,
            end_day,
            bed_time_field,
        )
    elif cohort_searcher_with_terms_and_search is not None:
        current_pat_raw = search_bed_data(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            client_idcode_name=config_obj.client_idcode_term_name,
            bed_time_field=bed_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            search_term=search_term,
            output_filename=None,
            config_obj=config_obj,
        )
    elif config_obj.storage_backend == "database":
        from pat2vec.util.helper_functions import get_df_from_db

        safe_search_term = "".join(
            e for e in search_term if e.isalnum() or e == "_"
        ).lower()
        table_name_map = {
            "core_bednumber3": "raw_bed",
        }
        table_name = table_name_map.get(safe_search_term, f"raw_obs_{safe_search_term}")
        schema_name = "raw_data"

        try:
            current_pat_raw = get_df_from_db(
                config_obj,
                schema_name,
                table_name,
                patient_ids=[current_pat_client_id_code],
                warn_on_missing=False,
            )
        except Exception as e:
            _logger = None
            import logging

            _logger = logging.getLogger(__name__)
            if _logger:
                _logger.error(
                    f"Failed to fetch bed data from database: {e}. Returning empty DataFrame.",
                )
            current_pat_raw = pd.DataFrame()
    else:
        current_pat_raw = pd.DataFrame()

    features = pd.DataFrame(
        data=[[current_pat_client_id_code]],
        columns=["client_idcode"],
    )

    if len(current_pat_raw) == 0:
        return features

    features_data = current_pat_raw[
        current_pat_raw["obscatalogmasteritem_displayname"] == search_term
    ]

    if len(features_data) > 0:
        all_bed_terms = list(features_data["observation_valuetext_analysed"].unique())

        for bed_term in all_bed_terms:
            features[f"bed_{bed_term}"] = 1

    return features
