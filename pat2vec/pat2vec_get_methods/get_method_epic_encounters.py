import logging
import os
from collections.abc import Callable

import pandas as pd
from IPython.display import display
from tqdm import tqdm

from pat2vec.util.elasticsearch_index_config import EPIC_ENCOUNTER_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_epic_encounters(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    patient_durable_keys: str | list[str] | None = None,
    id_field_name: str = "activity_PatientDurableKey",
    time_field: str = "activity_AdmissionDate",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string: str | None = None,
    index_name: str | None = None,
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: object | None = None,
    t: tqdm | None = None,
):
    """Searches for Epic encounter data for patients within a date range.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Callable]): A callable function that performs
            the cohort search with terms and search string. Cannot be None.
        patient_durable_keys (Optional[Union[str, List[str]]]): Patient durable keys (DurableKey) to search for.
            Can be a single string or list of strings. Cannot be None.
        id_field_name (str): Name of the field containing the patient identifier.
            Defaults to "activity_PatientDurableKey".
        time_field (str): Name of the field containing the timestamp for date filtering.
            Defaults to "activity_AdmissionDate".
        fields_override (Optional[List[str]]): Optional list of field names to include in the search
            results. If None, uses EPIC_ENCOUNTER_FIELDS defaults.
        start_year (Union[int, str]): Starting year for date range filtering. Defaults to 1995.
        start_month (Union[int, str]): Starting month for date range filtering. Defaults to 1.
        start_day (Union[int, str]): Starting day for date range filtering. Defaults to 1.
        end_year (Union[int, str]): Ending year for date range filtering. Defaults to None (today).
        end_month (Union[int, str]): Ending month for date range filtering. Defaults to None (today).
        end_day (Union[int, str]): Ending day for date range filtering. Defaults to None (today).
        additional_custom_search_string (Optional[str]): Optional custom search string to append
            to the main search query.
        index_name (str): Name of the Elasticsearch index to search. Defaults to
            "epic_encounters".
        output_filename (Optional[str]): Optional filename to save results as CSV. If provided
            and file exists, will load existing data unless overwrite=True.
            Defaults to None (no caching).
        overwrite (bool): If True, overwrites existing output file. Defaults to False.
        config_obj (Optional[object]): Configuration object with `root_path` and `proj_name`
            attributes for constructing output path. Can be None.
        t (Optional[tqdm]): Optional progress bar instance for updating status during search.
            Defaults to None.

    Returns:
        pd.DataFrame: DataFrame containing the search results matching the
            specified criteria. Columns depend on the fields searched.

    Raises:
        ValueError: If `cohort_searcher_with_terms_and_search` is None.
        ValueError: If `patient_durable_keys` is None.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_epic_encounters",
            fallback="epic_encounters",
        )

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
        logger.debug("Loading existing epic encounters data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if patient_durable_keys is None:
        msg = "patient_durable_keys cannot be None."
        raise ValueError(msg)

    if isinstance(patient_durable_keys, str):
        patient_durable_keys = [patient_durable_keys]

    start_year, start_month, start_day, end_yr, end_mon, end_dy = validate_input_dates(
        int(start_year),
        int(start_month),
        int(start_day),
        int(end_year),
        int(end_month),
        int(end_day),
    )

    search_string = build_search_string(
        time_field=time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
    )

    fields_to_use = EPIC_ENCOUNTER_FIELDS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=patient_durable_keys,
        time_field=time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=id_field_name,
    )


def get_epic_encounters(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
    t=None,
):
    """Retrieves epic_encounters features for a patient within a date range.

    Args:
        current_pat_client_id_code (str): The unique identifier code for the patient
            to retrieve encounter data for.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): The date range tuple specifying the time period to
            search for encounter data.
        pat_batch (pd.DataFrame): DataFrame containing batched patient records. Used in batch
            mode to filter data by timestamp.
        config_obj: Configuration object with attributes like `batch_mode`,
            `verbosity`, and methods like `get_start_end_year_month`. Cannot
            be None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): Optional callable function for
            searching encounter data when not in batch mode. Required when
            batch_mode=False.
        t (Optional[tqdm]): Optional progress bar instance for updating status during processing.
            Defaults to None.

    Returns:
        pd.DataFrame: DataFrame containing extracted features from encounters
            including binary flags for unique encounter types and visit classes
            observed. Always includes 'client_idcode' column.

    Raises:
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    id_field_name = "activity_PatientDurableKey"
    time_field = "activity_AdmissionDate"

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
                time_field,
            )
    else:
        current_pat_raw = search_epic_encounters(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            patient_durable_keys=current_pat_client_id_code,
            id_field_name=id_field_name,
            time_field=time_field,
            output_filename=None,
            config_obj=config_obj,
            t=t,
        )

    if verbosity >= 1:
        logger.info(
            "After epic encounters load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    if not current_pat_raw.empty:
        if id_field_name in current_pat_raw.columns:
            current_pat_raw = current_pat_raw.rename(
                columns={id_field_name: "client_idcode"},
            )

        current_pat_raw["datetime"] = pd.to_datetime(
            current_pat_raw[time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )
    else:
        current_pat_raw["datetime"] = pd.NaT

    feature_dict = {"client_idcode": [current_pat_client_id_code]}

    if current_pat_raw.empty:
        return pd.DataFrame(feature_dict)

    pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    grouped_data = current_pat_raw.groupby("activity_Type")

    for enc_type, _group_df in grouped_data:
        feature_dict[f"epic_enc_type_{enc_type}"] = 1

    grouped_data = current_pat_raw.groupby("activity_VisitClass")

    for visit_class, _group_df in grouped_data:
        feature_dict[f"epic_enc_class_{visit_class}"] = 1

    df_unique_filtered = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered
