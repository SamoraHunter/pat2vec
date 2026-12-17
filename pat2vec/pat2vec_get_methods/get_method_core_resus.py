"""
CORE resuscitation status observation extraction methods.

This module provides methods to extract and process CORE_RESUS_STATUS observations from patient
records, counting "For" and "Not for" cardiopulmonary resuscitation designations.

Key Functions:
    - search_core_resus_observations(): Search for CORE_RESUS_STATUS within a date range
    - get_core_resus(): Retrieve resuscitation status features as count flags

Notes:
    - Uses index: observations (CORE_RESUS_FIELDS configuration)
    - Searches specifically for CORE_RESUS_STATUS observation type
    - Default time window starts from 1995, ends at current date if not specified

"""

import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import CORE_RESUS_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_core_resus_observations(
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
    index_name: str | None = None,
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Searches for CORE_RESUS_STATUS observation data within a date range.

    Uses a cohort searcher to find CORE_RESUS_STATUS observation data for
    specified patients.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        observations_time_field (str): The timestamp field for filtering
            observations. Defaults to 'observationdocument_recordeddtm'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `CORE_RESUS_FIELDS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "observations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None (no caching).
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the raw CORE_RESUS_STATUS observation data.

    Raises:
        ValueError: If essential arguments are None.
        AttributeError: If `config_obj` is missing required attributes.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_core_resus",
            fallback="observations",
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
        logger.debug("Loading existing core resus data from %s", output_filename)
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
        search_filter_term="CORE_RESUS_STATUS",
    )

    fields_to_use = CORE_RESUS_FIELDS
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
    )


def calculate_core_resus_features(
    features_data: pd.DataFrame,
    term_prefix: str = "core_resus_status",
    negate_biochem: bool = False,
) -> dict[str, int]:
    """Calculates resuscitation status features from observations.

    Counts the occurrences of "For cardiopulmonary resuscitation" and "Not for
    cardiopulmonary resuscitation" statuses.

    Args:
        features_data (pd.DataFrame): DataFrame containing CORE_RESUS_STATUS observations.
        term_prefix (str): Prefix for feature column names. Defaults to "core_resus_status".
        negate_biochem (bool): If True, returns features with a value of 0 when no
            data is available. Defaults to False.

    Returns:
        Dict[str, int]: A dictionary of calculated features.

    """
    if not isinstance(features_data, pd.DataFrame):
        msg = "features_data must be a DataFrame."
        raise ValueError(msg)

    features: dict[str, int] = {}

    fp_name = f"{term_prefix}_For cardiopulmonary resuscitation"
    nfp_name = f"{term_prefix}_Not for cardiopulmonary resuscitation"

    if len(features_data) > 0:
        filtered_for = features_data[
            features_data["observation_valuetext_analysed"]
            == "For cardiopulmonary resuscitation"
        ]
        filtered_nfp = features_data[
            features_data["observation_valuetext_analysed"]
            == "Not for cardiopulmonary resuscitation"
        ]

        features[fp_name] = len(filtered_for)
        features[nfp_name] = len(filtered_nfp)
    elif negate_biochem:
        features[fp_name] = 0
        features[nfp_name] = 0

    return features


def get_core_resus(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Retrieves CORE_RESUS_STATUS features for a patient within a date range.

    This function fetches CORE_RESUS_STATUS data, either from a pre-loaded
    batch or by searching, and then counts the occurrences of each status type.

    Args:
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): A tuple containing
            ((start_year, start_month), (end_year, end_month)) for the date range.
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        config_obj (Optional[Any]): Configuration object containing batch_mode
            and other settings. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing CORE_RESUS_STATUS features for the
            specified patient.

    Raises:
        ValueError: If `config_obj` is None or missing required attributes.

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
        description="Fetching core resus data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["core_resus"],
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
        current_pat_raw = search_core_resus_observations(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=observations_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            output_filename=None,
            config_obj=config_obj,
        )

    if verbosity >= 1:
        logger.info(
            "After core resus load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    required_columns = {
        "observation_valuetext_analysed": np.nan,
        "obscatalogmasteritem_displayname": np.nan,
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

    obscatalogmasteritem_displayname_list = list(
        current_pat_raw["obscatalogmasteritem_displayname"].dropna().unique(),
    )

    if not obscatalogmasteritem_displayname_list:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    reference_date = pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    grouped_data = current_pat_raw.groupby("obscatalogmasteritem_displayname")

    for col_name, group_df in grouped_data:
        if col_name != "CORE_RESUS_STATUS":
            continue

        cleaned_df = group_df.dropna(
            subset=["observation_valuetext_analysed", "datetime"],
        ).copy()

        df_len = len(cleaned_df)

        if df_len >= 1:
            for status_value, feature_suffix in [
                (
                    "For cardiopulmonary resuscitation",
                    "_For cardiopulmonary resuscitation",
                ),
                (
                    "Not for cardiopulmonary resuscitation",
                    "_Not for cardiopulmonary resuscitation",
                ),
            ]:
                status_count = len(
                    cleaned_df[
                        cleaned_df["observation_valuetext_analysed"] == status_value
                    ],
                )
                feature_dict[col_name.lower() + feature_suffix] = [status_count]

            sorted_df = cleaned_df.sort_values(by="datetime", kind="stable")
            latest_date_object = sorted_df.iloc[-1]["datetime"]
            delta_days_since_last = max(0, (reference_date - latest_date_object).days)
            feature_dict[col_name.lower() + "_days_since_last"] = [
                delta_days_since_last,
            ]

    df_unique_filtered = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_unique_filtered)
        except ImportError:
            pass

    return df_unique_filtered
