import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_news_observations(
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
    output_filename: str | None = "news_search_results.csv",
    overwrite: bool = False,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Searches for NEWS/NEWS2 observation data within a date range.

    Args:
        cohort_searcher_with_terms_and_search: The cohort searcher function for
            executing the search query. Cannot be None.
        client_id_codes: Client ID codes (string or list of strings) to search.
            Cannot be None.
        observations_time_field (str): Field name for observation timestamp for
            date range filtering. Defaults to "observationdocument_recordeddtm".
        fields_override (Optional[List[str]]): Custom list of fields to return.
            Uses default observation fields if None.
        start_year (Union[int, str]): Start year for date range. Defaults to 1995.
        start_month (Union[int, str]): Start month for date range. Defaults to 1.
        start_day (Union[int, str]): Start day for date range. Defaults to 1.
        end_year (Union[int, str]): End year for date range. Defaults to None (today).
        end_month (Union[int, str]): End month for date range. Defaults to None (today).
        end_day (Union[int, str]): End day for date range. Defaults to None (today).
        additional_custom_search_string: Additional custom search string to append
            to the query.
        index_name (str): Elasticsearch index name to search. Defaults to
            "observations".
        output_filename (Optional[str]): Path to save results as CSV. Set to None
            to skip saving. Defaults to "news_search_results.csv".
        overwrite (bool): If True, re-run search even if output file exists.
            Defaults to False.
        config_obj (Optional[object]): Configuration object with root_path and
            proj_name attributes for path construction. Defaults to None.

    Returns:
        pd.DataFrame: DataFrame containing the searched NEWS observation records.

    Raises:
        ValueError: If cohort_searcher_with_terms_and_search or client_id_codes is
            None, or if end_year, end_month, and end_day are partially provided.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_news",
            fallback="observations",
        )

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
        logger.debug("Loading existing news data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)

    start_yr, start_mon, start_dy, end_yr, end_mon, end_dy = validate_input_dates(
        int(start_year),
        int(start_month),
        int(start_day),
        int(end_year),
        int(end_month),
        int(end_day),
    )

    search_string = build_search_string(
        time_field=observations_time_field,
        start_year=start_yr,
        start_month=start_mon,
        start_day=start_dy,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term="NEWS*",
    )

    fields_to_use = [
        "observation_guid",
        "client_idcode",
        "obscatalogmasteritem_displayname",
        "observation_valuetext_analysed",
        "observationdocument_recordeddtm",
        "clientvisit_visitidcode",
    ]
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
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
        id_field_name=(
            getattr(config_obj, "client_idcode_term_name", None) if config_obj else None
        ),
    )


def get_news(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    fields_override: list[str] | None = None,
) -> pd.DataFrame:
    """Retrieves NEWS/NEWS2 features for a patient within a date range.

    This function fetches NEWS (National Early Warning Score) observation data,
    either from a pre-loaded batch or by searching. It then calculates summary
    statistics (mean, median, std, etc.) for each component of the NEWS score.
    Feature columns include: news_score, news_systolic_bp, news_diastolic_bp,
    news_respiration_rate, news_heart_rate, news_oxygen_saturation, news_temperature,
    news_avpu, and more.

    Args:
        current_pat_client_id_code (str): The client ID code of the patient to
            retrieve NEWS features for.
        target_date_range (Tuple): Date range tuple specifying the time period
            to search. Expected format is ((start_year, start_month), (end_year, end_month)).
        pat_batch (pd.DataFrame): Patient batch DataFrame containing observation
            records for batch mode processing.
        config_obj (Optional[object]): Configuration object with settings like
            `batch_mode`, `negate_biochem`, and `verbosity`. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): The cohort
            searcher function used when batch_mode is False. Cannot be None in
            non-batch mode. Defaults to None.
        fields_override (Optional[List[str]]): A list of field names to override
            the default observation search fields. Defaults to None.

    Returns:
        pd.DataFrame: DataFrame containing calculated NEWS feature statistics for
            each patient, with columns like news_score_mean, news_systolic_bp_std,
            etc., plus client_idcode identifier column.

    Raises:
        ValueError: If config_obj is None when required.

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
        description="Fetching news data",
        t=None,
        config_obj=config_obj,
        skip_if_disabled=["news"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_raw_news = pd.DataFrame()
        else:
            current_pat_raw_news = filter_dataframe_by_timestamp(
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
        current_pat_raw_news = search_news_observations(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            observations_time_field=observations_time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            fields_override=fields_override,
            output_filename=None,
            config_obj=config_obj,
        )

    if verbosity >= 1:
        logger.info(
            "After news load: %d rows for %s",
            len(current_pat_raw_news),
            current_pat_client_id_code,
        )

    required_columns = {
        "obscatalogmasteritem_displayname": np.nan,
        "observation_valuetext_analysed": np.nan,
        observations_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_raw_news.columns:
            current_pat_raw_news[col] = fill

    if "observation_valuetext_analysed" in current_pat_raw_news.columns:
        current_pat_raw_news["observation_valuetext_analysed"] = pd.to_numeric(
            current_pat_raw_news["observation_valuetext_analysed"],
            errors="coerce",
        )

    if observations_time_field in current_pat_raw_news.columns:
        current_pat_raw_news["datetime"] = pd.to_datetime(
            current_pat_raw_news[observations_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    display_name_list = list(
        current_pat_raw_news["obscatalogmasteritem_displayname"].dropna().unique(),
    )

    if not display_name_list:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    reference_date = pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    grouped_data = current_pat_raw_news.groupby("obscatalogmasteritem_displayname")

    feature_map = {
        "NEWS2_Score": "news_score",
        "NEWS_Systolic_BP": "news_systolic_bp",
        "NEWS_Diastolic_BP": "news_diastolic_bp",
        "NEWS_Respiration_Rate": "news_respiration_rate",
        "NEWS_Heart_Rate": "news_heart_rate",
        "NEWS_Oxygen_Saturation": "news_oxygen_saturation",
        "NEWS Temperature": "news_temperature",
        "NEWS_AVPU": "news_avpu",
        "NEWS_Supplemental_Oxygen": "news_supplemental_oxygen",
        "NEWS2_Sp02_Target": "news_sp02_target",
        "NEWS2_Sp02_Scale": "news_sp02_scale",
        "NEWS_Pulse_Type": "news_pulse_type",
        "NEWS_Pain_Score": "news_pain_score",
        "NEWS Oxygen Litres": "news_oxygen_litres",
        "NEWS Oxygen Delivery": "news_oxygen_delivery",
    }

    for display_name, group_df in grouped_data:
        feature_name = feature_map.get(display_name)
        if feature_name is None:
            continue

        cleaned_df = group_df.dropna(
            subset=["observation_valuetext_analysed", "datetime"],
        ).copy()

        df_len = len(cleaned_df)
        oldest_date_object: pd.Timestamp | None = None
        delta_between_first_last = 0

        if df_len >= 1:
            value_series = cleaned_df["observation_valuetext_analysed"]

            mean_val = value_series.mean()
            min_val = value_series.min()
            max_val = value_series.max()
            std_val = value_series.std() if df_len >= 2 else np.nan

            feature_dict[f"{feature_name}_mean"] = [mean_val]
            feature_dict[f"{feature_name}_median"] = [value_series.median()]
            feature_dict[f"{feature_name}_max"] = [max_val]
            feature_dict[f"{feature_name}_min"] = [min_val]
            feature_dict[f"{feature_name}_n"] = [df_len]

            sorted_df = cleaned_df.sort_values(by="datetime", kind="stable")
            most_recent = sorted_df.iloc[-1]["observation_valuetext_analysed"]
            earliest = sorted_df.iloc[0]["observation_valuetext_analysed"]

            feature_dict[f"{feature_name}_most-recent"] = [most_recent]
            feature_dict[f"{feature_name}_earliest-test"] = [earliest]

            latest_date_object = sorted_df.iloc[-1]["datetime"]
            delta_days_since_last = max(0, (reference_date - latest_date_object).days)
            feature_dict[f"{feature_name}_days-since-last-test"] = [
                delta_days_since_last,
            ]

            if df_len >= 2:
                oldest_date_object = sorted_df.iloc[0]["datetime"]
                delta_between_first_last = (
                    latest_date_object - oldest_date_object
                ).days

        if df_len >= 2 and oldest_date_object is not None:
            feature_dict[f"{feature_name}_std"] = [std_val]
            feature_dict[f"{feature_name}_days-between-first-last"] = [
                delta_between_first_last,
            ]

            col_name_low = mean_val - (std_val * 3)
            col_name_high = mean_val + (std_val * 3)

            feature_dict[f"{feature_name}_contains-extreme-low"] = [
                int(min_val < col_name_low),
            ]
            feature_dict[f"{feature_name}_contains-extreme-high"] = [
                int(max_val > col_name_high),
            ]

    news_features_df = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(news_features_df)
        except ImportError:
            pass

    return news_features_df


def compute_feature_stats(
    data: pd.DataFrame,
    column: str,
    feature_name: str,
    config_obj: Any,
) -> dict[str, Any]:
    """Computes summary statistics for a feature column in the NEWS dataset.

    Args:
        data (pd.DataFrame): Subset of patient data for the feature.
        column (str): Column to compute stats from (e.g.,
            'observation_valuetext_analysed').
        feature_name (str): Base name for the output feature columns.
        config_obj (object): Configuration object with `negate_biochem` attribute.

    Returns:
        Dict: A dictionary of calculated feature statistics (mean, median, std,
            max, min, n).

    """
    stats: dict[str, Any] = {}
    if len(data) > 0:
        values = pd.to_numeric(data[column], errors="coerce").dropna()
        if len(values) > 0:
            stats[f"{feature_name}_mean"] = values.mean()
            stats[f"{feature_name}_median"] = values.median()
            stats[f"{feature_name}_std"] = values.std() if len(values) >= 2 else np.nan
            stats[f"{feature_name}_max"] = values.max()
            stats[f"{feature_name}_min"] = values.min()

    elif getattr(config_obj, "negate_biochem", False):
        stats[f"{feature_name}_mean"] = np.nan
        stats[f"{feature_name}_median"] = np.nan
        stats[f"{feature_name}_std"] = np.nan
        stats[f"{feature_name}_max"] = np.nan
        stats[f"{feature_name}_min"] = np.nan

    return stats


def get_news_features(
    current_pat_client_id_code: str,
    target_date_range: tuple[int, int, int, int, int, int],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
) -> pd.DataFrame:
    """Retrieves NEWS-related features for a patient within a date range.

    This is a convenience wrapper function that calls get_news
    with the appropriate parameter conversion.

    Args:
        current_pat_client_id_code (str): The client ID code of the patient.
        target_date_range (Tuple[int, int, int, int, int, int]): A tuple
            representing the target date range as (start_year, start_month,
            end_year, end_month, start_day, end_day).
        pat_batch (pd.DataFrame): The DataFrame containing patient data for batch mode.
        config_obj: Configuration object. Defaults to None.
        cohort_searcher_with_terms_and_search: The function for
            cohort searching. Defaults to None.

    Returns:
        pd.DataFrame: A single-row DataFrame containing NEWS-related features.

    """
    return get_news(
        current_pat_client_id_code=current_pat_client_id_code,
        target_date_range=(
            (target_date_range[0], target_date_range[1]),
            (target_date_range[2], target_date_range[3]),
        ),
        pat_batch=pat_batch,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        config_obj=config_obj,
    )
