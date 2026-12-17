import logging
import os
from typing import Any

import numpy as np
import pandas as pd
from tqdm import tqdm

from pat2vec.util.elasticsearch_index_config import EPIC_LAB_RESULTS_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_epic_lab_results(
    cohort_searcher_with_terms_and_search=None,
    patient_durable_keys=None,
    id_field_name="document_PatientDurableKey",
    time_field="document_CollectedDate",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string=None,
    index_name: str | None = None,
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: object | None = None,
    t: tqdm | None = None,
):
    """Searches for Epic lab results data for patients within a date range.

    Args:
        cohort_searcher_with_terms_and_search: A callable function that performs
            the cohort search with terms and search string. Cannot be None.
        patient_durable_keys: Patient durable keys (DurableKey) to search for.
            Can be a single string or list of strings. Cannot be None.
        id_field_name: Name of the field containing the patient identifier.
            Defaults to "document_PatientDurableKey".
        time_field: Name of the field containing the timestamp for date filtering.
            Defaults to "document_CollectedDate".
        fields_override: Optional list of field names to include in the search
            results. If None, uses EPIC_LAB_RESULTS_FIELDS defaults.
        start_year: Starting year for date range filtering. Defaults to 1995.
        start_month: Starting month for date range filtering. Defaults to 1.
        start_day: Starting day for date range filtering. Defaults to 1.
        end_year: Ending year for date range filtering. Defaults to None (today).
        end_month: Ending month for date range filtering. Defaults to None (today).
        end_day: Ending day for date range filtering. Defaults to None (today).
        additional_custom_search_string: Optional custom search string to append
            to the main search query.
        index_name: Name of the Elasticsearch index to search. Defaults to
            "epic_lab_results".
        output_filename: Optional filename to save results as CSV. If provided
            and file exists, will load existing data unless overwrite=True.
            Defaults to None (no caching).
        overwrite: If True, overwrites existing output file. Defaults to False.
        config_obj: Configuration object with `root_path` and `proj_name`
            attributes for constructing output path. Can be None.
        t: Optional tqdm progress bar instance for updating progress during search.
            Defaults to None.

    Returns:
        pd.DataFrame: DataFrame containing the search results matching the
            specified criteria. Columns depend on the fields searched.

    Raises:
        ValueError: If `cohort_searcher_with_terms_and_search` is None.
        ValueError: If `patient_durable_keys` is None.
        ValueError: If end_year, end_month, end_day are partially provided.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_epic_lab_results",
            fallback="epic_lab_results",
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
        logger.debug("Loading existing epic lab results data from %s", output_filename)
        return pd.read_csv(output_filename)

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

    fields_to_use = EPIC_LAB_RESULTS_FIELDS
    if fields_override:
        fields_to_use = fields_override

    results = execute_search(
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

    column_mapping = {
        "document_PatientDurableKey": "client_idcode",
        "document_CollectedDate": "document_CollectedDate",
        "id": "document_guid",
        "document_Name": "document_description",
        "document_Content": "body_analysed",
    }

    for old_col, new_col in column_mapping.items():
        if old_col in results.columns:
            results = results.rename(columns={old_col: new_col})

    return results


def get_epic_lab_results(
    current_pat_client_id_code,
    target_date_range,
    pat_batch,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
    t=None,
):
    """Retrieves epic_lab_results features for a patient within a date range.

    Args:
        current_pat_client_id_code: The unique identifier code for the patient
            to retrieve lab result data for.
        target_date_range: The date range tuple specifying the time period to
            search for lab results.
        pat_batch: DataFrame containing batched patient records. Used in batch
            mode to filter data by timestamp.
        config_obj: Configuration object with attributes like `batch_mode`,
            `verbosity`, and methods like `get_start_end_year_month`. Cannot
            be None.
        cohort_searcher_with_terms_and_search: Optional callable function for
            searching lab results when not in batch mode. Required when
            batch_mode=False.

    Returns:
        pd.DataFrame: DataFrame containing extracted features from lab results
            including binary flags for unique lab names and abnormal levels
            observed. Always includes 'client_idcode' column.

    Raises:
        ValueError: If `config_obj` is None.
        ValueError: If `cohort_searcher_with_terms_and_search` or `patient_durable_keys`
            is None when not in batch mode.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(
        config_obj,
        "epic_lab_results_time_field",
        "document_CollectedDate",
    )

    id_field_name = "document_PatientDurableKey"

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
                time_field,
            ).copy()

            column_mapping = {
                "document_PatientDurableKey": "client_idcode",
                "document_CollectedDate": "document_CollectedDate",
                "id": "document_guid",
                "document_Name": "document_description",
                "document_Content": "body_analysed",
            }
            for old_col, new_col in column_mapping.items():
                if old_col in current_pat_raw.columns:
                    current_pat_raw = current_pat_raw.rename(
                        columns={old_col: new_col},
                    )
    else:
        if cohort_searcher_with_terms_and_search is None:
            msg = "cohort_searcher_with_terms_and_search cannot be None."
            raise ValueError(msg)
        if current_pat_client_id_code is None:
            msg = "current_pat_client_id_code cannot be None."
            raise ValueError(msg)

        current_pat_raw = search_epic_lab_results(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            patient_durable_keys=current_pat_client_id_code,
            id_field_name=id_field_name,
            time_field=time_field,
            start_year=start_year,
            start_month=start_month,
            start_day=start_day,
            end_year=end_year,
            end_month=end_month,
            end_day=end_day,
            output_filename=None,
            config_obj=config_obj,
            t=t,
        )

    if verbosity >= 1:
        logger.info(
            "After epic lab results load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    required_columns = {
        id_field_name: np.nan,
        time_field: pd.NaT,
        "document_AbnormalLevel": np.nan,
        "value_numeric": np.nan,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_raw.columns:
            current_pat_raw[col] = fill

    main_options = getattr(config_obj, "main_options", None) or {}
    if main_options.get("epic_lab_results", False):
        if cohort_searcher_with_terms_and_search is not None:
            if verbosity >= 1:
                logger.info("Fetching Epic Lab Results for epic lab results.")

            epic_lab_data = search_epic_lab_results(
                cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
                patient_durable_keys=current_pat_client_id_code,
                id_field_name="document_PatientDurableKey",
                time_field="document_CollectedDate",
                fields_override=[
                    "document_PatientDurableKey",
                    "document_CollectedDate",
                    "document_Name",
                    "document_Fields.valueText",
                    "id",
                ],
                start_year=start_year,
                start_month=start_month,
                start_day=start_day,
                end_year=end_year,
                end_month=end_month,
                end_day=end_day,
                output_filename=None,
                config_obj=config_obj,
            )

            if not epic_lab_data.empty:
                epic_lab_data = epic_lab_data.rename(
                    columns={
                        "document_PatientDurableKey": "client_idcode",
                        "document_CollectedDate": time_field,
                        "document_Name": "document_description",
                        "document_Fields.valueText": "value_numeric",
                    },
                )

                for col in ["clientvisit_serviceguid", "updatetime"]:
                    if col not in epic_lab_data.columns:
                        epic_lab_data[col] = np.nan

                epic_lab_data["value_numeric"] = pd.to_numeric(
                    epic_lab_data["value_numeric"],
                    errors="coerce",
                )

                if current_pat_raw.empty:
                    current_pat_raw = epic_lab_data.copy()
                else:
                    current_pat_raw = pd.concat(
                        [current_pat_raw, epic_lab_data],
                        ignore_index=True,
                    )

    for col in ["datetime", "document_CollectedDate"]:
        if col in current_pat_raw.columns:
            current_pat_raw["datetime"] = pd.to_datetime(
                current_pat_raw[col],
                errors="coerce",
                utc=True,
            )
            break

    if "value_numeric" in current_pat_raw.columns:
        current_pat_raw["value_numeric"] = pd.to_numeric(
            current_pat_raw["value_numeric"],
            errors="coerce",
        )

    # If value_numeric is still all NaN but document_Fields.valueText exists, extract numeric values
    if (
        "document_Fields.valueText" in current_pat_raw.columns
        and pd.isna(current_pat_raw["value_numeric"]).all()
    ):

        def extract_numeric(val):
            import re

            if pd.isna(val) or not isinstance(val, str):
                return np.nan
            match = re.search(r"([+-]?\d*\.?\d+)", val)
            return float(match.group(1)) if match else np.nan

        current_pat_raw["value_numeric"] = current_pat_raw[
            "document_Fields.valueText"
        ].apply(extract_numeric)

    if "document_description" not in current_pat_raw.columns:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    doc_description_list = list(
        current_pat_raw["document_description"].dropna().unique(),
    )

    if not doc_description_list:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    reference_date = pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    grouped_data = current_pat_raw.groupby("document_description")

    for lab_name, group_df in grouped_data:
        cleaned_df = group_df.dropna(subset=["value_numeric", "datetime"]).copy()

        df_len = len(cleaned_df)

        if df_len >= 1:
            sanitized_name = "".join(c if c.isalnum() else "_" for c in lab_name)
            feature_dict[f"epic_lab_name_{sanitized_name}"] = [1]

            value_series = cleaned_df["value_numeric"]
            mean_val = value_series.mean()
            std_val = value_series.std() if df_len >= 2 else np.nan
            min_val = value_series.min()
            max_val = value_series.max()

            sorted_df = cleaned_df.sort_values(by="datetime", kind="stable")
            latest_date_object = sorted_df.iloc[-1]["datetime"]
            delta_days_since_last = max(0, (reference_date - latest_date_object).days)
            feature_dict[f"epic_lab_name_{sanitized_name}_days_since_last"] = [
                delta_days_since_last,
            ]

        if df_len >= 2:
            oldest_date_object = sorted_df.iloc[0]["datetime"]
            delta_between_first_last = (latest_date_object - oldest_date_object).days

            feature_dict[f"epic_lab_name_{sanitized_name}_mean"] = [mean_val]
            feature_dict[f"epic_lab_name_{sanitized_name}_std"] = [std_val]
            feature_dict[f"epic_lab_name_{sanitized_name}_min"] = [min_val]
            feature_dict[f"epic_lab_name_{sanitized_name}_max"] = [max_val]
            feature_dict[f"epic_lab_name_{sanitized_name}_days_between_first_last"] = [
                delta_between_first_last,
            ]

            col_name_low = mean_val - (std_val * 3)
            col_name_high = mean_val + (std_val * 3)

            feature_dict[f"epic_lab_name_{sanitized_name}_contains_extreme_low"] = [
                int(min_val < col_name_low),
            ]
            feature_dict[f"epic_lab_name_{sanitized_name}_contains_extreme_high"] = [
                int(max_val > col_name_high),
            ]

    abnormal_level_list = list(
        current_pat_raw["document_AbnormalLevel"].dropna().unique(),
    )

    if abnormal_level_list:
        for level_val in abnormal_level_list:
            sanitized_level = "".join(c if c.isalnum() else "_" for c in level_val)
            feature_dict[f"epic_lab_abnormal_{sanitized_level}"] = [1]

    df_features = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_features)
        except ImportError:
            pass

    return df_features
