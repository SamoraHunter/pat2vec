import logging
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_config import EPIC_PATIENTS_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_epic_patients(
    cohort_searcher_with_terms_and_search: Any | None = None,
    patient_durable_keys: str | list[str] | None = None,
    id_field_name: str = "patient_DurableKey",
    time_field: str = "patient_BirthDate",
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
    """Searches for Epic patient data for patients within a date range.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Any]): A callable function that performs
            the cohort search with terms and search string. Cannot be None.
        patient_durable_keys (Optional[Union[str, List[str]]]): Patient durable keys (DurableKey) to search for.
            Can be a single string or list of strings. Cannot be None.
        id_field_name (str): Name of the field containing the patient identifier.
            Defaults to "patient_DurableKey".
        time_field (str): Name of the field containing the timestamp for date filtering.
            Defaults to "patient_BirthDate".
        fields_override (Optional[List[str]]): Optional list of field names to include in the search
            results. If None, uses EPIC_PATIENTS_FIELDS defaults.
        start_year (Union[int, str]): Starting year for date range filtering. Defaults to 1995.
        start_month (Union[int, str]): Starting month for date range filtering. Defaults to 1.
        start_day (Union[int, str]): Starting day for date range filtering. Defaults to 1.
        end_year (Union[int, str]): Ending year for date range filtering. Defaults to None (today).
        end_month (Union[int, str]): Ending month for date range filtering. Defaults to None (today).
        end_day (Union[int, str]): Ending day for date range filtering. Defaults to None (today).
        additional_custom_search_string (Optional[str]): Optional custom search string to append
            to the main search query.
        index_name (str): Name of the Elasticsearch index to search. Defaults to
            "epic_patients".
        output_filename (Optional[str]): Optional filename to save results as CSV. If provided
            and file exists, will load existing data unless overwrite=True.
            Defaults to None (no caching).
        overwrite (bool): If True, overwrites existing output file. Defaults to False.
        config_obj (Optional[Any]): Configuration object with `root_path` and `proj_name`
            attributes for constructing output path. Can be None.

    Returns:
        pd.DataFrame: DataFrame containing the search results matching the
            specified criteria. Columns depend on the fields searched.

    Raises:
        ValueError: If `cohort_searcher_with_terms_and_search` is None.
        ValueError: If `patient_durable_keys` is None.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_epic_patients",
            fallback="epic_patients",
        )

    if end_year is None and end_month is None and end_day is None:
        now = pd.Timestamp.now(tz="UTC").normalize()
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
        import os

        output_filename = os.path.join(
            config_obj.root_path,
            config_obj.proj_name,
            output_filename,
        )

    if (
        output_filename
        and isinstance(output_filename, str)
        and os.path.exists(output_filename)
        and not overwrite
    ):
        import os

        logger.debug("Loading existing epic patients data from %s", output_filename)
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

    if index_name == resolve_index_name(
        "get_epic_patients",
        fallback="epic_patients",
    ):
        search_string = f"{time_field}:[* TO *]"

    fields_to_use = EPIC_PATIENTS_FIELDS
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


def get_epic_patients(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search: Any | None = None,
) -> pd.DataFrame:
    """Retrieves epic_patients features for a patient within a date range.

    Args:
        current_pat_client_id_code (str): The unique identifier code for the patient
            to retrieve data for.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): The date range tuple specifying the time period to
            search for patient data.
        pat_batch (pd.DataFrame): DataFrame containing batched patient records. Used in batch
            mode to filter data by timestamp.
        config_obj (Optional[Any]): Configuration object with attributes like `batch_mode`,
            `verbosity`, and methods like `get_start_end_year_month`. Cannot be None.
        cohort_searcher_with_terms_and_search (Optional[Any]): Optional callable function for
            searching patient data when not in batch mode. Required when
            batch_mode=False.

    Returns:
        pd.DataFrame: DataFrame containing extracted features from epic patients
            including numerical features (e.g., age) and binary categorical
            features (e.g., gender, ethnicity flags). Always includes
            'client_idcode' column.

    Raises:
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(config_obj, "time_field", "patient_BirthDate")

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
    else:
        current_pat_raw = search_epic_patients(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            patient_durable_keys=current_pat_client_id_code,
            id_field_name="patient_DurableKey",
            time_field=time_field,
            output_filename=None,
            config_obj=config_obj,
        )

    if verbosity >= 1:
        logger.info(
            "After epic patients load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    required_columns = {
        "patient_DurableKey": np.nan,
        time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_raw.columns:
            current_pat_raw[col] = fill

    current_pat_raw["datetime"] = pd.to_datetime(
        current_pat_raw[time_field],
        errors="coerce",
        utc=False,
        format=None,
    )

    if verbosity >= 1:
        logger.info(
            "After epic patients rename: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    if "client_idcode" in current_pat_raw.columns:
        current_pat_raw["client_idcode"] = pd.to_numeric(
            current_pat_raw["client_idcode"],
            errors="coerce",
        )

    if verbosity >= 1:
        logger.info(
            "After epic patients numeric coercion: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    features = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    grouped_data = current_pat_raw.groupby("patient_DurableKey")

    for _durable_key, group_df in grouped_data:
        cleaned_df = group_df.dropna(
            subset=["datetime"],
        ).copy()

        df_len = len(cleaned_df)

        if df_len >= 1:
            if "patient_Age" in cleaned_df.columns:
                numeric_age = pd.to_numeric(cleaned_df["patient_Age"], errors="coerce")
                mean_val = numeric_age.mean()
                min_val = numeric_age.min()
                max_val = numeric_age.max()
                std_val = numeric_age.std() if df_len >= 2 else np.nan

                features["epic_pat_age_mean"] = [mean_val]
                features["epic_pat_age_min"] = [min_val]
                features["epic_pat_age_max"] = [max_val]
                features["epic_pat_age_std"] = [std_val]

            categorical_fields = [
                "patient_Gender",
                "patient_Ethnicity",
                "patient_SmokingStatus",
                "patient_MaritalStatus",
            ]
            for field in categorical_fields:
                if field in cleaned_df.columns:
                    value_series = cleaned_df[field].dropna()
                    if not value_series.empty:
                        unique_values = value_series.unique()
                        for value in unique_values:
                            if pd.notna(value):
                                sanitized_value = "".join(
                                    c if c.isalnum() else "_" for c in str(value)
                                )
                                field_name = field.lower().replace("patient_", "")
                                features[f"epic_pat_{field_name}_{sanitized_value}"] = 1

            boolean_fields = ["patient_IsCancer", "patient_IsFetus"]
            for field in boolean_fields:
                if field in cleaned_df.columns:
                    value_series = cleaned_df[field].dropna()
                    if not value_series.empty and (value_series == 1).any():
                        field_name = field.lower().replace("patient_", "")
                        features[f"epic_pat_{field_name}"] = 1

            if "patient_DateOfDeath" in cleaned_df.columns:
                deceased_values = cleaned_df["patient_DateOfDeath"].dropna()
                if not deceased_values.empty and (pd.notna(deceased_values)).any():
                    features["epic_pat_deceased"] = 1
                else:
                    features["epic_pat_deceased"] = 0

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(features)
        except ImportError:
            pass

    return features
