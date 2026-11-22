import logging
import os

import numpy as np
import pandas as pd
from tqdm import tqdm

from pat2vec.pat2vec_get_methods.get_method_epic_lab_results import (
    search_epic_lab_results,
)
from pat2vec.util.elasticsearch_index_config import ASCRIBE_TRANSGLOG_FIELDS
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_ascribe_translog(
    cohort_searcher_with_terms_and_search=None,
    nhs_numbers=None,
    casenumber=None,
    time_field="logdatetime",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string=None,
    index_name: str = "ascribe_translog",
    term_name: str | None = None,
    output_filename: str | None = "ascribe_translog_results.csv",
    overwrite: bool = False,
    config_obj: object | None = None,
    t: tqdm | None = None,
):
    """Searches for ascribe translog data within a date range.

    This function queries an Elasticsearch index for clinical transcription logs
    associated with specific patient identifiers (nhsnumber by default, or casenumber)
    within a specified time range. Results can be saved to CSV or loaded from existing
    files if not overwritten.

    Args:
    ----
        cohort_searcher_with_terms_and_search: A callable search function that takes
            index_name, fields_list, term_name, entered_list, and search_string as
            arguments. Required for fetching data.
        nhs_numbers: NHS number(s) to search for. Can be a single string or a list.
            Will use 'nhsnumber' field in Elasticsearch. This is the default method.
            Defaults to None.
        casenumber: Hospital casenumber(s) (client_idcode/hospital numbers) to search
            for. Can be a single string or a list. Will use 'casenumber' field in
            Elasticsearch. Optional fallback when nhsnumber is not available.
            Defaults to None.
        time_field: Name of the timestamp field to filter on. Defaults to "logdatetime".
        fields_override: Optional list of specific fields to retrieve. If None, uses
            default ASCRIBE_TRANSGLOG_FIELDS.
        start_year: Start year for the date range filter. Defaults to 1995.
        start_month: Start month for the date range filter (1-12). Defaults to 1.
        start_day: Start day for the date range filter (1-31). Defaults to 1.
        end_year: End year for the date range filter. Defaults to None (today).
        end_month: End month for the rate filter (1-12). Defaults to None (today).
        end_day: End day for the date range filter (1-31). Defaults to None (today).
        additional_custom_search_string: Optional additional search query string to
            append to the main search. Defaults to None.
        index_name: Name of the Elasticsearch index to search. Defaults to
            "ascribe_translog".
        term_name: The field name for filtering. If not provided, defaults to
            "nhsnumber" if nhs_numbers is provided, otherwise "casenumber".
            Defaults to None.
        output_filename: Path where results should be saved as CSV. If None, results
            are not saved to file. Defaults to "ascribe_translog_results.csv".
        overwrite: If True, overwrites existing output files. If False and the file
            exists, loads data from the file instead of searching. Defaults to False.
        config_obj: Optional configuration object with root_path and proj_name attributes
            for constructing file paths. Defaults to None.
        t: Optional tqdm progress bar instance for updating progress during search.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing the search results with columns for
            casenumber/nhsnumber (depending on search field), logdatetime, and other
            translog fields.

    Raises:
    ------
        ValueError: If cohort_searcher_with_terms_and_search is None or if neither
            nhs_numbers nor casenumber is provided.
        AttributeError: If config_obj is missing required attributes.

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
        logger.debug("Loading existing data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)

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

    entered_list = None
    actual_term_name = term_name or "nhsnumber"

    if nhs_numbers is not None:
        entered_list = nhs_numbers if isinstance(nhs_numbers, list) else [nhs_numbers]
        actual_term_name = "nhsnumber"
    elif casenumber is not None:
        entered_list = casenumber if isinstance(casenumber, list) else [casenumber]
        actual_term_name = "casenumber"
    else:
        msg = "Either nhs_numbers or casenumber must be provided."
        raise ValueError(msg)

    logger.info(
        "Ascribe translog search query: index=%s, term=%s, entered_list=%s, search_string=%s",
        index_name,
        actual_term_name,
        entered_list[:3] if len(entered_list) > 3 else entered_list,
        search_string,
    )

    fields_to_use = ASCRIBE_TRANSGLOG_FIELDS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=(
            entered_list if isinstance(entered_list, list) else [entered_list]
        ),
        time_field=time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
        id_field_name=actual_term_name,
    )


def get_ascribe_translog(
    current_pat_client_id_code,
    target_date_range,
    pat_batch,
    config_obj=None,
    cohort_searcher_with_terms_and_search=None,
    t=None,
):
    """Retrieves ascribe_translog features for a patient.

    This function processes clinical transcription logs for a specific patient
    within a given date range. It supports batch mode processing (using pre-filtered
    batches) or real-time search mode. By default, uses nhsnumber to search the
    Elasticsearch index.

    Args:
    ----
        current_pat_client_id_code: The unique identifier for the patient whose
            translog data is being retrieved. This should be the NHS number by default.
        target_date_range: A tuple representing the date range to filter logs by.
        pat_batch: A DataFrame containing pre-filtered translog data for a batch
            of patients. Used in batch mode processing.
        config_obj: Configuration object with attributes like batch_mode, verbosity,
            and methods for date handling. Required for determining processing mode.
        cohort_searcher_with_terms_and_search: Optional callable search function used
            when not in batch mode to query Elasticsearch directly using nhsnumber.
        t: Optional progress bar instance for updating status during processing.
            Defaults to None.

    Returns:
    -------
        pd.DataFrame: A DataFrame containing extracted features from translog data.
            Includes a 'client_idcode' column and one-hot encoded columns for each
            unique value found in description, kind, ward, consultant, specialty,
            and transtype fields.

    Raises:
    ------
        ValueError: If config_obj is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    start_time = getattr(config_obj, "start_time", None)
    time_field_es = "logdatetime"

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.BATCH_FETCH,
        description="Fetching Ascribe translog data",
        t=t,
        config_obj=config_obj,
        skip_if_disabled=["ascribe_translog"],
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
                time_field_es,
            ).copy()
    else:
        current_pat_raw = search_ascribe_translog(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            nhs_numbers=current_pat_client_id_code,
            time_field=time_field_es,
            output_filename=None,
            config_obj=config_obj,
            t=t,
        )

    if verbosity >= 1:
        logger.info(
            "After ascribe translog load: %d rows for %s",
            len(current_pat_raw),
            current_pat_client_id_code,
        )

    required_columns = {
        "nhsnumber": np.nan,
        "casenumber": np.nan,
        time_field_es: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_raw.columns:
            current_pat_raw[col] = fill

    main_options = getattr(config_obj, "main_options", None) or {}
    if main_options.get("epic_lab_results", False):
        if verbosity >= 1:
            logger.info("Fetching Epic Lab Results for ascribe translog.")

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
                    "document_CollectedDate": time_field_es,
                    "id": "translog_guid",
                },
            )

            for col in [
                "description",
                "kind",
                "ward",
                "consultant",
                "specialty",
                "transtype",
                "storesdescription",
                "directioncode",
                "pack_quantity",
            ]:
                if col not in epic_lab_data.columns:
                    epic_lab_data[col] = np.nan

            if current_pat_raw.empty:
                current_pat_raw = epic_lab_data.copy()
            else:
                current_pat_raw = pd.concat(
                    [current_pat_raw, epic_lab_data],
                    ignore_index=True,
                )

    for old_col, new_col in [
        ("nhsnumber", "client_idcode"),
        ("casenumber", "client_idcode"),
    ]:
        if old_col in current_pat_raw.columns:
            current_pat_raw = current_pat_raw.rename(
                columns={old_col: new_col},
            )
            break

    if not current_pat_raw.empty and time_field_es in current_pat_raw.columns:
        current_pat_raw["datetime"] = pd.to_datetime(
            current_pat_raw[time_field_es],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    feature_columns = [
        "description",
        "kind",
        "ward",
        "consultant",
        "specialty",
        "transtype",
        "storesdescription",
        "directioncode",
        "pack_quantity",
    ]

    has_any_data = False
    for col in feature_columns:
        if col in current_pat_raw.columns and not current_pat_raw[col].dropna().empty:
            has_any_data = True
            break

    if not has_any_data:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    for col in feature_columns:
        if col not in current_pat_raw.columns:
            continue

        unique_values = current_pat_raw[col].dropna().unique()
        for val in unique_values:
            sanitized_val = "".join(c if c.isalnum() else "_" for c in str(val))
            feature_dict[f"ascribe_translog_{col}_{sanitized_val}"] = 1

    for col in feature_columns:
        if col not in current_pat_raw.columns:
            continue

        grouped = current_pat_raw.groupby(col)
        for group_name, group_df in grouped:
            sanitized_val = "".join(c if c.isalnum() else "_" for c in str(group_name))
            count_key = f"ascribe_translog_{col}_{sanitized_val}_count"
            feature_dict[count_key] = [len(group_df)]

    df_features = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(df_features)
        except ImportError:
            pass

    return df_features
