import logging
import os
from collections.abc import Callable

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_lab_results import (
    search_epic_lab_results,
)
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.methods_annotation import calculate_pretty_name_count_features
from pat2vec.util.methods_get import ProgressBarPhase, update_pbar
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.post_processing_annotations import EMPTY_ANNOT_COLS
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)


def search_epic_orders_annotations_data(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    epic_time_field: str = "updatetime",
    fields_override: list[str] | None = None,
    start_year: int | str = 1995,
    start_month: int | str = 1,
    start_day: int | str = 1,
    end_year: int | str | None = None,
    end_month: int | str | None = None,
    end_day: int | str | None = None,
    additional_custom_search_string: str | None = None,
    index_name: str = "epic_orders_annotations",
    output_filename: str | None = None,
    overwrite: bool = False,
    config_obj: object | None = None,
) -> pd.DataFrame:
    """Searches for Epic order annotations data for patients within a date range.

    Uses a cohort searcher to find epic orders annotations data and stores it for
    later processing.

    Args:
        cohort_searcher_with_terms_and_search (Optional[Callable]): The function for
            cohort searching. Defaults to None.
        client_id_codes (Optional[Union[str, List[str]]]): The client ID code(s) of
            the patient(s). Defaults to None.
        epic_time_field (str): The timestamp field for filtering Epic data.
            Defaults to 'updatetime'.
        fields_override (Optional[List[str]]): A list of fields to override the
            default `EMPTY_ANNOT_COLS`. Defaults to None.
        start_year (Union[int, str]): Start year for the search. Defaults to 1995.
        start_month (Union[int, str]): Start month for the search. Defaults to 1.
        start_day (Union[int, str]): Start day for the search. Defaults to 1.
        end_year (Union[int, str]): End year for the search. Defaults to None (today).
        end_month (Union[int, str]): End month for the search. Defaults to None (today).
        end_day (Union[int, str]): End day for the search. Defaults to None (today).
        additional_custom_search_string (Optional[str]): An additional string to
            append to the search query. Defaults to None.
        index_name (str): The name of the Elasticsearch index to search.
            Defaults to "epic_orders_annotations".
        output_filename (Optional[str]): The filename or path to a CSV file to
            load from or save to. Defaults to None (no caching).
        overwrite (bool): If True, perform the search even if `output_filename`
            exists. Defaults to False.
        config_obj (Optional[object]): Configuration object containing root_path.
            Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the raw Epic order annotations data.

    Raises:
        ValueError: If `cohort_searcher_with_terms_and_search` or `client_id_codes`
            is None.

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
        logger.debug(
            "Loading existing Epic orders annotations data from %s",
            output_filename,
        )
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
        time_field=epic_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_yr,
        end_month=end_mon,
        end_day=end_dy,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term=None,
    )

    fields_to_use = EMPTY_ANNOT_COLS
    if fields_override:
        fields_to_use = fields_override

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=epic_time_field,
        fields_list=fields_to_use,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def get_current_pat_epic_orders_annotations(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    epic_orders_annotations: pd.DataFrame | None = None,
    config_obj: object | None = None,
    t: object | None = None,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    cat: object | None = None,
    pat_batch: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Retrieves and processes Epic order annotations for a patient.

    This function filters a batch of pre-existing Epic Order annotations
    for a specific patient within a given date range. It then calculates
    count-based features from the 'pretty_name' of the annotations.
    If Epic integration is enabled, it also fetches Epic Lab Results data.

    Args:
        current_pat_client_id_code (str): The unique identifier for the patient.
        target_date_range (Tuple[Tuple[int, int], Tuple[int, int]]): A tuple containing
            ((start_year, start_month), (end_year, end_month)) for filtering annotations.
        epic_orders_annotations (Optional[pd.DataFrame]): DataFrame containing
            Epic Order annotations for a batch of patients. Can be None if no
            batch data is available.
        config_obj (Optional[object]): Configuration object with settings such as
            `batch_mode`, `verbosity`, `start_time`, and `main_options`. Required for
            determining processing behavior.
        t (Optional[object]): A progress bar object for updating status during
            processing. Defaults to None.
        cohort_searcher_with_terms_and_search (Optional[Callable]): Optional callable
            search function for direct database queries. Used when Epic integration
            is enabled. Defaults to None.
        cat (Optional[object]): Optional MedCAT object for annotation processing.
            Currently unused but included for API consistency. Defaults to None.

    Returns:
        pd.DataFrame: A DataFrame containing the calculated annotation features for
            the specified patient. Includes 'client_idcode' column and count-based
            features derived from 'pretty_name' values (e.g., epic_orders_pretty_name_X).

    Raises:
        ValueError: If `config_obj` is None or missing required attributes.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    start_time = getattr(config_obj, "start_time", None)
    verbosity = getattr(config_obj, "verbosity", 0)
    epic_time_field = getattr(
        config_obj,
        "epic_orders_annotations_time_field",
        "updatetime",
    )

    if batch_mode and pat_batch is not None:
        epic_orders_annotations = pat_batch

    update_pbar(
        current_pat_client_id_code=current_pat_client_id_code,
        start_time=start_time,
        phase=ProgressBarPhase.ANNOTATING_DOCS,
        description="annotations_epic_orders",
        t=t,
        config_obj=config_obj,
        n_docs_to_annotate=None,
        skip_if_disabled=["epic_orders_annotations"],
    )

    start_year, start_month, end_year, end_month, start_day, end_day = (
        get_start_end_year_month(target_date_range, config_obj=config_obj)
    )

    main_options = getattr(config_obj, "main_options", None) or {}

    if batch_mode:
        # Guard against empty pat_batch with no columns before filtering
        if epic_orders_annotations is None or (
            epic_orders_annotations.empty and len(epic_orders_annotations.columns) == 0
        ):
            current_pat_epic_orders_annotations = pd.DataFrame()
        else:
            time_column = _find_time_column(epic_orders_annotations, epic_time_field)
            if time_column is None:
                current_pat_epic_orders_annotations = pd.DataFrame()
            else:
                current_pat_epic_orders_annotations = filter_dataframe_by_timestamp(
                    epic_orders_annotations,
                    start_year,
                    start_month,
                    end_year,
                    end_month,
                    start_day,
                    end_day,
                    time_column,
                    dropna=True,
                ).copy()
    else:
        current_pat_epic_orders_annotations = search_epic_orders_annotations_data(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            epic_time_field=epic_time_field,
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
            "After Epic orders annotations load: %d rows for %s",
            len(current_pat_epic_orders_annotations),
            current_pat_client_id_code,
        )

    # Add required columns as scalars to maintain empty frame or existing column count
    required_columns = {
        "pretty_name": np.nan,
        "_id": np.nan,
        epic_time_field: pd.NaT,
    }
    for col, fill in required_columns.items():
        if col not in current_pat_epic_orders_annotations.columns:
            current_pat_epic_orders_annotations[col] = fill

    # --- Integrate Epic Lab Results if enabled ---
    if main_options.get("epic_lab_results", False):
        if verbosity >= 1:
            logger.info("Fetching Epic Lab Results for epic orders annotations.")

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
                    "document_CollectedDate": epic_time_field,
                    "document_Name": "pretty_name",
                    "document_Fields.valueText": "value_text",
                    "id": "_id",
                },
            )

            if "epic_orders_annotations_time_field" not in epic_lab_data.columns:
                epic_lab_data["epic_orders_annotations_time_field"] = np.nan

            for col in ["clientvisit_serviceguid", "updatetime"]:
                if col not in epic_lab_data.columns:
                    epic_lab_data[col] = np.nan

            epic_lab_data[epic_time_field] = pd.to_datetime(
                epic_lab_data[epic_time_field],
                errors="coerce",
                utc=True,
                format="mixed",
            )

            # Concatenate Epic lab data with existing epic orders annotations data
            if current_pat_epic_orders_annotations.empty:
                current_pat_epic_orders_annotations = epic_lab_data.copy()
            else:
                current_pat_epic_orders_annotations = pd.concat(
                    [current_pat_epic_orders_annotations, epic_lab_data],
                    ignore_index=True,
                )

    # Coerce numeric values once after merge
    if "value_text" in current_pat_epic_orders_annotations.columns:
        current_pat_epic_orders_annotations["value_text"] = pd.to_numeric(
            current_pat_epic_orders_annotations["value_text"],
            errors="coerce",
        )

    # Ensure 'datetime' column is always a proper datetime object
    if epic_time_field in current_pat_epic_orders_annotations.columns:
        current_pat_epic_orders_annotations["datetime"] = pd.to_datetime(
            current_pat_epic_orders_annotations[epic_time_field],
            errors="coerce",
            utc=True,
            format="mixed",
        )

    pretty_name_list = list(
        current_pat_epic_orders_annotations["pretty_name"].dropna().unique(),
    )

    if not pretty_name_list:
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    # Use window end as reference date for reproducible features
    pd.Timestamp(
        year=int(end_year),
        month=int(end_month),
        day=int(end_day),
        tz="UTC",
    )

    # Group by pretty_name to get unique names for expected_names
    current_pat_epic_orders_annotations.groupby("pretty_name")

    # Get all unique pretty names from the full data (before filtering) for expected_names
    full_pretty_names = None
    if (
        epic_orders_annotations is not None
        and not epic_orders_annotations.empty
        and "pretty_name" in epic_orders_annotations.columns
    ):
        full_pretty_names = epic_orders_annotations["pretty_name"].dropna().unique()

    # Calculate features using calculate_pretty_name_count_features for consistent naming
    if not current_pat_epic_orders_annotations.empty:
        return calculate_pretty_name_count_features(
            current_pat_epic_orders_annotations,
            suffix="epic_orders",
            patient_id=current_pat_client_id_code,
            expected_names=full_pretty_names,
        )

    # If no annotations but we have expected names, create a DataFrame with zeros
    if full_pretty_names is not None:
        counts = pd.Series([0] * len(full_pretty_names), index=full_pretty_names)
        result_vector = counts.to_frame().T
        result_vector.columns = [
            f"pretty_name_count_epic_orders_{col}" for col in result_vector.columns
        ]
        result_vector = result_vector.reset_index(drop=True)
        result_vector = result_vector.astype(float)
        result_vector.insert(0, "client_idcode", current_pat_client_id_code)
        return result_vector

    # No pretty names at all - return just client_idcode
    return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})


def _find_time_column(df: pd.DataFrame, default_col: str) -> str | None:
    """Find the appropriate time column in a DataFrame.

    Args:
        df: The DataFrame to search.
        default_col: The default column name to look for first.

    Returns:
        The name of the found time column, or None if no suitable column exists.

    """
    alternative_columns = [
        "updatetime",
        "basicobs_entered",
        "observationdocument_recordeddtm",
        "document_CreatedWhen",
        "document_UpdatedWhen",
        default_col,
    ]

    for col in alternative_columns:
        if col in df.columns:
            return col

    return None


get_epic_orders_annotations = get_current_pat_epic_orders_annotations
