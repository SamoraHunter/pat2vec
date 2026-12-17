"""
Diagnostic order extraction methods.

This module provides methods to extract and process diagnostic orders from patient records,
including imaging, procedures, and other diagnostic investigations. Supports both local
and Epic order system integration.

Key Functions:
    - search_diagnostic_orders(): Search for diagnostic orders within a date range
    - get_current_pat_diagnostics(): Retrieve diagnostic order features for a patient

Notes:
    - Uses index: order (Epic orders system) with epic_orders support when enabled
    - Default time window starts from 1995, ends at current date if not specified
    - Epic orders use document_UpdatedWhen which may appear more recent than creation

"""

import logging
import os
from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_get_methods.get_method_epic_orders import search_epic_orders
from pat2vec.util.elasticsearch_index_config import DIAGNOSTICS_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.parse_date import validate_input_dates
from pat2vec.util.shared_search_impl import build_search_string, execute_search

logger = logging.getLogger(__name__)

_NAME_COL = "order_name"
_DEFAULT_TIME_FIELD = "order_createdwhen"
_EPIC_ORDER_CLASS_FILTER = (
    '(document_OrderClass:("Imaging" OR "Procedure" OR "Diagnostic"))'
)


def search_diagnostic_orders(
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    client_id_codes: str | list[str] | None = None,
    diagnostic_time_field: str = _DEFAULT_TIME_FIELD,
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
    config_obj: Any = None,
) -> pd.DataFrame:
    """Searches for diagnostic order data for patients within a date range.

    Args:
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        client_id_codes: One client ID code or a list of them.
        diagnostic_time_field: The timestamp field used for the date window.
        fields_override: Fields to use instead of the default
            `DIAGNOSTICS_FIELDS`.
        start_year: Start year. Defaults to 1995.
        start_month: Start month. Defaults to 1.
        start_day: Start day. Defaults to 1.
        end_year: End year. Defaults to None (today).
        end_month: End month. Defaults to None (today).
        end_day: End day. Defaults to None (today).
        additional_custom_search_string: An extra query clause.
        index_name: The Elasticsearch index to search.
        output_filename: Optional CSV file to load from or save to. Defaults to
            None (no caching). A cached file is returned as-is and is not keyed
            on patients, dates or fields, so only use it for a fixed query.
        overwrite: If True, search even if `output_filename` exists.
        config_obj: Configuration object containing root_path and proj_name.

    Returns:
        A DataFrame containing the raw diagnostic order data.

    Raises:
        ValueError: If the searcher or `client_id_codes` is None, or if the end
            date components are only partially provided.

    """
    if index_name is None:
        index_name = resolve_index_name(
            "get_current_pat_diagnostics",
            fallback="order",
        )

    end_parts = (end_year, end_month, end_day)
    if all(part is None for part in end_parts):
        today = pd.Timestamp.now(tz="UTC")
        end_year, end_month, end_day = today.year, today.month, today.day
    elif any(part is None for part in end_parts):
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
        logger.debug("Loading existing diagnostics data from %s", output_filename)
        return pd.read_csv(output_filename)

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)
    if client_id_codes is None:
        msg = "client_id_codes cannot be None."
        raise ValueError(msg)

    if isinstance(client_id_codes, str):
        client_id_codes = [client_id_codes]

    start_year, start_month, start_day, end_year, end_month, end_day = (
        validate_input_dates(
            int(start_year),
            int(start_month),
            int(start_day),
            int(end_year),
            int(end_month),
            int(end_day),
        )
    )

    search_string = build_search_string(
        time_field=diagnostic_time_field,
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=additional_custom_search_string,
        search_filter_term=None,
    )

    return execute_search(
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
        client_id_codes=client_id_codes,
        time_field=diagnostic_time_field,
        fields_list=fields_override or DIAGNOSTICS_FIELDS,
        index_name=index_name,
        search_string=search_string,
        output_filename=output_filename,
        overwrite=overwrite,
        config_obj=config_obj,
    )


def _load_epic_diagnostic_orders(
    patient_id: str,
    searcher: Callable[..., pd.DataFrame] | None,
    window: tuple[int, int, int, int, int, int],
    time_field: str,
    config_obj: Any,
) -> pd.DataFrame:
    """Fetch the patient's Epic imaging, procedure and diagnostic orders.

    Returns a frame with `client_idcode`, `order_name` and `time_field`
    columns, or an empty frame if there are none.
    """
    start_year, start_month, end_year, end_month, start_day, end_day = window
    epic_orders = search_epic_orders(
        cohort_searcher_with_terms_and_search=searcher,
        patient_durable_keys=patient_id,
        id_field_name="document_PatientDurableKey",
        time_field="document_UpdatedWhen",
        fields_override=[
            "document_PatientDurableKey",
            "document_UpdatedWhen",
            "document_Name",
        ],
        start_year=start_year,
        start_month=start_month,
        start_day=start_day,
        end_year=end_year,
        end_month=end_month,
        end_day=end_day,
        additional_custom_search_string=_EPIC_ORDER_CLASS_FILTER,
        index_name=resolve_index_name("get_epic_orders", fallback="epic_orders"),
        output_filename=None,
        config_obj=config_obj,
    )

    if epic_orders.empty:
        return pd.DataFrame()

    return epic_orders.rename(
        columns={
            "document_PatientDurableKey": "client_idcode",
            "document_UpdatedWhen": time_field,
            "document_Name": _NAME_COL,
        },
    ).reindex(columns=["client_idcode", _NAME_COL, time_field])


def get_current_pat_diagnostics(
    current_pat_client_id_code: str,
    target_date_range: tuple[tuple[int, int], tuple[int, int]],
    pat_batch: pd.DataFrame,
    cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None = None,
    config_obj: Any = None,
) -> pd.DataFrame:
    """Retrieves diagnostic order features for a patient within a date range.

    Fetches diagnostic orders from a pre-loaded batch or by searching (plus Epic
    orders if enabled), then computes, for each order name, the number of orders
    and time features. Days-since-last values are measured from the end of the
    window, not the wall clock.

    Epic orders are timed by `document_UpdatedWhen`, so an edited Epic order
    looks more recent than it was created. Local and Epic orders are not
    deduplicated.

    Args:
        current_pat_client_id_code: The client ID code of the patient.
        target_date_range: ((start_year, start_month), (end_year, end_month)).
        pat_batch: The DataFrame containing patient data for batch mode.
        cohort_searcher_with_terms_and_search: The function for cohort searching.
        config_obj: Configuration object (`batch_mode`, `verbosity`,
            `diagnostic_time_field`, `main_options`).

    Returns:
        A single-row DataFrame with `client_idcode` and, per order name,
        `<name>_num-diagnostic-order`, `<name>_days-since-last-diagnostic-order`
        and (for two or more dated orders) `<name>_days-between-first-last-diagnostic`.
        If there are no orders, only `client_idcode` is returned.

    Raises:
        ValueError: If `config_obj` is None.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(config_obj, "diagnostic_time_field", _DEFAULT_TIME_FIELD)

    window = tuple(
        map(
            int,
            get_start_end_year_month(target_date_range, config_obj=config_obj),
        ),
    )
    start_year, start_month, end_year, end_month, start_day, end_day = window

    if batch_mode:
        if pat_batch.empty and len(pat_batch.columns) == 0:
            current_pat_diagnostics = pd.DataFrame()
        else:
            current_pat_diagnostics = filter_dataframe_by_timestamp(
                pat_batch,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                time_field,
            ).copy()
            # A batch may hold several patients; keep only this one.
            if "client_idcode" in current_pat_diagnostics.columns:
                current_pat_diagnostics = current_pat_diagnostics[
                    current_pat_diagnostics["client_idcode"].astype(str)
                    == str(current_pat_client_id_code)
                ]
    else:
        current_pat_diagnostics = search_diagnostic_orders(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            diagnostic_time_field=time_field,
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
            "After diagnostics load: %d rows for %s",
            len(current_pat_diagnostics),
            current_pat_client_id_code,
        )

    main_options = getattr(config_obj, "main_options", None) or {}
    if main_options.get("epic_orders", False):
        epic_order_data = _load_epic_diagnostic_orders(
            current_pat_client_id_code,
            cohort_searcher_with_terms_and_search,
            window,
            time_field,
            config_obj,
        )

        if not epic_order_data.empty:
            if current_pat_diagnostics.empty:
                current_pat_diagnostics = epic_order_data.copy()
            else:
                current_pat_diagnostics = pd.concat(
                    [current_pat_diagnostics, epic_order_data],
                    ignore_index=True,
                )

    id_only = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    current_pat_diagnostics = current_pat_diagnostics.copy()
    for col, fill in ((_NAME_COL, np.nan), (time_field, pd.NaT)):
        if col not in current_pat_diagnostics.columns:
            current_pat_diagnostics[col] = fill

    orders = current_pat_diagnostics[current_pat_diagnostics[_NAME_COL].notna()].copy()
    if orders.empty:
        return id_only

    orders["datetime"] = pd.to_datetime(
        orders[time_field],
        errors="coerce",
        utc=True,
        format="mixed",
    )
    n_bad_dates = int(orders["datetime"].isna().sum())
    if n_bad_dates:
        logger.warning(
            "%d diagnostic orders have an unparseable %s for %s; they are counted "
            "but have no time features",
            n_bad_dates,
            time_field,
            current_pat_client_id_code,
        )

    # Use the window end as reference date so features are reproducible.
    reference_date = pd.Timestamp(
        year=end_year,
        month=end_month,
        day=end_day,
        tz="UTC",
    )

    feature_dict: dict[str, list[Any]] = {
        "client_idcode": [current_pat_client_id_code],
    }

    for order_name, group_df in orders.groupby(_NAME_COL):
        feature_dict[f"{order_name}_num-diagnostic-order"] = [len(group_df)]

        dated = group_df["datetime"].dropna()
        if dated.empty:
            continue

        latest = dated.max()
        feature_dict[f"{order_name}_days-since-last-diagnostic-order"] = [
            max(0, (reference_date - latest).days),
        ]

        if len(dated) >= 2:
            feature_dict[f"{order_name}_days-between-first-last-diagnostic"] = [
                (latest - dated.min()).days,
            ]

    return pd.DataFrame(feature_dict)
