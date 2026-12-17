"""Base class for search methods with shared signature handling.

This module provides utility functions and mixins to eliminate DRY violations
across all get_method_*.py files.
"""

from collections.abc import Callable
from typing import Any


def get_search_defaults(
    method_name: str,
    time_field_override: str | None = None,
    index_name_override: str | None = None,
    client_idcode_term_name_override: str | None = None,
) -> dict[str, Any]:
    """Gets default parameter values for a search method."""
    from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
    from pat2vec.util.get_method_param_config import (
        get_method_config,
        resolve_index_key_for_short_name,
    )

    config = get_method_config(method_name)
    if config is None:
        msg = f"Unknown method name: {method_name}"
        raise ValueError(msg)

    defaults = {
        "time_field": time_field_override or config["time_field_name"],
        "index_name": index_name_override
        or resolve_index_name(
            resolve_index_key_for_short_name(method_name),
            fallback=config["index_name"],
        ),
        "search_term": config.get("searchable_term"),
        "client_idcode_term_name": client_idcode_term_name_override
        or config["client_idcode_term_name"]
        or "client_idcode.keyword",
    }

    if defaults["time_field"] is None:
        del defaults["time_field"]
    if defaults["index_name"] is None:
        del defaults["index_name"]
    if defaults["search_term"] is None:
        del defaults["search_term"]

    return defaults


class SearchMethodMixin:
    """Mixin class providing common search method functionality."""

    def _common_search(
        self,
        method_name: str,
        cohort_searcher_with_terms_and_search: Callable | None = None,
        client_id_codes: str | list[str] | None = None,
        patient_durable_keys: str | list[str] | None = None,
        id_field_name: str = "document_PatientDurableKey",
        time_field: str | None = None,
        fields_override: list[str] | None = None,
        start_year: int | str = 1995,
        start_month: int | str = 1,
        start_day: int | str = 1,
        end_year: int | str = 2025,
        end_month: int | str = 12,
        end_day: int | str = 12,
        additional_custom_search_string: str | None = None,
        index_name: str = "",
        search_term: str | None = None,
        client_idcode_term_name: str = "client_idcode.keyword",
        output_filename: str | None = None,
        overwrite: bool = False,
        config_obj: object | None = None,
    ) -> Any:
        """Common search implementation shared across all get_method files."""
        import logging
        import os

        import pandas as pd

        from pat2vec.util.get_method_default_fields_map import (
            get_default_fields_for_method,
        )
        from pat2vec.util.parse_date import validate_input_dates

        logger = logging.getLogger(__name__)

        if cohort_searcher_with_terms_and_search is None:
            msg = "cohort_searcher_with_terms_and_search cannot be None."
            raise ValueError(msg)

        if client_id_codes is None and patient_durable_keys is None:
            msg = "Either client_id_codes or patient_durable_keys must be provided"
            raise ValueError(msg)

        from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
        from pat2vec.util.get_method_param_config import (
            get_method_config,
            resolve_index_key_for_short_name,
        )

        config = get_method_config(method_name)
        if config is None:
            msg = f"Unknown method name: {method_name}"
            raise ValueError(msg)

        if not index_name:
            index_name = resolve_index_name(
                resolve_index_key_for_short_name(method_name),
                fallback=config["index_name"],
            )

        effective_time_field = time_field or config.get("time_field_name")
        effective_search_term = search_term or config.get("searchable_term")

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

        if patient_durable_keys is not None:
            id_field = id_field_name
        else:
            id_field = client_idcode_term_name or "client_idcode.keyword"

        time_range_query = (
            f"{effective_time_field}:[{start_year}-{start_month}-{start_day} "
            f"TO {end_year}-{end_month}-{end_day}]"
        )

        search_string_parts = [time_range_query]

        if effective_search_term:
            field_prefix = (
                effective_time_field.split("_")[0]
                if "_" in effective_time_field
                else "obs"
            )
            search_string_parts.insert(
                0,
                f"{field_prefix}catalogmasteritem_displayname:({effective_search_term!r})",
            )

        if additional_custom_search_string:
            search_string_parts.append(additional_custom_search_string)

        search_string = " AND ".join(search_string_parts)

        default_fields = get_default_fields_for_method(method_name)
        if fields_override:
            fields_to_use = fields_override
        elif default_fields is not None:
            fields_to_use = default_fields
        else:
            fields_to_use = []

        results = cohort_searcher_with_terms_and_search(
            index_name=index_name,
            fields_list=fields_to_use,
            term_name=id_field,
            entered_list=(
                patient_durable_keys
                if patient_durable_keys is not None
                else client_id_codes
            ),
            search_string=search_string,
        )

        if output_filename and config_obj:
            if hasattr(config_obj, "root_path") and hasattr(config_obj, "proj_name"):
                output_filename = os.path.join(
                    config_obj.root_path,
                    config_obj.proj_name,
                    output_filename,
                )
            if os.path.exists(output_filename) and not overwrite:
                logger.debug(f"Loading existing data from {output_filename}")
                return pd.read_csv(output_filename)

        if output_filename:
            os.makedirs(os.path.dirname(output_filename), exist_ok=True)
            logger.debug(f"Saving data to {output_filename}")
            results.to_csv(output_filename, index=False)

        return results
