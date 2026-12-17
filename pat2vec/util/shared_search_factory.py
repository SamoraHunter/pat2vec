"""Shared implementation for get_method search functions.

This module provides a unified implementation that all get_method_*.py files
can reuse via wrapper functions, eliminating the DRY violation of identical
signatures across 40+ files.
"""

import logging
import os

logger = logging.getLogger(__name__)


def create_search_function(
    method_name: str,
    time_field_param_name: str,
    index_name: str,
    search_term: str | None = None,
    client_idcode_term_name: str | None = "client_idcode.keyword",
):
    """Factory function that creates a search function for a specific method.

    Args:
        method_name: The identifier for this method (e.g., 'smoking', 'bloods')
        time_field_param_name: The parameter name for the time field
        index_name: The Elasticsearch index to query
        search_term: Optional search term for filtering observations
        client_idcode_term_name: Term name for client ID in ES

    Returns:
        A configured search function with correct defaults.

    """
    from pat2vec.util.get_method_default_fields_map import get_default_fields_for_method
    from pat2vec.util.parse_date import validate_input_dates

    def search_function(
        cohort_searcher_with_terms_and_search=None,
        client_id_codes=None,
        **kwargs,
    ):
        """Dynamically generated search function for {method_name}."""
        import pandas as pd

        time_field = kwargs.get(time_field_param_name)
        if time_field is None:
            time_field = "observationdocument_recordeddtm"

        fields_override = kwargs.get("fields_override")
        start_year = kwargs.get("start_year", 1995)
        start_month = kwargs.get("start_month", 1)
        start_day = kwargs.get("start_day", 1)
        end_year = kwargs.get("end_year", 2025)
        end_month = kwargs.get("end_month", 12)
        end_day = kwargs.get("end_day", 12)
        additional_custom_search_string = kwargs.get("additional_custom_search_string")
        output_filename = kwargs.get("output_filename")
        overwrite = kwargs.get("overwrite", False)
        config_obj = kwargs.get("config_obj")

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
                start_year,
                start_month,
                start_day,
                end_year,
                end_month,
                end_day,
            )
        )

        time_range_query = (
            f"{time_field}:[{start_year}-{start_month}-{start_day} "
            f"TO {end_year}-{end_month}-{end_day}]"
        )

        search_string_parts = [time_range_query]

        if search_term:
            field_prefix = time_field.split("_")[0] if "_" in time_field else "obs"
            search_string_parts.insert(
                0,
                f"{field_prefix}catalogmasteritem_displayname:({search_term!r})",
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
            term_name=client_idcode_term_name or "client_idcode.keyword",
            entered_list=client_id_codes,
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

    search_function.__name__ = f"search_{method_name}"
    search_function.__doc__ = f"""Search function for {method_name} data.

    This function searches Elasticsearch for {method_name} observations
    within the specified date range and patient cohort.
    """

    return search_function
