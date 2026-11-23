import logging
import os

logger = logging.getLogger(__name__)


def execute_search(
    cohort_searcher_with_terms_and_search,
    client_id_codes,
    time_field,
    fields_list,
    index_name,
    search_string,
    output_filename=None,
    overwrite=False,
    config_obj=None,
    id_field_name=None,
):
    import pandas as pd

    if cohort_searcher_with_terms_and_search is None:
        msg = "cohort_searcher_with_terms_and_search cannot be None."
        raise ValueError(msg)

    term_name = id_field_name or "client_idcode.keyword"
    results = cohort_searcher_with_terms_and_search(
        index_name=index_name,
        fields_list=fields_list,
        term_name=term_name,
        entered_list=(
            [client_id_codes] if isinstance(client_id_codes, str) else client_id_codes
        ),
        search_string=search_string,
    )

    if output_filename and config_obj:
        if hasattr(config_obj, "root_path") and hasattr(
            config_obj,
            "proj_name",
        ):
            output_filename = os.path.join(
                config_obj.root_path,
                config_obj.proj_name,
                output_filename,
            )
        if os.path.exists(output_filename) and not overwrite:
            logger.debug(f"Loading existing from {output_filename}")
            return pd.read_csv(output_filename)

    if output_filename:
        os.makedirs(os.path.dirname(output_filename), exist_ok=True)
        logger.debug(f"Saving to {output_filename}")
        results.to_csv(output_filename, index=False)

    return results


def build_search_string(
    time_field,
    start_year,
    start_month,
    start_day,
    end_year,
    end_month,
    end_day,
    additional_custom_search_string=None,
    search_filter_term=None,
):
    time_range_query = (
        f"{time_field}:[{start_year}-{start_month}-{start_day} "
        f"TO {end_year}-{end_month}-{end_day}]"
    )

    search_parts = [time_range_query]

    if search_filter_term:
        field_prefix = time_field.split("_")[0] if "_" in time_field else "obs"
        if field_prefix == "observationdocument":
            field_prefix = "obs"
        full_field = f"{field_prefix}catalogmasteritem_displayname"
        search_parts.insert(0, f'{full_field}:("{search_filter_term}")')

    if additional_custom_search_string:
        search_parts.append(additional_custom_search_string)

    return " AND ".join(search_parts)
