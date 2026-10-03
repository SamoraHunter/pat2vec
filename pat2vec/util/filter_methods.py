import logging
from typing import Any

import pandas as pd
from fuzzywuzzy import process

from pat2vec.util.methods_annotation_regex import append_regex_term_counts

logger = logging.getLogger(__name__)


def filter_dataframe_by_fuzzy_terms(
    df: pd.DataFrame,
    filter_term_list: list[str],
    column_name: str = "document_description",
    verbose: int = 0,
) -> pd.DataFrame:
    """Filters a DataFrame by fuzzy matching terms in a specified column.

    This function iterates through a list of terms and finds the best fuzzy
    matches in a DataFrame column. It returns a new DataFrame containing only
    the rows that have a match score above a certain threshold (80).

    Args:
    ----
        df: The DataFrame to filter.
        filter_term_list: A list of terms to search for.
        column_name: The name of the column to perform the fuzzy match on.
        verbose: Verbosity level for logging.

    Returns:
    -------
        A new DataFrame containing only the rows with fuzzy-matched terms.

    """
    if verbose >= 1:
        logger.info("Filtering DataFrame by fuzzy terms...")

    matched_indices = set()
    for term in filter_term_list:
        if verbose >= 1:
            logger.info(f"Processing term: {term}")
        matches = process.extractBests(term, df[column_name], score_cutoff=80)
        for match, score, idx in matches:
            if verbose >= 2:
                logger.debug(f"Found match: {match} with similarity score: {score}")
            matched_indices.add(idx)

    if verbose >= 1:
        logger.info("Filtering complete.")

    return df[df.index.isin(matched_indices)].copy()


def apply_data_type_epr_docs_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of EPR documents.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'document_description' column and
    also count occurrences of regex patterns in the 'body_analysed' column,
    adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of EPR documents to be filtered, expected
            to have at least 'document_description' and 'body_analysed' columns.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("epr_docs")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to EPR documents: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("epr_docs")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="document_description",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "epr_docs_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info("Appending regex term counts...")
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "epr_docs_term_regex",
                ),
                text_column="body_analysed",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied.",
            )
    return batch_target


def apply_bloods_data_type_filter(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of bloods data.

    This function filters a DataFrame based on fuzzy term matching against the
    'basicobs_itemname_analysed' column, using filter terms defined in the
    `config_obj`.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of bloods data to be filtered, expected
            to have a 'basicobs_itemname_analysed' column.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("bloods")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to bloods: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("bloods")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="basicobs_itemname_analysed",
                verbose=config_obj.verbosity,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info("Data type filter dictionary is None. No filtering applied.")
    return batch_target


def apply_data_type_epic_clinical_notes_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of Epic clinical notes.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'document_Name' column and
    also count occurrences of regex patterns in the 'document_Content' column,
    adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of Epic clinical notes to be filtered, expected
            to have 'document_Name' and 'document_Content' columns.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "epic_clinical_notes",
            )
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to Epic clinical notes: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("epic_clinical_notes")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="document_Name",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "epic_clinical_notes_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info("Appending regex term counts to Epic clinical notes...")
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "epic_clinical_notes_term_regex",
                ),
                text_column="document_Content",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied to Epic clinical notes.",
            )
    return batch_target


def apply_data_type_epic_clinical_notes_appointments_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of Epic clinical notes appointments.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'document_Name' column and
    also count occurrences of regex patterns in the 'document_Content' column,
    adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of Epic clinical notes appointments to be filtered, expected
            to have 'document_Name' and 'document_Content' columns.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "epic_clinical_notes_appointments",
            )
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to Epic clinical notes appointments: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("epic_clinical_notes_appointments")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="document_Name",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "epic_clinical_notes_appointments_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info(
                    "Appending regex term counts to Epic clinical notes appointments...",
                )
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "epic_clinical_notes_appointments_term_regex",
                ),
                text_column="document_Content",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied to Epic clinical notes appointments.",
            )
    return batch_target


def apply_data_type_epic_patients_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of Epic patients.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'patient_Gender' or 'patient_Ethnicity' columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of Epic patients to be filtered, expected
            to have 'patient_Gender' and/or 'patient_Ethnicity' columns.

    Returns:
    -------
        The filtered DataFrame based on patient filters configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "epic_patients",
            )
            is not None
        ):
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("epic_patients")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="patient_Gender",  # Example, could be patient_Ethnicity or other fields
                verbose=config_obj.verbosity,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied to Epic patients.",
            )
    return batch_target


def apply_data_type_epic_medical_history_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of Epic medical history.

    This function filters a DataFrame based on fuzzy term matching against the
    'document_Comment' column using filter terms defined in `config_obj`.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of Epic medical history to be filtered, expected
            to have a 'document_Comment' column.

    Returns:
    -------
        The filtered DataFrame based on medical history filters configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "epic_medical_history",
            )
            is not None
        ):
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("epic_medical_history")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="document_Comment",
                verbose=config_obj.verbosity,
            )
    return batch_target


def apply_data_type_epic_orders_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of Epic orders.

    This function filters a DataFrame based on fuzzy term matching against the
    'document_Name' column using filter terms defined in `config_obj`.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of Epic orders to be filtered, expected
            to have a 'document_Name' column.

    Returns:
    -------
        The filtered DataFrame based on order filters configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("epic_orders")
            is not None
        ):
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("epic_orders")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="document_Name",
                verbose=config_obj.verbosity,
            )
    return batch_target


def apply_data_type_epic_lab_results_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of Epic lab results.

    This function filters a DataFrame based on fuzzy term matching against the
    'document_Name' column using filter terms defined in `config_obj`.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of Epic lab results to be filtered, expected
            to have a 'document_Name' column.

    Returns:
    -------
        The filtered DataFrame based on lab result filters configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "epic_lab_results",
            )
            is not None
        ):
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("epic_lab_results")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="document_Name",
                verbose=config_obj.verbosity,
            )
    return batch_target


def apply_data_type_epic_imaging_reports_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of Epic imaging reports.

    This function filters a DataFrame based on fuzzy term matching against the
    'document_Name' column using filter terms defined in `config_obj`.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of Epic imaging reports to be filtered, expected
            to have a 'document_Name' column.

    Returns:
    -------
        The filtered DataFrame based on imaging report filters configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "epic_imaging_reports",
            )
            is not None
        ):
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("epic_imaging_reports")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="document_Name",
                verbose=config_obj.verbosity,
            )
    return batch_target


def apply_data_type_mct_docs_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of MCT documents.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'document_description' column and
    also count occurrences of regex patterns in the 'body_analysed' column,
    adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings.
        batch_target: The DataFrame of MCT documents to be filtered.

    Returns:
    -------
        The filtered DataFrame.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("mct_docs")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to MCT documents: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("mct_docs")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="document_description",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "mct_docs_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info("Appending regex term counts...")
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "mct_docs_term_regex",
                ),
                text_column="body_analysed",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied.",
            )
    return batch_target


def apply_data_type_drugs_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of drug orders.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'order_name' column and
    also count occurrences of regex patterns in the 'order_summaryline' column,
    adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings.
        batch_target: The DataFrame of drug orders to be filtered.

    Returns:
    -------
        The filtered DataFrame.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("drugs")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to drugs: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("drugs")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="order_name",  # Assuming 'order_name' for drugs
                verbose=config_obj.verbosity,
            )
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "drugs_term_regex",
            )
            is not None
        ):
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "drugs_term_regex",
                ),
                text_column="order_summaryline",  # Assuming 'order_summaryline' for drug details
                debug=config_obj.verbosity > 5,
            )
    return batch_target


def apply_data_type_diagnostics_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of diagnostic orders.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'order_name' column and
    also count occurrences of regex patterns in the 'order_summaryline' column,
    adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of diagnostic orders to be filtered, expected
            to have 'order_name' and 'order_summaryline' columns.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("diagnostics")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to diagnostics: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("diagnostics")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="order_name",  # Assuming 'order_name' for diagnostics
                verbose=config_obj.verbosity,
            )
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "diagnostics_term_regex",
            )
            is not None
        ):
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "diagnostics_term_regex",
                ),
                text_column="order_summaryline",  # Assuming 'order_summaryline' for diagnostic details
                debug=config_obj.verbosity > 5,
            )
    return batch_target


def apply_data_type_news_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of NEWS observations.

    This function filters a DataFrame based on fuzzy term matching against the
    'obscatalogmasteritem_displayname' column using filter terms defined in `config_obj`.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of NEWS observations to be filtered, expected
            to have an 'obscatalogmasteritem_displayname' column.

    Returns:
    -------
        The filtered DataFrame based on NEWS observation filters configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("news")
            is not None
        ):
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("news")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="obscatalogmasteritem_displayname",
                verbose=config_obj.verbosity,
            )
    return batch_target


def apply_data_type_textual_obs_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of textual observations.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'textualObs' column and
    also count occurrences of regex patterns in the 'textualObs' column,
    adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of textual observations to be filtered, expected
            to have a 'textualObs' column.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("textual_obs")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to textual observations: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("textual_obs")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="textualObs",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "textual_obs_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info("Appending regex term counts to textual observations...")
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "textual_obs_term_regex",
                ),
                text_column="textualObs",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied to textual observations.",
            )
    return batch_target


def apply_data_type_reports_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of reports.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'body_analysed' column and
    also count occurrences of regex patterns in the 'body_analysed' column,
    adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of reports to be filtered, expected
            to have a 'body_analysed' column.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("reports")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to reports: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("reports")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="body_analysed",  # Assuming 'body_analysed' for reports
                verbose=config_obj.verbosity,
            )
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "reports_term_regex",
            )
            is not None
        ):
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "reports_term_regex",
                ),
                text_column="body_analysed",
                debug=config_obj.verbosity > 5,
            )
    return batch_target


def apply_data_type_obs_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies generic data type filters to a DataFrame of general observations.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'obscatalogmasteritem_displayname' column.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of observations to be filtered, expected
            to have an 'obscatalogmasteritem_displayname' column.

    Returns:
    -------
        The filtered DataFrame based on observation filters configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("obs")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to observations: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("obs")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="obscatalogmasteritem_displayname",
                verbose=config_obj.verbosity,
            )
    return batch_target


def apply_data_type_appointments_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of appointment records.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'document_Name' column and also count
    occurrences of regex patterns in the 'body_analysed' column, adding the counts
    as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of appointments to be filtered, expected
            to have 'document_Name' and 'body_analysed' columns.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "appointments",
            )
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to appointments: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("appointments")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="document_Name",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "appointments_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info("Appending regex term counts to appointments...")
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "appointments_term_regex",
                ),
                text_column="body_analysed",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied to appointments.",
            )
    return batch_target


def apply_data_type_bmi_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of BMI/weight/height observations.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'obscatalogmasteritem_displayname' column
    and also count occurrences of regex patterns in the 'observation_valuetext_analysed'
    column, adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of BMI observations to be filtered, expected
            to have 'obscatalogmasteritem_displayname' and 'observation_valuetext_analysed'
            columns.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("bmi")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to BMI observations: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("bmi")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="obscatalogmasteritem_displayname",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "bmi_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info("Appending regex term counts to BMI observations...")
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "bmi_term_regex",
                ),
                text_column="observation_valuetext_analysed",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied to BMI observations.",
            )
    return batch_target


def apply_data_type_core_02_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of CORE_SpO2 observations.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'obscatalogmasteritem_displayname' column
    and also count occurrences of regex patterns in the 'observation_valuetext_analysed'
    column, adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of CORE_SpO2 observations to be filtered, expected
            to have 'obscatalogmasteritem_displayname' and 'observation_valuetext_analysed'
            columns.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("core_02")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to CORE_SpO2 observations: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("core_02")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="obscatalogmasteritem_displayname",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "core_02_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info("Appending regex term counts to CORE_SpO2 observations...")
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "core_02_term_regex",
                ),
                text_column="observation_valuetext_analysed",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied to CORE_SpO2 observations.",
            )
    return batch_target


def apply_data_type_core_resus_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of CORE_RESUS_STATUS observations.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'obscatalogmasteritem_displayname' column
    and also count occurrences of regex patterns in the 'observation_valuetext_analysed'
    column, adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of CORE_RESUS_STATUS observations to be filtered, expected
            to have 'obscatalogmasteritem_displayname' and 'observation_valuetext_analysed'
            columns.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "core_resus",
            )
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to CORE_RESUS_STATUS observations: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("core_resus")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="obscatalogmasteritem_displayname",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "core_resus_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info(
                    "Appending regex term counts to CORE_RESUS_STATUS observations...",
                )
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "core_resus_term_regex",
                ),
                text_column="observation_valuetext_analysed",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied to CORE_RESUS_STATUS observations.",
            )
    return batch_target


def apply_data_type_covid_filters(
    config_obj: Any,
    batch_target: pd.DataFrame,
) -> pd.DataFrame:
    """Applies data type filters to a DataFrame of COVID-19 test observations.

    This function filters a DataFrame based on rules defined in the `config_obj`.
    It can apply fuzzy term matching on the 'basicobs_itemname_analysed' column
    and also count occurrences of regex patterns in the 'basicobs_value_analysed'
    column, adding the counts as new columns.

    Args:
    ----
        config_obj: A configuration object containing filter settings with a
            `data_type_filter_dict` attribute that specifies filter rules.
        batch_target: The DataFrame of COVID-19 test observations to be filtered, expected
            to have 'basicobs_itemname_analysed' and 'basicobs_value_analysed'
            columns.

    Returns:
    -------
        The filtered DataFrame with additional regex term count columns if
        configured in `config_obj`.

    Raises:
    ------
        AttributeError: If config_obj does not have required filter configuration.

    """
    if config_obj.data_type_filter_dict is not None and not batch_target.empty:
        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get("covid")
            is not None
        ):
            if config_obj.verbosity >= 1:
                logger.info(
                    f"Applying document type filter to COVID-19 test observations: {config_obj.data_type_filter_dict}",
                )
            filter_term_list = config_obj.data_type_filter_dict.get(
                "filter_term_lists",
            ).get("covid")
            batch_target = filter_dataframe_by_fuzzy_terms(
                batch_target,
                filter_term_list,
                column_name="basicobs_itemname_analysed",
                verbose=config_obj.verbosity,
            )

        if (
            config_obj.data_type_filter_dict.get("filter_term_lists").get(
                "covid_term_regex",
            )
            is not None
        ):
            if config_obj.verbosity > 1:
                logger.info(
                    "Appending regex term counts to COVID-19 test observations...",
                )
                if config_obj.verbosity > 5 and not batch_target.empty:
                    logger.debug(
                        f"DataFrame before regex term counts:\n{batch_target.head().to_string()}",
                    )
            batch_target = append_regex_term_counts(
                df=batch_target,
                terms=config_obj.data_type_filter_dict.get("filter_term_lists").get(
                    "covid_term_regex",
                ),
                text_column="basicobs_value_analysed",
                debug=config_obj.verbosity > 5,
            )
    else:
        if config_obj.verbosity >= 1:
            logger.info(
                "Data type filter dictionary is None or batch target is empty. No filtering applied to COVID-19 test observations.",
            )
    return batch_target
