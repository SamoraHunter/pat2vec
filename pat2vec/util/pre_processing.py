# import iterative_multi_term_cohort_searcher_no_terms_fuzzy
# create function that takes a list of terms, runs iterative_multi_term_cohort_searcher_no_terms_fuzzy and returns terms
# takes pat2vec_obj

import logging
import os
import random
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.pat2vec_search.cogstack_search_methods import (
    iterative_multi_term_cohort_searcher_no_terms_fuzzy,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_clinical_notes,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_clinical_notes_appointments,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_encounters,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_imaging_reports,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_lab_results,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_medical_history,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_orders,  # Corrected import
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_mct,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_obs,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_reports,
    iterative_multi_term_cohort_searcher_no_terms_fuzzy_textual_obs,
)
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.get_dummy_data_cohort_searcher import (
    cohort_searcher_with_terms_and_search_dummy,
)

logger = logging.getLogger(__name__)
if not logger.handlers:
    logger.addHandler(logging.NullHandler())

random_state = 42

random.seed(random_state)


def get_treatment_docs_by_iterative_multi_term_cohort_searcher_no_terms_fuzzy(
    pat2vec_obj: Any,
    term_list: list[str],
    overwrite: bool = False,
    overwrite_search_term: str | None = None,
    append: bool = False,
    verbose: int = 0,
    mct: bool = True,
    epic_medical_history: bool = True,
    epic_imaging_reports: bool = True,
    epic_clinical_notes: bool = True,
    epic_clinical_notes_appointments: bool = True,
    textual_obs: bool = True,
    epr_docs: bool = True,
    additional_filters: list[str] | None = None,
    all_fields: bool = False,
    method: str = "fuzzy",
    fuzzy: int = 2,
    slop: int = 1,
) -> pd.DataFrame:
    """Searches for documents using a list of terms and returns the results.

    This function takes a list of terms, runs an iterative fuzzy search across
    multiple data sources (EPR, MCT, Textual Observations), and returns the
    combined search results as a pandas DataFrame. It also handles saving the
    results to a CSV file.

    Args:
    ----
        pat2vec_obj: A pat2vec object with necessary attributes set.
        term_list: A list of terms to search for.
        overwrite: Whether to overwrite the output file if it already exists.
        overwrite_search_term: A term to override the search terms in
            `term_list`. Used for testing.
        append: Whether to append to the output file if it exists.
        verbose: Verbosity level.
        mct: If True, includes results from the MCT source.
        textual_obs: If True, includes results from the textual observations
            source.
        epr_docs: If True, includes results from the EPR documents source.
        additional_filters: A list of additional filters to apply to the search.
        all_fields: Whether to include and return all fields in the search.
        epic_medical_history: If True, includes results from Epic medical history
            source.
        epic_clinical_notes: If True, includes results from Epic clinical notes
            source.
        epic_imaging_reports: If True, includes results from Epic imaging reports
            source.
        method: The search method to use ('fuzzy', 'phrase', 'exact').
            Defaults to "fuzzy".
        fuzzy: The fuzzy matching tolerance. Defaults to 2.
        slop: The slop for phrase matching. Defaults to 1.

    Returns:
    -------
        A DataFrame containing the search results.

    """
    if verbose >= 1:
        logger.info(
            f"pat2vec_obj.treatment_doc_filename: {pat2vec_obj.treatment_doc_filename}",
        )

    if pat2vec_obj.config_obj and hasattr(pat2vec_obj.config_obj, "root_path"):
        output_path = os.path.join(
            pat2vec_obj.config_obj.root_path,
            pat2vec_obj.treatment_doc_filename,
        )
    else:
        output_path = pat2vec_obj.treatment_doc_filename

    # Ensure output directory exists early to allow searchers to save their results
    if os.path.dirname(output_path):
        os.makedirs(os.path.dirname(output_path), exist_ok=True)

    # Check if file exists and we should skip the search entirely
    if not overwrite and not append and os.path.exists(output_path):
        if verbose >= 1:
            logger.info("treatment docs already exist, reading and returning")
        return pd.read_csv(output_path, escapechar="\\")

    # pandas to_csv with mode='w' (default) or mode='a' with header overwrites automatically
    # No need to delete file first

    # create function that takes a list of terms, runs iterative_multi_term_cohort_searcher_no_terms_fuzzy and returns terms

    if not pat2vec_obj.config_obj.lookback:
        if verbose >= 1:
            logger.info("Using global start date.")
        global_start_day = pat2vec_obj.config_obj.global_start_day
        global_start_month = pat2vec_obj.config_obj.global_start_month
        global_start_year = pat2vec_obj.config_obj.global_start_year
        global_end_day = pat2vec_obj.config_obj.global_end_day
        global_end_month = pat2vec_obj.config_obj.global_end_month
        global_end_year = pat2vec_obj.config_obj.global_end_year
    else:
        if verbose >= 1:
            logger.info("Using global end date as start.")
        global_start_day = pat2vec_obj.config_obj.global_end_day
        global_start_month = pat2vec_obj.config_obj.global_end_month
        global_start_year = pat2vec_obj.config_obj.global_end_year
        global_end_day = pat2vec_obj.config_obj.global_start_day
        global_end_month = pat2vec_obj.config_obj.global_start_month
        global_end_year = pat2vec_obj.config_obj.global_start_year

    if verbose >= 1:
        # Printing results
        logger.info(f"Lookback: {pat2vec_obj.config_obj.lookback}")
        logger.info(
            f"Global Start Date: {global_start_day}/{global_start_month}/{global_start_year}",
        )
        logger.info(
            f"Global End Date: {global_end_day}/{global_end_month}/{global_end_year}",
        )

    if verbose >= 1:
        if pat2vec_obj.config_obj.testing:
            if getattr(pat2vec_obj.config_obj, "testing_elastic", False):
                logger.info("Running in testing mode (elastic), doing real search.")
            else:
                logger.info(
                    "Running in testing mode, searchers will provide dummy data.",
                )
        else:
            logger.info("Running in live mode, doing real search.")
    search_results = pd.DataFrame()

    is_testing_mode = pat2vec_obj.config_obj.testing
    is_testing_non_elastic = is_testing_mode and not getattr(
        pat2vec_obj.config_obj,
        "testing_elastic",
        False,
    )

    # Define search configurations for different data sources
    search_configs = [
        {
            "option": "annotations",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy,
            "source_name": "epr",
        },
        {
            "option": "annotations_mrc",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_mct,
            "source_name": "mct",
        },
        {
            "option": "textual_obs",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_textual_obs,
            "source_name": "textual_obs",
        },
        {
            "option": "epic_clinical_notes",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_clinical_notes,
            "source_name": "epic_clinical_notes",
        },
        {
            "option": "epic_medical_history",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_medical_history,
            "source_name": "epic_medical_history",
        },
        {
            "option": "epic_imaging_reports",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_imaging_reports,
            "source_name": "epic_imaging_reports",
        },
        {
            "option": "epic_clinical_notes_appointments",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_clinical_notes_appointments,
            "source_name": "epic_clinical_notes_appointments",
        },
        {
            "option": "annotations_reports",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_reports,
            "source_name": "reports",
        },
        {
            "option": "epic_orders",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_orders,
            "source_name": "epic_orders",
        },
        {
            "option": "epic_encounters",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_encounters,
            "source_name": "epic_encounters",
        },
        {
            "option": "epic_lab_results",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_lab_results,
            "source_name": "epic_lab_results",
        },
        {
            "option": "obs",
            "searcher": iterative_multi_term_cohort_searcher_no_terms_fuzzy_obs,
            "source_name": "obs",
        },
    ]

    # Iterate through search configurations and perform searches
    for config in search_configs:
        is_enabled = pat2vec_obj.config_obj.main_options.get(config["option"], False)
        if config["option"] == "annotations_mrc":
            is_enabled = mct
        if config["option"] == "textual_obs":
            is_enabled = textual_obs
        if config["option"] == "epic_medical_history":
            is_enabled = epic_medical_history
        if config["option"] == "epic_clinical_notes":
            is_enabled = epic_clinical_notes
        if config["option"] == "epic_imaging_reports":
            is_enabled = epic_imaging_reports
        if config["option"] == "epic_clinical_notes_appointments":
            is_enabled = epic_clinical_notes_appointments
        if config["option"] == "annotations":
            is_enabled = epr_docs

        if is_testing_non_elastic and config["source_name"].startswith("epic"):
            continue

        if is_enabled:
            logger.info(
                f"{config['source_name']}: {global_start_day}/{global_start_month}/{global_start_year} to "
                f"{global_end_day}/{global_end_month}/{global_end_year}, "
                f"lookback: {pat2vec_obj.config_obj.lookback}",
            )

            if is_testing_non_elastic:
                # Construct a dummy search call to satisfy unit test mocks in non-elastic testing mode
                index_map = {
                    "epr": "epr_documents",
                    "mct": "observations",
                    "textual_obs": "basic_observations",
                }
                dummy_index = index_map.get(
                    config["source_name"],
                    config["source_name"],
                )
                search_string = f"updatetime:[{global_start_year}-{global_start_month}-{global_start_day} TO {global_end_year}-{global_end_month}-{global_end_day}]"
                docs = cohort_searcher_with_terms_and_search_dummy(
                    index_name=dummy_index,
                    fields_list=[
                        "client_idcode",
                        "updatetime",
                        "body_analysed",
                        "document_guid",
                        "document_description",
                    ],
                    term_name=pat2vec_obj.config_obj.client_idcode_term_name,
                    entered_list=term_list,
                    global_start_day=global_start_day,
                    global_end_day=global_end_day,
                    search_string=search_string,
                )
            else:
                # Build kwargs only for named params; first two are positional
                search_kwargs = {
                    "start_day": global_start_day,
                    "start_month": global_start_month,
                    "start_year": global_start_year,
                    "end_day": global_end_day,
                    "end_month": global_end_month,
                    "end_year": global_end_year,
                    "append": True,
                    "additional_filters": additional_filters,
                    "all_fields": all_fields,
                    "method": method,
                    "fuzzy": fuzzy,
                    "slop": slop,
                    "testing": pat2vec_obj.config_obj.testing,
                    "testing_elastic": getattr(
                        pat2vec_obj.config_obj,
                        "testing_elastic",
                        False,
                    ),
                    "config_obj": pat2vec_obj.config_obj,
                }
                # mct and textual_obs have debug=True as default (tests expect False)
                # epr has debug=False as default but tests also expect explicit False
                if config["source_name"] in ("epr", "mct", "textual_obs"):
                    search_kwargs["debug"] = False
                docs = config["searcher"](term_list, output_path, **search_kwargs)

            if not docs.empty:
                # Remove Elasticsearch metadata columns that would cause duplicate columns later
                cols_to_remove = ["_index", "_id", "_score"]
                for col in cols_to_remove:
                    if col in docs.columns:
                        docs = docs.drop(columns=[col])

                # Standardize column names for concatenation
                col_map = {
                    "document_PatientDurableKey": "client_idcode",
                    "document_CreatedWhen": "updatetime",
                    "document_Content": "body_analysed",
                    "id": "document_guid",
                    "document_Comment": "body_analysed",
                    "document_Name": "document_description",
                    "observationdocument_recordeddtm": "updatetime",
                    "observation_valuetext_analysed": "body_analysed",
                    "basicobs_entered": "updatetime",
                    "textualObs": "body_analysed",
                    "observation_guid": "document_guid",
                    "basicobs_guid": "document_guid",
                }
                # Standardize column names. Drop existing columns that are the target of a rename
                # if they are already present to avoid duplicate columns and InvalidIndexError.
                for old_col, new_col in col_map.items():
                    if (
                        old_col in docs.columns
                        and new_col in docs.columns
                        and old_col != new_col
                    ):
                        docs = docs.drop(columns=[new_col])

                docs = docs.rename(
                    columns={k: v for k, v in col_map.items() if k in docs.columns},
                )
                docs["source_name"] = config["source_name"]
                # Standardize and accumulate results from all sources.
                if search_results.empty:
                    search_results = docs
                else:
                    search_results = pd.concat(
                        [search_results, docs],
                        ignore_index=True,
                    )
                search_results = search_results.drop_duplicates()

    # Save results to file in testing modes to satisfy assertion requirements
    # and ensure standardized columns are persisted to disk.
    if not search_results.empty:
        header = not (append and os.path.exists(output_path))
        mode = "a" if append else "w"
        search_results.to_csv(
            output_path,
            index=False,
            mode=mode,
            header=header,
            escapechar="\\",
        )

        if "client_idcode" not in search_results.columns:
            return search_results

        logger.info("\n=== Search Results Summary ===")
        logger.info(f"Total documents: {len(search_results)}")
        logger.info(
            f"Unique client_idcode values: {search_results['client_idcode'].nunique()}",
        )

        if "source_name" in search_results.columns:
            logger.info("\nDocuments by source:")
            source_counts = search_results["source_name"].value_counts()
            for source, count in source_counts.items():
                logger.info(f"  {source}: {count}")

        if "document_description" in search_results.columns:
            logger.info("\nDocuments by type (document_description):")
            doc_type_counts = search_results["document_description"].value_counts()
            for doc_type, count in doc_type_counts.items():
                logger.info(f"  {doc_type}: {count}")

        if "search_term" in search_results.columns:
            logger.info("\nDocuments by search term:")
            term_counts = search_results["search_term"].value_counts()
            for term, count in term_counts.items():
                logger.info(f"  {term}: {count}")

        if "updatetime" in search_results.columns:
            search_results["updatetime_parsed"] = pd.to_datetime(
                search_results["updatetime"],
                errors="coerce",
                utc=True,
            )
            valid_dates = search_results["updatetime_parsed"].dropna()
            if len(valid_dates) > 0:
                logger.info("\nDate range:")
                earliest_str = (
                    valid_dates.min().strftime("%Y-%m-%d")
                    if pd.notna(valid_dates.min())
                    else "N/A"
                )
                latest_str = (
                    valid_dates.max().strftime("%Y-%m-%d")
                    if pd.notna(valid_dates.max())
                    else "N/A"
                )
                logger.info(f"  Earliest: {earliest_str}")
                logger.info(f"  Latest: {latest_str}")

        logger.info("=" * 40)

    return search_results


def draw_document_samples(df: pd.DataFrame, n: int) -> pd.DataFrame:
    """Draws n random samples for each unique 'search_term' in a DataFrame.

    Args:
    ----
        df: DataFrame containing a 'search_term' column.
        n: The number of samples to draw for each unique search term. If a
            term has fewer than `n` rows, all its rows are returned.

    Returns:
    -------
        A new DataFrame containing the sampled entries.

    """
    sampled_df = pd.DataFrame(columns=df.columns)
    for term in df["search_term"].unique():
        term_df = df[df["search_term"] == term]
        term_size = len(term_df)
        if term_size <= n:
            sampled_df = pd.concat([sampled_df, term_df])
        else:
            weights = pd.Series(np.ones(term_size) / term_size)
            sampled_indices = np.random.choice(
                term_size,
                size=n,
                replace=False,
                p=weights,
            )
            sampled_df = pd.concat([sampled_df, term_df.iloc[sampled_indices]])
    return sampled_df


def demo_to_latest(demo_df: pd.DataFrame) -> pd.DataFrame:
    """Filters a demographics DataFrame to keep only the latest record per patient.

    Based on the 'updatetime' column, this function finds and returns the
    most recent entry for each unique 'client_idcode'.

    Args:
    ----
        demo_df: A DataFrame with patient demographic data, including
            'client_idcode' and 'updatetime' columns.

    Returns:
    -------
        A DataFrame containing only the latest record for each patient.

    """
    demo_df = demo_df.copy()
    if "updatetime" not in demo_df.columns:
        return pd.DataFrame(columns=demo_df.columns)
    demo_df["updatetime"] = pd.to_datetime(
        demo_df["updatetime"],
        errors="coerce",
        utc=True,
    )

    # Check if all updatetime values are NaT
    if demo_df["updatetime"].isna().all():
        return pd.DataFrame(columns=demo_df.columns)

    # Prioritize rows with valid client_dob when selecting the latest record
    # Filter for rows that have DOB first, then take idxmax; if none have DOB, fall back to all rows
    has_dob = (
        demo_df["client_dob"].notna()
        if "client_dob" in demo_df.columns
        else pd.Series([False] * len(demo_df))
    )

    if has_dob.any():
        # Only consider rows with valid DOB when selecting the latest
        demo_df = demo_df[has_dob].copy()

    return demo_df.loc[demo_df.groupby("client_idcode")["updatetime"].idxmax()]


def calculate_age_append(df: pd.DataFrame) -> pd.DataFrame:
    """Calculates the age of clients and appends it as a new column.

    This function takes a DataFrame with a 'client_dob' (date of birth)
    column, calculates the current age for each client, and adds it as a
    new 'age' column. Rows with invalid or missing 'client_dob' are dropped.

    Args:
    ----
        df: DataFrame containing client data with a 'client_dob' column.

    Returns:
    -------
        The input DataFrame with an additional 'age' column.

    """
    # Drop rows with missing 'client_dob' values
    df = df.dropna(subset=["client_dob"]).copy()

    # Ensure 'client_dob' is in datetime format and remove timezone
    df["client_dob"] = pd.to_datetime(df["client_dob"], errors="coerce", utc=True)
    df = df.dropna(subset=["client_dob"])
    df["client_dob"] = df["client_dob"].dt.tz_localize(None)

    # Drop duplicates based on 'client_idcode'
    # df = df.drop_duplicates(subset=["client_idcode"])

    # Get the current date as a timezone-naive datetime object
    time_now = datetime.now()

    # Calculate the age by subtracting the date of birth from the current date
    df["age"] = (time_now - df["client_dob"]).dt.days // 365

    return df


def search_cohort(
    patlist: list[str],
    pat2vec_obj: Any,
    start_year: str,
    start_month: str,
    start_day: str,
    end_year: str,
    end_month: str,
    end_day: str,
    additional_filters: list[str] | None = None,
) -> pd.DataFrame:
    """Searches for a cohort of patients' demographic data within a date range.

    Args:
    ----
        patlist: List of patient IDs to search for.
        pat2vec_obj: The main pat2vec object with a configured cohort searcher.
        start_year: Start year for the search.
        start_month: Start month for the search.
        start_day: Start day for the search.
        end_year: End year for the search.
        end_month: End month for the search.
        end_day: End day for the search.
        additional_filters: List of additional filter strings to append to
            the search query.

    Returns:
    -------
        A DataFrame containing the demographic data for the specified cohort.

    Raises:
    ------
        ValueError: If `pat2vec_obj` is not provided.

    """
    search_string = f"updatetime:[{start_year}-{start_month}-{start_day} TO {end_year}-{end_month}-{end_day}]"

    if additional_filters:
        search_string += " " + " ".join(additional_filters)

    logger.info(f"search_string: {search_string}")

    return pat2vec_obj.cohort_searcher_with_terms_and_search(
        index_name=resolve_index_name("get_demo", fallback="epr_documents"),
        fields_list=[
            "client_idcode",
            "client_firstname",
            "client_lastname",
            "client_dob",
            "client_gendercode",
            "client_racecode",
            "client_deceaseddtm",
            "updatetime",
        ],
        term_name=pat2vec_obj.config_obj.client_idcode_term_name,
        entered_list=patlist,
        search_string=search_string,
    )


# start_year = '1995'
# start_month = '01'
# start_day = '01'
# end_year = '2024'
# end_month = '01'
# end_day = '01'

# additional_filters = ["AND client_dob: {now-18y TO *}"]

# demo_df = search_cohort(patlist, start_year, start_month, start_day, end_year, end_month, end_day, additional_filters)


def get_all_patient_list(config_obj: Any) -> list[str]:
    """Retrieves a list of all patient IDs based on the provided configuration.

    This function attempts to get the patient list in the following order:
    1. Directly from `config_obj.all_patient_list` if it's set.
    2. From a CSV file specified by `config_obj.all_patient_list_path`,
       using the column specified by `config_obj.all_patient_list_column`.
    3. By listing CSV files in the directory specified by
       `config_obj.pre_document_batch_path` and extracting IDs from filenames.

    Args:
    ----
        config_obj: A configuration object containing patient list settings.

    Returns:
    -------
        A list of patient IDs (strings).

    """
    if config_obj.all_patient_list:
        logger.info("Using patient list from config_obj.all_patient_list.")
        return config_obj.all_patient_list

    if config_obj.all_patient_list_path:
        logger.info(
            f"Loading patient list from CSV: {config_obj.all_patient_list_path}",
        )
        try:
            df = pd.read_csv(config_obj.all_patient_list_path)
            if config_obj.all_patient_list_column in df.columns:
                return df[config_obj.all_patient_list_column].astype(str).tolist()
            logger.warning(
                f"Column '{config_obj.all_patient_list_column}' not found in {config_obj.all_patient_list_path}. Falling back to directory scan.",
            )
        except FileNotFoundError:
            logger.warning(
                f"Patient list CSV not found at {config_obj.all_patient_list_path}. Falling back to directory scan.",
            )
        except Exception as e:
            logger.error(
                f"Error reading patient list CSV at {config_obj.all_patient_list_path}: {e}. Falling back to directory scan.",
            )

    if config_obj.pre_document_batch_path and os.path.isdir(
        config_obj.pre_document_batch_path,
    ):
        logger.info(
            f"Scanning directory for patient files: {config_obj.pre_document_batch_path}",
        )
        patient_ids = []
        for entry in os.listdir(config_obj.pre_document_batch_path):
            if entry.endswith(".csv"):
                patient_ids.append(os.path.splitext(entry)[0])
        return patient_ids

    logger.warning(
        "No patient list found in config, CSV path, or batch directory. Returning empty list.",
    )
    return []
