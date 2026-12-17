import logging
import os
import pickle
import random
import re
from collections import Counter
from typing import Any

_logger = logging.getLogger(__name__)

import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.feature_extraction.text import CountVectorizer

from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.elasticsearch_methods import check_patients_existence
from pat2vec.util.testing_helpers import read_test_data


def extract_treatment_id_list_from_docs(config_obj: Any) -> list[str]:
    """Retrieves a list of unique client IDs from a treatment document.

    This function reads a CSV or XLSX file specified in the configuration,
    identifies the column containing patient IDs (either explicitly or via
    auto-detection), and returns a list of unique IDs. It can also sample
    the document to a smaller size if configured.

    Args:
    ----
        config_obj: A configuration object containing parameters like
            `treatment_doc_filename`, `patient_id_column_name`, and
            `sample_treatment_docs`.

    Returns:
    -------
        A list of unique client IDs from the treatment document.

    Raises:
    ------
        ValueError: If the file format is not CSV or XLSX.

    """
    random.seed(config_obj.random_seed_val)
    np.random.seed(config_obj.random_seed_val)

    # Determine the path to the treatment document
    # Priority 1: Check inside the project's root_path
    treatment_doc_path = None
    if hasattr(config_obj, "root_path") and config_obj.root_path:
        potential_path = os.path.join(
            config_obj.root_path,
            config_obj.treatment_doc_filename,
        )
        if os.path.exists(potential_path):
            treatment_doc_path = potential_path

    # Priority 2: Check the path as provided (relative to CWD or absolute)
    if treatment_doc_path is None:
        if os.path.exists(config_obj.treatment_doc_filename):
            treatment_doc_path = config_obj.treatment_doc_filename

    # Priority 3: Check test_data_path if testing
    if (
        treatment_doc_path is None
        and config_obj.testing
        and hasattr(config_obj, "test_data_path")
        and config_obj.test_data_path
    ):
        if os.path.exists(config_obj.test_data_path):
            if config_obj.verbosity > 0:
                _logger.debug(
                    f"Info: Using test_data_path: {config_obj.test_data_path}",
                )
            treatment_doc_path = config_obj.test_data_path

    if treatment_doc_path is None:
        if config_obj.verbosity > 0:
            _logger.warning(
                f"Warning: Treatment document not found. Checked project root and CWD for '{config_obj.treatment_doc_filename}'. Returning empty list.",
            )
        return []

    # Determine the file format based on the file extension
    file_extension = treatment_doc_path.split(".")[-1].lower()

    # Read the treatment document into a pandas DataFrame based on the file format
    if file_extension == "csv":
        docs = pd.read_csv(treatment_doc_path)
    elif file_extension in ["xlsx", "xls"]:
        docs = pd.read_excel(treatment_doc_path)
    else:
        msg = f"Unsupported file format: {file_extension}. Please provide a CSV or XLSX file."
        raise ValueError(
            msg,
        )

    # If patient_id_column_name is 'auto', use regex to find the most likely column
    if config_obj.patient_id_column_name == "auto":
        legacy_id_columns = ["client_idcode"]
        epic_id_columns = [
            "document_PatientDurableKey",
            "activity_PatientDurableKey",
            "patient_DurableKey",
        ]

        all_expected_id_columns = legacy_id_columns + epic_id_columns

        for col in all_expected_id_columns:
            if col in docs.columns:
                config_obj.patient_id_column_name = col
                if config_obj.verbosity > 0:
                    _logger.debug(
                        f"Auto-detected patient ID column: {col} (exact match)",
                    )
                break

        if config_obj.patient_id_column_name == "auto":
            sample_id_patterns = [r"P\d{6}", r"V\d{6}"]

            best_match_column = None
            max_matches = 0
            for column in docs.columns:
                column_matches = sum(
                    docs[column]
                    .astype(str)
                    .str.contains("|".join(sample_id_patterns), na=False),
                )
                if column_matches > max_matches:
                    max_matches = column_matches
                    best_match_column = column

            if best_match_column is not None:
                if config_obj.verbosity > 2:
                    _logger.debug("best_match_column: %s", best_match_column)
                config_obj.patient_id_column_name = best_match_column
            elif config_obj.verbosity > 2:
                _logger.debug(
                    "best_match_column: None, attempting default client_idcode",
                )
            config_obj.patient_id_column_name = "client_idcode"

    # Fallback: If patient_id_column_name is still not in docs.columns (e.g., when explicitly set but file has different column),
    # try auto-detection to find a matching column
    if config_obj.patient_id_column_name not in docs.columns:
        legacy_id_columns = ["client_idcode"]
        epic_id_columns = [
            "document_PatientDurableKey",
            "activity_PatientDurableKey",
            "patient_DurableKey",
        ]

        all_expected_id_columns = legacy_id_columns + epic_id_columns

        for col in all_expected_id_columns:
            if col in docs.columns:
                config_obj.patient_id_column_name = col
                if config_obj.verbosity > 0:
                    _logger.debug(
                        f"Auto-detected patient ID column: {col} (fallback match)",
                    )
                break

        # If still not found, try pattern matching
        if config_obj.patient_id_column_name not in docs.columns:
            sample_id_patterns = [r"P\d{6}", r"V\d{6}"]

            best_match_column = None
            max_matches = 0
            for column in docs.columns:
                column_matches = sum(
                    docs[column]
                    .astype(str)
                    .str.contains("|".join(sample_id_patterns), na=False),
                )
                if column_matches > max_matches:
                    max_matches = column_matches
                    best_match_column = column

            if best_match_column is not None:
                config_obj.patient_id_column_name = best_match_column
                if config_obj.verbosity > 2:
                    _logger.debug("best_match_column: %s", best_match_column)

    # drop the nan in column
    docs = docs.dropna(subset=[config_obj.patient_id_column_name])

    if config_obj.sample_treatment_docs > 0:
        # Determine the number of samples by taking the smaller of the requested
        # number and the total number of available rows.
        n_samples = min(config_obj.sample_treatment_docs, len(docs))

        if config_obj.verbosity >= 1:
            _logger.info(
                f"Sampling {n_samples} of {len(docs)} available treatment docs.",
            )

        # Safely sample the DataFrame.
        docs = docs.sample(n_samples)

    # Warn if patient list is empty after loading
    if docs.empty:
        _logger.warning(
            f"File '{treatment_doc_path}' contains only headers with no data rows. "
            "The system will fall back to default test data for processing.",
        )

    # Extract the unique client IDs from the document
    return list(docs[config_obj.patient_id_column_name].unique())


def generate_control_list(
    treatment_client_id_list: list[str],
    treatment_control_ratio_n: int,
    control_list_path: str = "control_list.pkl",
    all_epr_patient_list_path: str = "none",
    verbosity: int = 0,
) -> list[str]:
    """Generates and saves a list of control patients.

    This function creates a control group by taking a master list of all
    patient IDs, removing the IDs from the provided treatment list, and then
    randomly sampling from the remaining pool. The size of the control group
    is determined by the size of the treatment group and the specified ratio.
    The resulting list of control IDs is saved to a pickle file.

    Args:
    ----
        treatment_client_id_list: A list of client IDs for the treatment group.
        treatment_control_ratio_n: The desired ratio of control patients to
            treatment patients (e.g., 2 for a 2:1 ratio).
        control_list_path: The file path to save the generated control list pickle file.
        all_epr_patient_list_path: The file path to the CSV containing all possible
            patient IDs.
        verbosity: The level of verbosity for logging.

    Returns:
    -------
        A list of client IDs for the generated control group.

    """
    random.seed(42)

    # Get control docs default 1:1

    all_idcodes = pd.read_csv(all_epr_patient_list_path)["client_idcode"]
    # all_idcodes = pd.read_csv('/path/to/your/all_client_idcodes.csv')['client_idcode']

    full_control_client_id_list = list(set(all_idcodes) - set(treatment_client_id_list))
    full_control_client_id_list.sort()  # ensure sort for repeatability

    n_treatments = len(treatment_client_id_list) * treatment_control_ratio_n
    if verbosity > 0:
        _logger.info(f"{n_treatments} selected as controls")

    treatment_control_sample = pd.DataFrame(full_control_client_id_list).sample(
        n_treatments,
        random_state=42,
    )[0]
    all_patient_list_control = list(treatment_control_sample.values)

    with open(control_list_path, "wb") as f:
        pickle.dump(all_patient_list_control, f)

    if verbosity > 0:
        _logger.debug(
            "all_patient_list_control[:10]: %s",
            all_patient_list_control[:10],
        )

    return all_patient_list_control


def sanitize_hospital_ids(hospital_ids: list[str], config_obj: Any) -> list[str]:
    """Sanitizes a list of hospital IDs by converting them to uppercase.

    This function iterates through a list of hospital IDs, converts each to
    uppercase, and provides warnings if the IDs do not conform to the expected
    format (e.g., one letter followed by six digits).

    Args:
    ----
        hospital_ids: A list of hospital IDs to be sanitized.
        config_obj: A configuration object containing the `verbosity` and
            `sanitize_pat_list` flags.

    Returns:
    -------
        The sanitized list of hospital IDs.

    """
    valid_format = re.compile(
        r"^[A-Z]\d{6}$",
    )  # Regular expression for one uppercase letter followed by 6 digits
    valid_count = 0
    uppercase_warning_count = 0
    digit_warning_count = 0
    changes_made = 0

    # Debug and warnings before sanitization
    for hospital_id in hospital_ids:
        h_id_str = str(hospital_id)
        if valid_format.match(h_id_str):
            valid_count += 1
        else:
            if not re.match(r"^[A-Z]", h_id_str):
                uppercase_warning_count += 1
            if not re.match(r"^\d{6}$", h_id_str[1:]):
                digit_warning_count += 1

    if config_obj.verbosity > 0:
        _logger.debug(
            f"Debug: Number of hospital IDs conforming to the format before sanitization: {valid_count}",
        )

    if (
        config_obj.verbosity > 1
    ):  # Only print detailed warnings at a higher verbosity level
        if uppercase_warning_count > 0:
            _logger.warning(
                f"Warning: Number of hospital IDs that do not start with an uppercase letter: {uppercase_warning_count}",
            )

        if digit_warning_count > 0:
            _logger.warning(
                f"Warning: Number of hospital IDs that do not have exactly 6 digits following the letter: {digit_warning_count}",
            )

    if config_obj.sanitize_pat_list:
        sanitized_list = []
        for hospital_id in hospital_ids:
            h_id_str = str(hospital_id)
            if re.match(r"^[a-zA-Z]\d{6}$", h_id_str):
                new_id = h_id_str.upper()
            else:
                new_id = h_id_str
            if new_id != hospital_id:
                changes_made += 1
            sanitized_list.append(new_id)

        # After sanitization
        if config_obj.verbosity > 0:
            _logger.info(
                f"Info: Number of hospital IDs changed to uppercase: {changes_made}",
            )

        # Warning on irregular number of digits after sanitization
        irregular_count = sum(len(hospital_id) != 7 for hospital_id in sanitized_list)
        if irregular_count > 0 and config_obj.verbosity > 1:
            _logger.warning(
                f"Warning: Number of hospital IDs that do not have exactly 7 characters: {irregular_count}",
            )

        # Assuming all_patient_list should be returned or assigned
        return sanitized_list
    return hospital_ids


def get_all_patients_list(config_obj: Any) -> list[str]:
    """Extracts and prepares the final list of all patient IDs for the pipeline.

    This function serves as the main entry point for generating the patient cohort.
    It orchestrates several steps:

    1.  Extracts the initial list of patient IDs, either from a treatment document,
        an individual patient window (IPW) DataFrame, or a test data file.
    2.  If `use_controls` is enabled in the config, it generates a corresponding
        list of control patient IDs and appends them to the main list.
    3.  Sanitizes the final list of IDs (e.g., converts to uppercase).
    4.  Optionally samples the final list down to a smaller size if
        `sample_treatment_docs` is configured.

    Args:
    ----
        config_obj: The main configuration object containing all necessary
            parameters.

    Returns:
    -------
        A list of all patient IDs to be processed by the pipeline.

    Raises:
    ------
        ValueError: If required configuration parameters are missing (e.g.,
            `test_data_path` in testing mode).

    """
    is_static_test = config_obj.testing and not getattr(
        config_obj,
        "testing_elastic",
        False,
    )

    if config_obj.individual_patient_window:
        if config_obj.verbosity > 0:
            _logger.info("Using patient list from individual_patient_window_df")

        ipw_df = config_obj.individual_patient_window_df
        id_column = config_obj.individual_patient_id_column_name

        if ipw_df is None or id_column is None:
            msg = "For individual_patient_window, both 'individual_patient_window_df' and 'individual_patient_id_column_name' must be provided in config."
            raise ValueError(
                msg,
            )

        if id_column not in ipw_df.columns:
            msg = f"Column '{id_column}' not found in individual_patient_window_df."
            raise ValueError(
                msg,
            )

        patient_ids = ipw_df[id_column].unique().tolist()

    elif not is_static_test:  # Covers live mode and testing_elastic mode
        patient_ids = extract_treatment_id_list_from_docs(config_obj)

        # Fallback for testing_elastic: if generated file is missing, try static test data
        if not patient_ids and getattr(config_obj, "testing_elastic", False):
            fallback_path = None
            if (
                hasattr(config_obj, "test_data_path")
                and config_obj.test_data_path
                and os.path.exists(config_obj.test_data_path)
            ):
                fallback_path = config_obj.test_data_path
            elif os.path.exists("test_files/treatment_docs.csv"):
                fallback_path = "test_files/treatment_docs.csv"
            elif os.path.exists("../test_files/treatment_docs.csv"):
                fallback_path = "../test_files/treatment_docs.csv"

            if fallback_path:
                _logger.info(
                    f"Info: Treatment docs not found. Falling back to static test data: {fallback_path}",
                )
                test_df = read_test_data(fallback_path)
                if test_df is not None and "client_idcode" in test_df.columns:
                    patient_ids = test_df["client_idcode"]
                    config_obj.patient_id_column_name = "client_idcode"

    else:  # This is now only for static testing
        if not hasattr(config_obj, "test_data_path") or not config_obj.test_data_path:
            msg = "In testing mode, 'test_data_path' must be set in the config object."
            raise ValueError(
                msg,
            )

        test_df = read_test_data(config_obj.test_data_path)

        if test_df is not None and "client_idcode" in test_df.columns:
            patient_ids = test_df["client_idcode"]
        else:
            # Return an empty Series if file is not found or malformed
            patient_ids = pd.Series([])

    all_patient_list = patient_ids.copy()

    all_patient_list = (
        pd.Series(all_patient_list, dtype=object).dropna().astype(str).to_list()
    )

    all_epr_patient_list_path = config_obj.all_epr_patient_list_path

    if config_obj.use_controls:
        control_ids = generate_control_list(
            treatment_client_id_list=patient_ids,
            treatment_control_ratio_n=config_obj.treatment_control_ratio_n,
            control_list_path=config_obj.control_list_path,
            verbosity=config_obj.verbosity,
            all_epr_patient_list_path=all_epr_patient_list_path,
        )
        all_patient_list.extend(control_ids)

    all_patient_list = sanitize_hospital_ids(
        hospital_ids=all_patient_list,
        config_obj=config_obj,
    )

    # Validate patient existence in Elasticsearch (Live mode or Elastic Testing mode)
    should_check = getattr(config_obj, "check_patient_existence", True)
    is_live_or_elastic_test = not config_obj.testing or getattr(
        config_obj,
        "testing_elastic",
        False,
    )
    if is_live_or_elastic_test and should_check:
        if config_obj.verbosity > 0:
            _logger.info(
                "Verifying patient existence in Elasticsearch based on enabled data sources...",
            )

        # Determine the term name for the ID field, defaulting to client_idcode.keyword
        id_field_term = getattr(
            config_obj,
            "client_idcode_term_name",
            "client_idcode.keyword",
        )

        # Construct indices to check based on enabled main_options
        indices_to_check = []
        seen_indices = set()
        options = config_obj.main_options

        def add_index(index, field):
            if (index, field) not in seen_indices:
                indices_to_check.append((index, field))
                seen_indices.add((index, field))

        # EPR Documents (annotations, demo)
        if options.get("annotations", False) or options.get("demo", False):
            add_index(
                resolve_index_name("get_demo", fallback="epr_documents"),
                id_field_term,
            )

        # Appointments
        if options.get("appointments", False):
            appointments_index = resolve_index_name(
                "get_appointments",
                fallback="pims_apps*",
            )
            add_index(appointments_index, "HospitalID")
            add_index(appointments_index, "HospitalID.keyword")

        # Basic Observations (bloods, textual_obs, covid)
        if (
            options.get("bloods", False)
            or options.get("textual_obs", False)
            or options.get("covid", False)
        ):
            add_index(
                resolve_index_name(
                    "get_current_pat_bloods",
                    fallback="basic_observations",
                ),
                id_field_term,
            )

        # Observations (bmi, news, smoking, etc.)
        obs_keys = [
            "bmi",
            "core_02",
            "bed",
            "vte_status",
            "hosp_site",
            "core_resus",
            "news",
            "smoking",
            "annotations_mrc",
            "annotations_reports",
        ]
        if any(options.get(k, False) for k in obs_keys):
            for obs_key in (
                "get_bed",
                "get_bmi_features",
                "get_core_02",
                "get_core_resus",
                "get_current_pat_obs",
                "get_hosp_site",
                "get_news",
                "get_smoking",
                "get_vte_status",
            ):
                add_index(
                    resolve_index_name(obs_key, fallback="observations"),
                    id_field_term,
                )

        # Orders (drugs, diagnostics)
        if options.get("drugs", False) or options.get("diagnostics", False):
            for order_key in (
                "get_current_pat_diagnostics",
                "get_current_pat_drugs",
            ):
                add_index(
                    resolve_index_name(order_key, fallback="order"),
                    id_field_term,
                )

        # Ascribe Translog - include in existence check when option is enabled
        # NHS numbers are stored in 'nhsnumber' field in this index
        if options.get("ascribe_translog", False):
            add_index(
                resolve_index_name(
                    "get_ascribe_translog",
                    fallback="ascribe_translog",
                ),
                "nhsnumber.keyword",
            )

        # Epic Indices (standardize ID field to document_PatientDurableKey)
        epic_id_field = "document_PatientDurableKey"
        if id_field_term.endswith(".keyword"):
            epic_id_field += ".keyword"

        epic_options = [
            "epic_encounters",
            "epic_clinical_notes",
            "epic_medical_history",
            "epic_orders",
            "epic_lab_results",
            "epic_patients",
            "epic_imaging_reports",
            "epic_clinical_notes_appointments",
        ]

        for opt in epic_options:
            if options.get(opt, False):
                idx_name = resolve_index_name(f"get_{opt}", fallback=opt)
                add_index(idx_name, epic_id_field)
                # Some Epic tables might use standard client_idcode mapping
                if opt == "epic_patients":
                    add_index(idx_name, id_field_term)

        # Default fallback if nothing specific is enabled
        if not indices_to_check:
            if config_obj.verbosity > 0:
                _logger.info(
                    "No specific data sources enabled for existence check. Defaulting to epr_documents.",
                )
            add_index(
                resolve_index_name("get_demo", fallback="epr_documents"),
                id_field_term,
            )

        if config_obj.verbosity > 0:
            _logger.debug(
                f"Checking patient existence against indices: {indices_to_check}",
            )

        valid_patients = check_patients_existence(
            all_patient_list,
            index_name=indices_to_check,
        )

        # Fallback: If 0 patients found and using .keyword, try base field (test schema handling)
        if (
            not valid_patients
            and len(all_patient_list) > 0
            and id_field_term.endswith(".keyword")
        ):
            fallback_field = id_field_term.replace(".keyword", "")
            if config_obj.verbosity > 0:
                _logger.warning(
                    f"Warning: No patients found with {id_field_term}. Retrying with fallback field: {fallback_field}",
                )

            indices_fallback = [
                (idx, field.replace(".keyword", "")) for idx, field in indices_to_check
            ]

            valid_patients = check_patients_existence(
                all_patient_list,
                index_name=indices_fallback,
            )

        missing_count = len(all_patient_list) - len(valid_patients)
        if missing_count > 0:
            _logger.warning(
                f"Warning: {missing_count} patients from the list were not found in Elasticsearch and will be skipped.",
            )
            if config_obj.verbosity > 1:
                _logger.debug(
                    f"Skipped IDs sample: {list(set(all_patient_list) - set(valid_patients))[:10]}",
                )

        all_patient_list = valid_patients

    try:
        analyze_client_codes(all_patient_list)
    except Exception as e:
        _logger.error("failed to analyze_client_codes")
        _logger.exception(e)

    if config_obj.sample_treatment_docs > 0:
        random.seed(config_obj.random_seed_val)
        np.random.seed(config_obj.random_seed_val)

        n_samples = min(config_obj.sample_treatment_docs, len(all_patient_list))

        if config_obj.verbosity >= 0:
            _logger.info(
                f"Sampling {n_samples} of {len(all_patient_list)} available treatment docs.",
            )

            # Safely sample the DataFrame.
            all_patient_list = (
                pd.Series(all_patient_list, dtype=object).sample(n_samples).to_list()
            )

            _logger.debug("all_patient_list size now: %d", len(all_patient_list))

    return all_patient_list


def analyze_client_codes(
    client_idcode_list: list[str],
    min_val: int = 3,
) -> dict[str, Any]:
    """Analyzes and clusters client ID codes based on their structure.

    This function separates a list of client IDs into valid and invalid groups
    based on a regex pattern (e.g., 'A123456'). It then uses KMeans clustering
    on the valid codes to identify potential subgroups based on their prefix and
    the sum of their digits.

    Args:
    ----
        client_idcode_list: A list of client ID codes to analyze.
        min_val: The minimum number of clusters to create. Defaults to 3.

    Returns:
    -------
        A dictionary containing 'valid_codes', 'invalid_codes', and 'clusters'.

    """
    # Step 1: Separate valid and invalid codes based on the expected pattern
    expected_pattern = r"^[A-Z]\d{6}$"
    valid_codes = [
        code for code in client_idcode_list if re.match(expected_pattern, code)
    ]
    invalid_codes = [
        code for code in client_idcode_list if not re.match(expected_pattern, code)
    ]

    # Display warnings for large numbers of invalid codes
    if len(invalid_codes) > len(client_idcode_list) * 0.0001:  # If >10% are invalid
        _logger.warning(
            f"Warning: invalid codes ({len(invalid_codes)} out of {len(client_idcode_list)})",
        )
        _logger.debug("Sample invalid codes: %s", invalid_codes[:15])

    # Step 2: Extract features for valid codes only if there are any
    def extract_features(code):
        prefix = code[0]  # First character
        digit_sum = sum(int(digit) for digit in code[1:])  # Sum of digits
        return f"{prefix}-{digit_sum}"  # Feature combining prefix and digit sum

    features = [extract_features(code) for code in valid_codes]

    # Vectorize the features for clustering only if there are valid features
    X = None
    cluster_dict = {}
    if features:
        vectorizer = CountVectorizer()
        X = vectorizer.fit_transform(features)

        # Perform clustering on valid codes
        n_clusters = min(
            min_val,
            len(valid_codes),
        )  # At most 3 clusters, or fewer if not enough codes
        if n_clusters > 1:
            kmeans = KMeans(n_clusters=n_clusters, random_state=42)
            clusters = kmeans.fit_predict(X)

            # Group codes by clusters
            cluster_dict = {}
            for i, label in enumerate(clusters):
                cluster_dict.setdefault(label, []).append(valid_codes[i])

            # Check cluster sizes
            cluster_sizes = Counter(clusters)

            _logger.info("\nDiscovered Clusters:")
            for cluster, codes in cluster_dict.items():
                _logger.debug("Cluster %d: %s", cluster, codes)
            _logger.debug("\nCluster sizes: %s", dict(cluster_sizes))
        else:
            cluster_dict = {0: valid_codes}
            _logger.info(
                "Insufficient valid codes for clustering. All valid codes grouped in a single cluster.",
            )
    else:
        if valid_codes:
            cluster_dict = {0: valid_codes}
            _logger.info(
                "No valid features to vectorize. All valid codes grouped in a single cluster.",
            )
        else:
            cluster_dict = {}

    # Step 3: Return results as a dictionary
    return {
        "valid_codes": valid_codes,
        "invalid_codes": invalid_codes,
        "clusters": cluster_dict,
    }


# # Example usage
# client_idcodes = ["A123456", "B654321", "Z000000", "INVALID1", "A12345"]  # Example input
# result = analyze_client_codes(client_idcodes)
# print("\nAnalysis Results:", result)
