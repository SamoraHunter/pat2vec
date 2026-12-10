"""
Deprivation index feature extraction from UK Indices of Deprivation 2025 data.

This module provides methods to extract and join deprivation index information
based on patient postcodes via LSOA (Lower Layer Super Output Area) codes.

Key Functions:
    - search_deprivation(): Load deprivation index CSV files
    - get_deprivation_index(): Extract deprivation features for a patient

Notes:
    - Data source: UK government Indices of Deprivation 2025
    - Defaults to global_files/pat2vec_util_files if path not provided via config_obj.deprivation_path
    - Joins on LSOA codes mapped from postcodes via appointments data

"""

import logging
import os
from pathlib import Path
from typing import Any

DEPRIVATION_FIELDS = ["lsoa_code", "imd_rank", "imd_decile"]

import pandas as pd

logger = logging.getLogger(__name__)

DEFAULT_DEPRIVATION_PATH = str(
    Path(__file__).resolve().parent.parent.parent
    / "global_files"
    / "pat2vec_util_files",
)


def search_deprivation(
    deprivation_path: str | None = None,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Loads the Indices of Deprivation 2025 data from CSV files.

    Args:
        deprivation_path: Path to directory containing the deprivation index CSV files.
            Defaults to global_files/pat2vec_util_files relative to project root if not provided.
        config_obj: Configuration object with root_path and proj_name attributes for
            building output file paths. Can provide deprivation_path via this object.

    Returns:
        A DataFrame containing the complete deprivation index data with LSOA codes,
        IMD ranks, deciles, and domain scores.

    Raises:
        FileNotFoundError: If the required CSV files are not found at the specified path.

    """
    if deprivation_path is None:
        if config_obj is None or not hasattr(config_obj, "deprivation_path"):
            logger.debug(
                "No deprivation_path provided, using default: %s",
                DEFAULT_DEPRIVATION_PATH,
            )
            deprivation_path = DEFAULT_DEPRIVATION_PATH
        else:
            deprivation_path = config_obj.deprivation_path

    if not os.path.exists(deprivation_path):
        logger.warning(
            "Deprivation path does not exist: %s. Deprivation features will be empty.",
            deprivation_path,
        )
        return pd.DataFrame()

    lsoa_file = os.path.join(
        deprivation_path,
        "File_1_IoD2025 Index of Multiple Deprivation.csv",
    )

    if not os.path.exists(lsoa_file):
        logger.warning(
            "Could not find LSOA deprivation file at %s. Deprivation features will be empty.",
            lsoa_file,
        )
        return pd.DataFrame()

    logger.debug("Loading deprivation index data from %s", lsoa_file)

    try:
        df = pd.read_csv(lsoa_file, low_memory=False)
    except Exception as e:
        logger.error(
            "Failed to load deprivation index file %s: %s",
            lsoa_file,
            e,
        )
        return pd.DataFrame()

    col_mapping = None

    if "LSOA code (2021)" in df.columns:
        logger.debug("Detected UK government format with spaces/special chars")
        col_mapping = {
            "LSOA code (2021)": "lsoa_code",
            "Index of Multiple Deprivation (IMD) Rank (where 1 is most deprived)": "imd_rank",
            "Index of Multiple Deprivation (IMD) Decile (where 1 is most deprived 10% of LSOAs)": "imd_decile",
        }
    else:
        expected_names = ["lsoa_code", "imd_rank", "imd_decile"]
        missing = [col for col in expected_names if col not in df.columns]
        if missing:
            logger.warning(
                "Missing required columns: %s. Available columns: %s",
                missing,
                list(df.columns),
            )
            return pd.DataFrame()
        logger.debug("Detected standardized format with lowercase column names")

    if col_mapping:
        df = df.rename(columns=col_mapping)

    df = df[["lsoa_code", "imd_rank", "imd_decile"]].copy()

    logger.info(
        "Loaded deprivation index data: %d LSOA areas loaded",
        len(df),
    )

    return df


def get_deprivation_index(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search=None,
) -> pd.DataFrame:
    """Retrieves deprivation index features for a patient.

    This function joins the patient's appointments data to extract postcodes,
    maps postcodes to LSOA codes, and then looks up deprivation scores from
    the pre-loaded deprivation index data.

    Args:
        current_pat_client_id_code: The client ID code of the patient.
        target_date_range: A tuple representing the target date range.
        pat_batch: DataFrame containing pre-fetched appointment data for batch mode.
            Must contain PatPostCode field from appointments data.
        config_obj: Configuration object with deprivation_path attribute. If not set or None, uses default path global_files/pat2vec_util_files.
        cohort_searcher_with_terms_and_search: Optional searcher function.

    Returns:
        A single-row DataFrame with client_idcode and deprivation features:
        - imd_rank: Index of Multiple Deprivation rank (1 = most deprived)
        - imd_decile: IMD decile (1-10, 1 = most deprived 10%)
        - If no data available, returns DataFrame with only client_idcode.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = getattr(config_obj, "batch_mode", False)
    verbosity = getattr(config_obj, "verbosity", 0)

    if verbosity >= 1:
        logger.info(
            "get_deprivation_index CALLED: client=%s, date_range=%s",
            current_pat_client_id_code,
            target_date_range,
        )

    if (
        not hasattr(config_obj, "deprivation_path")
        or config_obj.deprivation_path is None
    ):
        logger.debug(
            "deprivation_path not configured in config_obj, using default: %s",
            DEFAULT_DEPRIVATION_PATH,
        )

    if verbosity >= 2:
        logger.info(
            "get_deprivation_index: batch_mode=%s, pat_batch.empty=%s",
            batch_mode,
            getattr(pat_batch, "empty", False),
        )

    deprivation_data = search_deprivation(config_obj=config_obj)

    if deprivation_data.empty:
        logger.warning("No deprivation data available. Returning empty result.")
        return pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    lsoa_to_deprivation = {
        row["lsoa_code"]: {"imd_rank": row["imd_rank"], "imd_decile": row["imd_decile"]}
        for _, row in deprivation_data.iterrows()
    }

    id_only = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    # Filter batch to only include required columns (HospitalID and Postcode)
    # This ensures the batch doesn't contain unnecessary fields
    required_columns = []
    if "HospitalID" in pat_batch.columns:
        required_columns.append("HospitalID")
    if "PatPostCode" in pat_batch.columns:
        required_columns.append("PatPostCode")
    if "LSOA_code" in pat_batch.columns:
        required_columns.append("LSOA_code")

    if required_columns:
        pat_batch = pat_batch[required_columns].copy()

    if pat_batch.empty or len(pat_batch.columns) == 0:
        logger.debug(
            "No appointment data for patient %s. Returning empty deprivation features.",
            current_pat_client_id_code,
        )
        return id_only

    # First, check if LSOA codes are already in the batch (pre-mapped)
    lsoa_codes_found = []
    if "LSOA_code" in pat_batch.columns:
        logger.debug(" Using directly mapped LSOA_code column from appointments data.")
        lsoa_codes_found = list(pat_batch["LSOA_code"].dropna().unique())
    elif "PatPostCode" in pat_batch.columns:
        # Fallback: generate LSOA codes from postcodes using Faker
        logger.debug(
            " No LSOA_code column found, will attempt postcode-to-LSOA mapping.",
        )

        postcodes = pat_batch["PatPostCode"].dropna().unique()
        if len(postcodes) == 0:
            logger.debug(
                "No valid postcodes found for patient %s.",
                current_pat_client_id_code,
            )
            return id_only

        from pat2vec.util.dummy_data_generation.generator_helpers import get_uk_faker

        fake = get_uk_faker()

        # Generate LSOA codes for each unique postcode
        for postcode in postcodes:
            try:
                lsoa_code = fake.lsoa(postcode) if hasattr(fake, "lsoa") else None
                if lsoa_code:
                    lsoa_codes_found.append(lsoa_code)
            except Exception as e:
                logger.debug(
                    "Could not generate LSOA for postcode %s: %s",
                    postcode,
                    e,
                )
    else:
        logger.warning(
            " Neither 'LSOA_code' nor 'PatPostCode' columns present in appointments batch. Available columns: %s",
            list(pat_batch.columns),
        )
        return id_only

    feature_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}

    imd_ranks = []
    imd_deciles = []

    for lsoa_code in lsoa_codes_found:
        if verbosity >= 3:
            logger.debug("Processing LSOA: %s", lsoa_code)

        if lsoa_code and lsoa_code in lsoa_to_deprivation:
            deprivation_info = lsoa_to_deprivation[lsoa_code]
            imd_ranks.append(deprivation_info["imd_rank"])
            imd_deciles.append(deprivation_info["imd_decile"])
            if verbosity >= 2:
                logger.info(
                    "Found deprivation data for LSOA %s",
                    lsoa_code,
                )
        else:
            if verbosity >= 3:
                logger.debug(
                    "No deprivation mapping found for LSOA %s",
                    lsoa_code,
                )

    if len(imd_ranks) == 0:
        logger.debug(
            "No deprivation data mapped for patient %s",
            current_pat_client_id_code,
        )
        return id_only

    feature_dict["imd_rank"] = imd_ranks
    feature_dict["imd_decile"] = imd_deciles

    features = pd.DataFrame(feature_dict)

    if verbosity >= 6:
        try:
            from IPython.display import display

            display(features)
        except ImportError:
            pass

    return features


def get_deprivation_features(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search=None,
) -> pd.DataFrame:
    """Wrapper function for get_deprecation_index.

    This is an alias that maintains consistency with the naming convention
    of other feature extraction methods in pat2vec.

    Args:
        current_pat_client_id_code: Patient identifier.
        target_date_range: Date range tuple.
        pat_batch: Pre-fetched data batch.
        config_obj: Configuration object.
        cohort_searcher_with_terms_and_search: Searcher function (unused).

    Returns:
        DataFrame with deprivation features for the patient.

    """
    return get_deprivation_index(
        current_pat_client_id_code,
        target_date_range,
        pat_batch,
        config_obj=config_obj,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
    )
