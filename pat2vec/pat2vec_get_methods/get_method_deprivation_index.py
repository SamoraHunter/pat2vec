"""
Deprivation index feature extraction from UK Indices of Deprivation 2025 data.

Postcode and hospital ID are taken from the PIMS appointments index
(``pims_apps*``) - or from a pre-fetched batch in batch mode - and mapped to
LSOA codes using a postcode->LSOA map file when one is available. LSOA codes
are then joined to the IoD2025 Index of Multiple Deprivation file.

Key Functions:
    - search_deprivation(): Load the IoD2025 IMD CSV
    - get_deprivation_index(): Extract deprivation features for a patient

Notes:
    - Data source: UK government Indices of Deprivation 2025 (LSOA 2021 codes).
    - Deprivation file directory: ``config_obj.deprivation_path`` or
      ``global_files/pat2vec_util_files``.
    - Postcode map file: ``config_obj.postcode_to_lsoa_path``, else
      ``postcode_to_lsoa.csv`` in the deprivation / default directory. Any CSV
      with a postcode column (postcode, pcd, pcds, pcd7, pcd8) and an LSOA
      column (lsoa_code, lsoa21cd, lsoa21, lsoa11cd, lsoa11) works (e.g. ONSPD).
    - Only appointments up to the end of the target date window are used (no
      look-ahead). The most recent appointment that resolves to an IMD row wins.
    - Output is always a single row.

"""

import logging
import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import pandas as pd

from pat2vec.util.get_start_end_year_month import get_start_end_year_month

logger = logging.getLogger(__name__)

DEPRIVATION_FIELDS = ["lsoa_code", "imd_rank", "imd_decile"]
IMD_FILENAME = "File_1_IoD2025 Index of Multiple Deprivation.csv"
DEFAULT_POSTCODE_MAP_FILENAME = "postcode_to_lsoa.csv"

DEFAULT_DEPRIVATION_PATH = str(
    Path(__file__).resolve().parent.parent.parent
    / "global_files"
    / "pat2vec_util_files",
)

_POSTCODE_COLS = ["postcode", "pcd", "pcds", "pcd7", "pcd8"]
_LSOA_COLS = ["lsoa_code", "lsoa21cd", "lsoa21", "lsoa11cd", "lsoa11"]


def _normalize_postcode(postcode: Any) -> str | None:
    """Uppercase and strip all whitespace; None for missing values."""
    if postcode is None or (isinstance(postcode, float) and pd.isna(postcode)):
        return None
    out = "".join(str(postcode).split()).upper()
    return out or None


def _resolve_deprivation_path(
    deprivation_path: str | None,
    config_obj: Any | None,
) -> str:
    if deprivation_path:
        return deprivation_path
    cfg_path = getattr(config_obj, "deprivation_path", None) if config_obj else None
    if cfg_path:
        return cfg_path
    logger.debug("No deprivation_path set, using default: %s", DEFAULT_DEPRIVATION_PATH)
    return DEFAULT_DEPRIVATION_PATH


def search_deprivation(
    deprivation_path: str | None = None,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Loads the Indices of Deprivation 2025 IMD data.

    Args:
        deprivation_path: Directory containing the IMD CSV. Falls back to
            ``config_obj.deprivation_path`` and then the project default.
        config_obj: Optional configuration object.

    Returns:
        DataFrame with columns lsoa_code, imd_rank, imd_decile. Empty if the
        file is missing or malformed (a warning is logged).

    """
    deprivation_path = _resolve_deprivation_path(deprivation_path, config_obj)

    if not os.path.exists(deprivation_path):
        logger.warning(
            "Deprivation path does not exist: %s. Deprivation features will be empty.",
            deprivation_path,
        )
        return pd.DataFrame()

    lsoa_file = os.path.join(deprivation_path, IMD_FILENAME)
    if not os.path.exists(lsoa_file):
        logger.warning(
            "Could not find LSOA deprivation file at %s. Deprivation features will be empty.",
            lsoa_file,
        )
        return pd.DataFrame()

    try:
        df = pd.read_csv(lsoa_file, low_memory=False)
    except Exception as e:
        logger.error("Failed to load deprivation index file %s: %s", lsoa_file, e)
        return pd.DataFrame()

    if "LSOA code (2021)" in df.columns:
        df = df.rename(
            columns={
                "LSOA code (2021)": "lsoa_code",
                "Index of Multiple Deprivation (IMD) Rank (where 1 is most deprived)": "imd_rank",
                "Index of Multiple Deprivation (IMD) Decile (where 1 is most deprived 10% of LSOAs)": "imd_decile",
            },
        )

    missing = [c for c in DEPRIVATION_FIELDS if c not in df.columns]
    if missing:
        logger.warning(
            "Missing required columns: %s. Available columns: %s",
            missing,
            list(df.columns),
        )
        return pd.DataFrame()

    df = df[DEPRIVATION_FIELDS].copy()
    logger.info("Loaded deprivation index data: %d LSOA areas", len(df))
    return df


@lru_cache(maxsize=4)
def _load_imd_lookup(path: str, mtime: float) -> dict[str, tuple[Any, Any]]:
    """Cached lsoa_code -> (imd_rank, imd_decile). ``mtime`` busts the cache."""
    df = search_deprivation(deprivation_path=path)
    if df.empty:
        return {}
    return dict(
        zip(
            df["lsoa_code"],
            zip(df["imd_rank"], df["imd_decile"], strict=False),
            strict=False,
        ),
    )


@lru_cache(maxsize=4)
def _load_postcode_lookup(path: str, mtime: float) -> dict[str, str]:
    """Cached normalised postcode -> LSOA code from a map CSV (ONSPD-style ok)."""
    wanted = {c.lower() for c in _POSTCODE_COLS + _LSOA_COLS}
    try:
        df = pd.read_csv(
            path,
            usecols=lambda c: str(c).strip().lower() in wanted,
            dtype=str,
            low_memory=False,
        )
    except Exception as e:
        logger.error("Failed to load postcode-to-LSOA mapping %s: %s", path, e)
        return {}

    df.columns = [str(c).strip().lower() for c in df.columns]
    lsoa_col = next((c for c in _LSOA_COLS if c in df.columns), None)
    pc_cols = [c for c in _POSTCODE_COLS if c in df.columns]
    if lsoa_col is None or not pc_cols:
        logger.warning(
            "Postcode map %s needs a postcode column %s and an LSOA column %s; found %s",
            path,
            _POSTCODE_COLS,
            _LSOA_COLS,
            list(df.columns),
        )
        return {}

    lookup: dict[str, str] = {}
    lsoa = df[lsoa_col]
    for pc_col in pc_cols:
        norm = df[pc_col].str.replace(r"\s+", "", regex=True).str.upper()
        valid = norm.notna() & lsoa.notna()
        lookup.update(zip(norm[valid], lsoa[valid], strict=False))
    logger.debug("Loaded %d postcode->LSOA mappings from %s", len(lookup), path)
    return lookup


def _find_postcode_map(config_obj: Any, deprivation_dir: str) -> str | None:
    """Locate a postcode->LSOA map file, or None if unavailable."""
    configured = getattr(config_obj, "postcode_to_lsoa_path", None)
    if configured:
        if os.path.exists(configured):
            return configured
        logger.warning("postcode_to_lsoa_path not found: %s", configured)
        return None
    for directory in (deprivation_dir, DEFAULT_DEPRIVATION_PATH):
        candidate = os.path.join(directory, DEFAULT_POSTCODE_MAP_FILENAME)
        if os.path.exists(candidate):
            return candidate
    return None


def _prepare_rows(
    raw: pd.DataFrame,
    client_id: str,
    time_field: str,
    target_date_range: tuple,
    config_obj: Any,
) -> pd.DataFrame:
    """Restrict to this patient and to rows up to window end; newest first."""
    if raw is None or raw.empty:
        return pd.DataFrame()

    raw = raw.loc[:, ~raw.columns.duplicated()].copy()

    for id_col in ("client_idcode", "HospitalID"):
        if id_col in raw.columns:
            raw = raw[raw[id_col] == client_id]
            break

    keep = [c for c in ("PatPostCode", "LSOA_code", time_field) if c in raw.columns]
    if not keep or raw.empty:
        return pd.DataFrame()
    raw = raw[keep].copy()

    if time_field in raw.columns:
        _, _, end_year, end_month, _, end_day = get_start_end_year_month(
            target_date_range,
            config_obj=config_obj,
        )
        window_end = pd.Timestamp(
            year=int(end_year),
            month=int(end_month),
            day=int(end_day),
            tz="UTC",
        ) + pd.Timedelta(days=1)
        times = pd.to_datetime(raw[time_field], errors="coerce", utc=True)
        raw = raw[times.isna() | (times < window_end)]
        times = times.loc[raw.index]
        raw = raw.assign(_t=times).sort_values(
            "_t",
            ascending=False,
            na_position="last",
        )

    return raw


def get_deprivation_index(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search=None,
) -> pd.DataFrame:
    """Retrieves deprivation index features for a patient.

    Gets HospitalID and PatPostCode from the PIMS appointments index (or from
    ``pat_batch`` in batch mode), maps postcodes to LSOA codes using the map
    file if available (or uses a pre-mapped ``LSOA_code`` column), and looks up
    IMD rank/decile.

    Args:
        current_pat_client_id_code: The client ID code of the patient.
        target_date_range: Target date range tuple; appointments after its end
            are ignored.
        pat_batch: Pre-fetched appointments for batch mode (needs HospitalID and
            PatPostCode and/or LSOA_code).
        config_obj: Configuration object (required).
        cohort_searcher_with_terms_and_search: Searcher used in non-batch mode.

    Returns:
        Single-row DataFrame with ``client_idcode`` and, when resolvable,
        ``imd_rank`` (1 = most deprived) and ``imd_decile`` (1 = most deprived 10%).
        Otherwise only ``client_idcode``.

    """
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(config_obj, "appointments_time_field", "AppointmentDateTime")
    id_only = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    if verbosity >= 1:
        logger.info(
            "get_deprivation_index CALLED: client=%s, date_range=%s",
            current_pat_client_id_code,
            target_date_range,
        )
    if verbosity >= 2:
        logger.info(
            "get_deprivation_index: batch_mode=%s, pat_batch.empty=%s",
            batch_mode,
            getattr(pat_batch, "empty", False),
        )

    # --- IMD lookup (cached) ---
    deprivation_dir = _resolve_deprivation_path(None, config_obj)
    imd_file = os.path.join(deprivation_dir, IMD_FILENAME)
    if not os.path.exists(imd_file):
        logger.warning("No deprivation data at %s. Returning id only.", imd_file)
        return id_only
    imd_lookup = _load_imd_lookup(deprivation_dir, Path(imd_file).stat().st_mtime)
    if not imd_lookup:
        return id_only

    # --- Appointments: postcode + hospital id ---
    if batch_mode:
        raw = pat_batch if pat_batch is not None else pd.DataFrame()
    else:
        from pat2vec.pat2vec_get_methods.get_method_appointments import (
            search_appointments,
        )

        _sy, _sm, end_year, end_month, _sd, end_day = get_start_end_year_month(
            target_date_range,
            config_obj=config_obj,
        )
        raw = search_appointments(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id_codes=current_pat_client_id_code,
            appointments_time_field=time_field,
            fields_override=["HospitalID", "PatPostCode", time_field],
            end_year=int(end_year),
            end_month=int(end_month),
            end_day=int(end_day),
            output_filename=None,
            config_obj=config_obj,
        )

    rows = _prepare_rows(
        raw,
        current_pat_client_id_code,
        time_field,
        target_date_range,
        config_obj,
    )
    if rows.empty:
        logger.debug("No appointment rows for %s", current_pat_client_id_code)
        return id_only

    # --- Postcode -> LSOA map (optional) ---
    postcode_lookup: dict[str, str] = {}
    if "PatPostCode" in rows.columns:
        map_path = _find_postcode_map(config_obj, deprivation_dir)
        if map_path:
            postcode_lookup = _load_postcode_lookup(
                map_path,
                Path(map_path).stat().st_mtime,
            )
        elif "LSOA_code" not in rows.columns:
            logger.warning(
                "No postcode->LSOA map file available and no LSOA_code column; "
                "cannot compute deprivation features.",
            )
            return id_only

    # --- Newest appointment that resolves to an IMD row wins ---
    for _, row in rows.iterrows():
        candidates = []
        if "LSOA_code" in rows.columns and pd.notna(row.get("LSOA_code")):
            candidates.append(row["LSOA_code"])
        if postcode_lookup and "PatPostCode" in rows.columns:
            lsoa = postcode_lookup.get(_normalize_postcode(row["PatPostCode"]))
            if lsoa:
                candidates.append(lsoa)
        for lsoa_code in candidates:
            if lsoa_code in imd_lookup:
                rank, decile = imd_lookup[lsoa_code]
                if verbosity >= 2:
                    logger.info(
                        "Resolved LSOA %s for %s",
                        lsoa_code,
                        current_pat_client_id_code,
                    )
                features = pd.DataFrame(
                    {
                        "client_idcode": [current_pat_client_id_code],
                        "imd_rank": [rank],
                        "imd_decile": [decile],
                    },
                )
                if verbosity >= 6:
                    try:
                        from IPython.display import display

                        display(features)
                    except ImportError:
                        pass
                return features

    logger.debug(
        "No deprivation data mapped for patient %s",
        current_pat_client_id_code,
    )
    return id_only


def get_deprivation_features(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search=None,
) -> pd.DataFrame:
    """Wrapper for get_deprivation_index (naming consistent with other get methods)."""
    return get_deprivation_index(
        current_pat_client_id_code,
        target_date_range,
        pat_batch,
        config_obj=config_obj,
        cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
    )
