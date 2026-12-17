"""
Deprivation index feature extraction from UK Indices of Deprivation 2025 data.

Hospital ID (``HospitalID`` / ``HospitalID.keyword``) and postcode
(``PatPostCode``) are read from a pre-fetched batch in batch mode (falling
back to direct PIMS search when the batch is empty) and mapped to LSOA codes
using postcode->LSOA CSV files when available. LSOA codes are then joined to
the IoD2025 Index of Multiple Deprivation file and aggregated across records
within the target time window.

Key Functions:
- search_deprivation(): Load the IoD2025 IMD CSV
- calculate_deprivation_features(): Engineer period summary stats from resolved rows
- get_deprivation_index(): Extract deprivation features for a patient
"""

import logging
import os
import re
from fnmatch import fnmatch
from functools import lru_cache
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.filter_dataframe_by_timestamp import filter_dataframe_by_timestamp
from pat2vec.util.get_start_end_year_month import get_start_end_year_month
from pat2vec.util.shared_search_impl import build_search_string

logger = logging.getLogger(__name__)

DEPRIVATION_FIELDS = ["lsoa_code", "imd_rank", "imd_decile"]
IMD_FILENAME = "File_1_IoD2025 Index of Multiple Deprivation.csv"
IMD_FILENAMES = [
    "File_1_IoD2025 Index of Multiple Deprivation.csv",
    "IoD2025_index_multiple_deprivation.csv",
    "indices_of_deprivation_2025.csv",
]
DEFAULT_POSTCODE_MAP_FILENAME = "postcode_to_lsoa.csv"
_GENERIC_MAP_PATTERNS = (
    "postcode_to_lsoa.csv",
    "*postcode*lsoa*.csv",
    "NSPL*.csv",
    "ONSPD*.csv",
)

_MODULE_DIR = Path(__file__).resolve().parent
DEFAULT_DEPRIVATION_PATH = str(
    _MODULE_DIR.parent.parent / "global_files" / "pat2vec_util_files",
)

_POSTCODE_COLS = ["postcode", "pcd", "pcds", "pcd7", "pcd8"]
_LSOA_COLS = ["lsoa_code", "lsoa21cd", "lsoa21", "lsoa11cd", "lsoa11"]

_ONSPD_AREA_RE = re.compile(
    r"^ONSPD_[A-Z]{3}_\d{4}_UK_([A-Z]{1,2})\.csv$",
    re.IGNORECASE,
)


def _normalize_postcode(postcode: Any) -> str | None:
    """Uppercase and strip all whitespace; None for missing values."""
    if postcode is None or pd.isna(postcode):
        return None
    out = "".join(str(postcode).split()).upper()
    if not out or out in {"NAN", "NONE", "NULL", "NA"}:
        return None
    return out


def _get_area_from_postcode(postcode: str | float | None) -> str | None:
    """Postcode area letters from a normalised postcode ('SE59RS' -> 'SE')."""
    if postcode is None or pd.isna(postcode):
        return None
    postcode_str = str(postcode)
    if not postcode_str or not postcode_str[0].isalpha():
        return None
    if len(postcode_str) > 1 and postcode_str[1].isalpha():
        return postcode_str[:2].upper()
    return postcode_str[0].upper()


def _candidate_directories(
    deprivation_path: str | None = None,
    config_obj: Any | None = None,
) -> list[str]:
    """Candidate directories in priority order, de-duplicated."""
    candidates: list[str] = []
    configured = deprivation_path or (
        getattr(config_obj, "deprivation_path", None) if config_obj else None
    )
    if configured:
        candidates.append(str(configured))

    for fallback in (
        str(Path.cwd() / "temp"),
        str(_MODULE_DIR.parent / "pat2vec_util_files"),
        DEFAULT_DEPRIVATION_PATH,
    ):
        if fallback not in candidates:
            candidates.append(fallback)

    seen: set[str] = set()
    ordered: list[str] = []
    for path in candidates:
        norm = os.path.abspath(path)
        if norm not in seen:
            seen.add(norm)
            ordered.append(path)
    return ordered


def _resolve_deprivation_path(
    deprivation_path: str | None,
    config_obj: Any | None,
) -> str:
    if deprivation_path:
        return str(deprivation_path)
    cfg_path = getattr(config_obj, "deprivation_path", None) if config_obj else None
    if cfg_path:
        return str(cfg_path)
    return DEFAULT_DEPRIVATION_PATH


def _find_imd_file(
    deprivation_path: str | None = None,
    config_obj: Any | None = None,
) -> str | None:
    """Find the IMD file in candidate directories."""
    candidates = _candidate_directories(deprivation_path, config_obj)

    has_explicit_path = False
    explicit_dir = None

    # Check for explicitly provided deprivation path (not from fallbacks)
    if deprivation_path is not None and str(deprivation_path).strip():
        has_explicit_path = True
        explicit_dir = str(deprivation_path).strip()
    elif config_obj:
        cfg_path = getattr(config_obj, "deprivation_path", None)
        if cfg_path is not None and str(cfg_path).strip():
            has_explicit_path = True
            explicit_dir = str(cfg_path).strip()

    if has_explicit_path:
        if not os.path.exists(explicit_dir):
            return None
        if os.path.isfile(explicit_dir):
            return explicit_dir

        for filename in IMD_FILENAMES:
            candidate = os.path.join(explicit_dir, filename)
            if os.path.isfile(candidate):
                return candidate

        try:
            for root, _dirs, _files in os.walk(explicit_dir):
                for filename in IMD_FILENAMES:
                    candidate = os.path.join(root, filename)
                    if os.path.isfile(candidate):
                        return candidate
        except OSError as e:
            logger.debug("Cannot walk directory %s: %s", explicit_dir, e)

        return None

    # No explicit path - use all candidates including fallbacks
    for directory in candidates:
        if not os.path.exists(directory):
            continue
        if os.path.isfile(directory):
            return directory

        for filename in IMD_FILENAMES:
            candidate = os.path.join(directory, filename)
            if os.path.isfile(candidate):
                return candidate

        try:
            for root, _dirs, _files in os.walk(directory):
                for filename in IMD_FILENAMES:
                    candidate = os.path.join(root, filename)
                    if os.path.isfile(candidate):
                        return candidate
        except OSError as e:
            logger.debug("Cannot walk directory %s: %s", directory, e)

    return None


@lru_cache(maxsize=16)
def _index_postcode_files_cached(
    directory: str,
    dir_mtime: float,
) -> tuple[dict[str, str], tuple[str, ...]]:
    """Cached scan of postcode map CSVs under a directory."""
    area_files: dict[str, str] = {}
    generic: list[str] = []
    try:
        for root, _dirs, files in os.walk(directory):
            for fname in sorted(files):
                if not fname.lower().endswith(".csv"):
                    continue
                full_path = os.path.join(root, fname)
                m = _ONSPD_AREA_RE.match(fname)
                if m:
                    area_files[m.group(1).upper()] = full_path
                elif any(
                    fnmatch(fname.lower(), p.lower()) for p in _GENERIC_MAP_PATTERNS
                ):
                    generic.append(full_path)
    except OSError as e:
        logger.debug("Cannot walk postcode directory %s: %s", directory, e)
    return area_files, tuple(sorted(generic))


def _index_postcode_files(directory: str) -> tuple[dict[str, str], list[str]]:
    if not os.path.isdir(directory):
        return {}, []
    try:
        mtime = Path(directory).stat().st_mtime
    except OSError:
        mtime = 0.0
    area_files, generic = _index_postcode_files_cached(
        os.path.abspath(directory),
        mtime,
    )
    return area_files, list(generic)


def _resolve_postcode_files(
    config_obj: Any,
    deprivation_dir: str | None,
    patient_postcodes: set[str],
) -> list[str]:
    """Resolve postcode->LSOA map files needed for the given postcodes."""
    configured = getattr(config_obj, "postcode_to_lsoa_path", None)
    if configured:
        cfg_str = str(configured)
        if os.path.isfile(cfg_str):
            return [cfg_str]
        if os.path.isdir(cfg_str):
            search_dirs = [cfg_str]
        else:
            logger.warning("postcode_to_lsoa_path not found: %s", cfg_str)
            return []
    else:
        search_dirs = _candidate_directories(deprivation_dir, config_obj)

    needed_areas = {a for a in map(_get_area_from_postcode, patient_postcodes) if a}

    for directory in search_dirs:
        area_files, generic = _index_postcode_files(directory)
        if area_files:
            files = [area_files[a] for a in sorted(needed_areas) if a in area_files]
            if files or generic:
                return files + generic
        elif generic:
            return generic
    return []


@lru_cache(maxsize=32)
def _load_postcode_file(path: str, mtime: float) -> dict[str, str]:
    """Cached normalised postcode -> LSOA code for one CSV file."""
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
        return {}

    lookup: dict[str, str] = {}
    lsoa = df[lsoa_col].astype(str).str.strip()
    lsoa_valid = (
        df[lsoa_col].notna()
        & (lsoa != "")
        & (~lsoa.str.upper().isin({"NAN", "NONE", "NULL"}))
    )

    for pc_col in reversed(pc_cols):
        raw_pc = df[pc_col]
        norm = raw_pc.astype(str).str.replace(r"\s+", "", regex=True).str.upper()
        valid = (
            raw_pc.notna()
            & lsoa_valid
            & (norm != "")
            & (~norm.isin({"NAN", "NONE", "NULL"}))
        )
        lookup.update(zip(norm[valid], lsoa[valid], strict=False))
    return lookup


def _lookup_postcodes(files: list[str], postcodes: set[str]) -> dict[str, str]:
    """Resolve requested postcodes across the provided map files."""
    resolved: dict[str, str] = {}
    remaining = set(postcodes)
    for path in files:
        if not remaining:
            break
        try:
            mtime = Path(path).stat().st_mtime
        except OSError:
            continue
        file_lookup = _load_postcode_file(path, mtime)
        for pc in list(remaining):
            lsoa = file_lookup.get(pc)
            if lsoa:
                resolved[pc] = lsoa
                remaining.discard(pc)
    return resolved


def search_deprivation(
    deprivation_path: str | None = None,
    config_obj: Any | None = None,
) -> pd.DataFrame:
    """Load the IoD2025 IMD data (lsoa_code, imd_rank, imd_decile)."""
    resolved_path = _resolve_deprivation_path(deprivation_path, config_obj)
    lsoa_file = _find_imd_file(resolved_path, config_obj)
    if lsoa_file is None:
        logger.warning(
            "Could not find LSOA deprivation file in %s. Deprivation features will be empty.",
            resolved_path,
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
                (
                    "Index of Multiple Deprivation (IMD) Rank (where 1 is most"
                    " deprived)"
                ): "imd_rank",
                (
                    "Index of Multiple Deprivation (IMD) Decile (where 1 is most"
                    " deprived 10% of LSOAs)"
                ): "imd_decile",
            },
        )

    missing = [c for c in DEPRIVATION_FIELDS if c not in df.columns]
    if missing:
        return pd.DataFrame()

    df = df[DEPRIVATION_FIELDS].copy()
    df["lsoa_code"] = df["lsoa_code"].astype(str).str.strip()
    return df


@lru_cache(maxsize=4)
def _load_imd_lookup(path: str, mtime: float) -> dict[str, tuple[Any, Any]]:
    """Cached lsoa_code -> (imd_rank, imd_decile)."""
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


def _search_pims_by_hospital_id(
    cohort_searcher_with_terms_and_search,
    client_id: str,
    time_field: str,
    index_name: str,
    target_date_range: tuple,
    config_obj: Any,
) -> pd.DataFrame:
    """Query PIMS index directly using HospitalID.keyword."""
    if cohort_searcher_with_terms_and_search is None:
        return pd.DataFrame()

    _, _, end_year, end_month, _, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )
    start_year = int(getattr(config_obj, "global_start_year", None) or 1995)
    start_month = int(getattr(config_obj, "global_start_month", None) or 1)
    start_day = int(getattr(config_obj, "global_start_day", None) or 1)

    search_string = build_search_string(
        time_field=time_field,
        start_year=f"{start_year:04d}",
        start_month=f"{start_month:02d}",
        start_day=f"{start_day:02d}",
        end_year=f"{end_year:04d}",
        end_month=f"{end_month:02d}",
        end_day=f"{end_day:02d}",
    )

    return cohort_searcher_with_terms_and_search(
        index_name=index_name,
        fields_list=["HospitalID", "PatPostCode", time_field],
        term_name="HospitalID.keyword",
        entered_list=[client_id],
        search_string=search_string,
    )


def _prepare_rows(
    raw: pd.DataFrame,
    client_id: str,
    time_field: str,
    target_date_range: tuple,
    config_obj: Any,
) -> pd.DataFrame:
    """Restrict to this patient within target_date_range; chronological ascending."""
    if raw is None or raw.empty:
        return pd.DataFrame()

    df = raw.loc[:, ~raw.columns.duplicated()].copy()

    for id_col in ("HospitalID", "client_idcode"):
        if id_col in df.columns:
            df = df[df[id_col].astype(str).str.strip() == str(client_id).strip()]
            break

    keep = [
        c
        for c in ("HospitalID", "client_idcode", "PatPostCode", "LSOA_code", time_field)
        if c in df.columns
    ]
    if not keep or df.empty:
        return pd.DataFrame()
    df = df[keep].copy()

    start_year, start_month, end_year, end_month, start_day, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )

    if time_field in df.columns:
        try:
            df = filter_dataframe_by_timestamp(
                df,
                start_year,
                start_month,
                end_year,
                end_month,
                start_day,
                end_day,
                time_field,
            ).copy()
        except Exception:
            window_end = pd.Timestamp(
                year=end_year,
                month=end_month,
                day=end_day,
                tz="UTC",
            ) + pd.Timedelta(days=1)
            times = pd.to_datetime(df[time_field], errors="coerce", utc=True)
            df = df[times.isna() | (times < window_end)].copy()

        df["_t"] = pd.to_datetime(df[time_field], errors="coerce", utc=True)
        df = df.sort_values("_t", ascending=True, na_position="first")

    return df


def _series_period_stats(
    series: pd.Series,
    timestamps: pd.Series,
    prefix: str,
    reference_date: pd.Timestamp,
) -> dict[str, Any]:
    """Compute period statistics (mean, std, mode, min, max, recency) for a numeric series."""
    out: dict[str, Any] = {}
    valid_mask = series.notna()
    vals = series[valid_mask].astype(float)
    ts = timestamps[valid_mask]

    n = len(vals)
    if n == 0:
        return out

    out[f"{prefix}_num-records"] = n
    out[f"{prefix}_mean"] = float(vals.mean())
    out[f"{prefix}_median"] = float(vals.median())
    out[f"{prefix}_min"] = float(vals.min())
    out[f"{prefix}_max"] = float(vals.max())

    mode_vals = vals.mode()
    out[f"{prefix}_mode"] = float(mode_vals.iloc[0]) if not mode_vals.empty else np.nan

    out[f"{prefix}_earliest"] = float(vals.iloc[0])
    out[f"{prefix}_most-recent"] = float(vals.iloc[-1])

    valid_ts = ts.dropna()
    if not valid_ts.empty:
        latest_dt = valid_ts.iloc[-1]
        out[f"{prefix}_days-since-last"] = max(
            0,
            int((reference_date - latest_dt).days),
        )

    if n >= 2:
        out[f"{prefix}_std"] = float(vals.std())
        if len(valid_ts) >= 2:
            out[f"{prefix}_days-between-first-last"] = int(
                (valid_ts.iloc[-1] - valid_ts.iloc[0]).days,
            )
    else:
        out[f"{prefix}_std"] = np.nan

    return out


def calculate_deprivation_features(
    resolved_df: pd.DataFrame,
    reference_date: pd.Timestamp | None = None,
) -> dict[str, Any]:
    """Calculate period summary statistics from chronologically ordered resolved IMD rows.

    Expected columns in ``resolved_df`` (ordered oldest -> newest):
    ``lsoa_code``, ``imd_rank``, ``imd_decile``, and optional ``_t`` (UTC Timestamps).
    """
    if resolved_df is None or resolved_df.empty:
        return {}

    ref = (
        reference_date
        if reference_date is not None
        else pd.Timestamp.now(tz="UTC").normalize()
    )
    if ref.tzinfo is None:
        ref = ref.tz_localize("UTC")

    ranks = pd.to_numeric(resolved_df["imd_rank"], errors="coerce")
    deciles = pd.to_numeric(resolved_df["imd_decile"], errors="coerce")
    lsoas = resolved_df["lsoa_code"].astype(str).str.strip()
    ts = (
        pd.to_datetime(resolved_df["_t"], errors="coerce", utc=True)
        if "_t" in resolved_df.columns
        else pd.Series([pd.NaT] * len(resolved_df), index=resolved_df.index)
    )

    valid_rows = ranks.notna() & deciles.notna()
    if not valid_rows.any():
        return {}

    ranks = ranks[valid_rows]
    deciles = deciles[valid_rows]
    lsoas = lsoas[valid_rows]
    ts = ts[valid_rows]

    features: dict[str, Any] = {
        "lsoa_code": str(lsoas.iloc[-1]),
        "imd_rank": ranks.iloc[-1],
        "imd_decile": deciles.iloc[-1],
        "deprivation_num-records": len(ranks),
        "deprivation_unique-lsoas": int(lsoas.nunique()),
    }

    lsoa_mode = lsoas.mode()
    features["lsoa_code_mode"] = (
        str(lsoa_mode.iloc[0]) if not lsoa_mode.empty else str(lsoas.iloc[-1])
    )

    features.update(_series_period_stats(deciles, ts, "imd_decile", ref))
    features.update(_series_period_stats(ranks, ts, "imd_rank", ref))

    return features


def get_deprivation_index(
    current_pat_client_id_code: str,
    target_date_range: tuple,
    pat_batch: pd.DataFrame,
    config_obj: Any | None = None,
    cohort_searcher_with_terms_and_search=None,
) -> pd.DataFrame:
    """Retrieves deprivation index features for a patient across target_date_range (always 1 row)."""
    if config_obj is None:
        msg = "config_obj cannot be None."
        raise ValueError(msg)

    batch_mode = bool(getattr(config_obj, "batch_mode", False))
    verbosity = getattr(config_obj, "verbosity", 0)
    time_field = getattr(config_obj, "appointments_time_field", "AppointmentDateTime")
    index_name = getattr(config_obj, "deprivation_index_name", None) or (
        resolve_index_name("get_deprivation_index", fallback="pims_apps*")
    )
    id_only = pd.DataFrame({"client_idcode": [current_pat_client_id_code]})

    deprivation_dir = _resolve_deprivation_path(None, config_obj)
    imd_file = _find_imd_file(deprivation_dir, config_obj)
    if imd_file is None:
        return id_only
    imd_lookup = _load_imd_lookup(deprivation_dir, Path(imd_file).stat().st_mtime)
    if not imd_lookup:
        return id_only

    raw = (
        pat_batch
        if (batch_mode and pat_batch is not None and not pat_batch.empty)
        else pd.DataFrame()
    )
    if raw.empty and cohort_searcher_with_terms_and_search is not None:
        raw = _search_pims_by_hospital_id(
            cohort_searcher_with_terms_and_search=cohort_searcher_with_terms_and_search,
            client_id=current_pat_client_id_code,
            time_field=time_field,
            index_name=index_name,
            target_date_range=target_date_range,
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
        return id_only

    postcodes = (
        {pc for pc in map(_normalize_postcode, rows["PatPostCode"]) if pc}
        if "PatPostCode" in rows.columns
        else set()
    )

    postcode_lookup: dict[str, str] = {}
    if postcodes:
        files = _resolve_postcode_files(
            config_obj,
            os.path.dirname(imd_file),
            postcodes,
        )
        if files:
            postcode_lookup = _lookup_postcodes(files, postcodes)
        elif "LSOA_code" not in rows.columns:
            return id_only
    elif "LSOA_code" not in rows.columns:
        return id_only

    resolved_records: list[dict[str, Any]] = []
    for _, row in rows.iterrows():
        candidates: list[str] = []
        if "LSOA_code" in rows.columns and pd.notna(row.get("LSOA_code")):
            lsoa_raw = str(row["LSOA_code"]).strip()
            if lsoa_raw:
                candidates.append(lsoa_raw)
        if postcode_lookup and "PatPostCode" in rows.columns:
            norm_pc = _normalize_postcode(row.get("PatPostCode"))
            lsoa = postcode_lookup.get(norm_pc) if norm_pc else None
            if lsoa:
                candidates.append(str(lsoa).strip())

        for lsoa_code in candidates:
            if lsoa_code in imd_lookup:
                rank, decile = imd_lookup[lsoa_code]
                resolved_records.append(
                    {
                        "lsoa_code": lsoa_code,
                        "imd_rank": rank,
                        "imd_decile": decile,
                        "_t": row.get("_t", pd.NaT),
                    },
                )
                break

    if not resolved_records:
        return id_only

    _, _, end_year, end_month, _, end_day = map(
        int,
        get_start_end_year_month(target_date_range, config_obj=config_obj),
    )
    reference_date = pd.Timestamp(
        year=end_year,
        month=end_month,
        day=end_day,
        tz="UTC",
    )

    agg_features = calculate_deprivation_features(
        pd.DataFrame(resolved_records),
        reference_date=reference_date,
    )
    if not agg_features:
        return id_only

    if verbosity >= 2:
        logger.info(
            "Resolved %d deprivation record(s) (latest LSOA %s) for %s",
            len(resolved_records),
            agg_features.get("lsoa_code"),
            current_pat_client_id_code,
        )

    out_dict: dict[str, list[Any]] = {"client_idcode": [current_pat_client_id_code]}
    for k, v in agg_features.items():
        out_dict[k] = [v]

    result_df = pd.DataFrame(out_dict)
    if verbosity >= 6:
        try:
            from IPython.display import display

            display(result_df)
        except ImportError:
            pass

    return result_df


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
