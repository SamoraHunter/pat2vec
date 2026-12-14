"""Deprecated path utilities. Use environment variables instead.

.. deprecated:: pending
    This module is deprecated and will be removed in a future version.
    Set these environment variables instead:

    - CACHE_DIR (default: pat2vec/cache)
    - OUTPUT_DIR (default: pat2vec/output)
    - INDEX_CACHE_DIR (default: pat2vec/cache/index)
    - STATUS_DB_PATH (default: /tmp/pat2vec_status_check.db)
    - DEPRIVATION_PATH (default: global_files/pat2vec_util_files)
    - MEDCAT_MODEL_PATH (default: util/medcat_models)

The .env.example file provides sample values.
"""

import os
import warnings
from pathlib import Path

warnings.warn(
    "pat2vec.util.paths is deprecated. Use environment variables instead.",
    DeprecationWarning,
    stacklevel=2,
)

CACHE_DIR = os.environ.get("CACHE_DIR", "pat2vec/cache")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "pat2vec/output")
INDEX_CACHE_DIR = os.environ.get("INDEX_CACHE_DIR", "pat2vec/cache/index")
STATUS_DB_PATH = os.environ.get("STATUS_DB_PATH", "/tmp/pat2vec_status_check.db")
DEPRIVATION_PATH = os.environ.get("DEPRIVATION_PATH", "global_files/pat2vec_util_files")
MEDCAT_MODEL_PATH = os.environ.get("MEDCAT_MODEL_PATH", "util/medcat_models")


def ensure_directories() -> None:
    """Create all pat2vec directories if they don't exist.

    .. deprecated:: pending
        This function is deprecated and will be removed in a future version.
    """
    warnings.warn(
        "ensure_directories() is deprecated. Use environment variables instead.",
        DeprecationWarning,
        stacklevel=2,
    )
    for d in [
        CACHE_DIR,
        OUTPUT_DIR,
        INDEX_CACHE_DIR,
        DEPRIVATION_PATH,
    ]:
        Path(d).mkdir(parents=True, exist_ok=True)
