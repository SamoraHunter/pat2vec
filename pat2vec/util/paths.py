"""Path utilities and sensible defaults for pat2vec directories."""

from pathlib import Path

CACHE_DIR = "pat2vec/cache"
OUTPUT_DIR = "pat2vec/output"
INDEX_CACHE_DIR = "pat2vec/cache/index"
STATUS_DB_PATH = "pat2vec/cache/status.db"
DEPRIVATION_PATH = "global_files/pat2vec_util_files"
MEDCAT_MODEL_PATH = "util/medcat_models"


def ensure_directories() -> None:
    """Create all pat2vec directories if they don't exist."""
    for d in [
        "pat2vec/cache",
        "pat2vec/output",
        "pat2vec/cache/index",
        "global_files/pat2vec_util_files",
    ]:
        Path(d).mkdir(parents=True, exist_ok=True)
