"""pat2vec: Clinical EHR Feature Extraction Library.

Public API:
    Core functions safe for production use.

Internal Modules:
    Submodules for advanced/custom workflows (not guaranteed stable).
"""

from __future__ import annotations

__version__: str = "0.4.0"

# ============ CORE ENTRY POINTS (STABLE) ============
from .main_pat2vec import main
from .pat2vec_main_methods.main_batch import main_batch

# ============ CONFIGURATION (STABLE) ============
from .util.config_pat2vec import config_class

# ============ HEALTH CHECK (NEW in v0.4.0) ============
from .util.health_check import check_system

# ============= CLI INTERFACE (STABLE) ============
try:
    from .cli import cli
except ImportError:
    cli = None  # type: ignore

__all__ = [
    "TimeSeriesFeatureResult",
    "TimeSeriesFeatures",
    "check_system",
    "cli",
    "config_class",
    "main",
    "main_batch",
]


def __getattr__(name):
    if name == "*":
        msg = "Wildcard imports are disabled in pat2vec 0.4.0+. Use explicit imports."
        raise AttributeError(msg)
    if name in ["document_classification", "document_clustering"]:
        msg = f"'{name}' is experimental"
        raise AttributeError(msg)
    msg = f"module 'pat2vec' has no attribute '{name}'"
    raise AttributeError(msg)


# ============ FULL MODULE IMPORTS (for advanced users) ============
from .util.time_series import (
    TimeSeriesFeatureResult,
    TimeSeriesFeatures,
)
