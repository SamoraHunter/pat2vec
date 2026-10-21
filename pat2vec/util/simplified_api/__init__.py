"""Simplified API for pat2vec project loading and build methods."""

from pat2vec.util.simplified_api.build_methods import (
    extract_all_features_simple,
    get_all_features_simple,
)
from pat2vec.util.simplified_api.data_sources import (
    build_merged_annots_simple,
    build_merged_bloods_simple,
    build_merged_docs_simple,
)
from pat2vec.util.simplified_api.pat2vec_project import Pat2VecProject

__all__ = [
    "Pat2VecProject",
    "build_merged_annots_simple",
    "build_merged_bloods_simple",
    "build_merged_docs_simple",
    "extract_all_features_simple",
    "get_all_features_simple",
]
