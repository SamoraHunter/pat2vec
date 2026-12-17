"""Provides a mapping from pat2vec's `get` methods to the Elasticsearch
indices they query, honouring user configuration (YAML file or environment
variable overrides).

The mapping is resolved lazily on first use, so configuration created after
``import pat2vec`` is picked up. Call :func:`refresh_index_mapping` to force
a re-read of the configuration sources at runtime.
"""

from .elasticsearch_index_mapping import (
    IndexMapping,
    _get_shared_mapping,
    get_canonical_index_name,
    get_default_index_mapping,
    refresh_index_mapping,
    resolve_index_name,
)


def _get_mapping() -> IndexMapping:
    """Return the shared mapping, initialized lazily from config sources."""
    return _get_shared_mapping()


def get_index_for_method(method_name: str) -> str | None:
    """Retrieves the configured Elasticsearch index for a given `get` method.

    This function uses the centralized IndexMapping system which supports:

    - Default built-in index names
    - Environment variable overrides (PAT2VEC_ELASTIC_INDEX_MAP; the legacy
      PAT2VECELERLASTICINDEXMAP name is also accepted)
    - YAML configuration files (index_mappings.yaml)
    - Environment variable PAT2VEC_INDEX_MAPPINGS_FILE for an explicit YAML path

    The mapping is (re)evaluated lazily; see refresh_index_mapping to reload.

    Args:
    ----
        method_name: The name of the `get` method (e.g., 'get_current_pat_bloods').

    Returns:
    -------
        The name of the index (or alias) as a string, or None if the method
        is not found in the map.

    Example:
    -------
        >>> from pat2vec.util.get_method_index_map import get_index_for_method
        >>> get_index_for_method("get_current_pat_bloods")
        'basic_observations'

    """
    return _get_mapping().get_index_for_method(method_name)


def get_all_method_indices() -> dict[str, str]:
    """Retrieves a dictionary of all `get` methods and their configured indices.

    Returns:
    -------
        A dictionary mapping method names to their index names or aliases.

    Example:
    -------
        >>> from pat2vec.util.get_method_index_map import get_all_method_indices
        >>> mappings = get_all_method_indices()
        >>> print(mappings["get_appointments"])
        'pims_apps*'  # or custom alias if set

    """
    return _get_mapping().get_all_mappings()


__all__ = [
    "get_all_method_indices",
    "get_canonical_index_name",
    "get_default_index_mapping",
    "get_index_for_method",
    "refresh_index_mapping",
    "resolve_index_name",
]
