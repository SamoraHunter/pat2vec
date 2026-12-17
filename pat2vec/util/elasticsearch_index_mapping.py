"""Centralized Elasticsearch index mapping configuration for pat2vec.

This module provides a single source of truth for Elasticsearch index names and their
aliases. This abstraction layer allows users to:

1. Configure indices using either the physical index name OR its alias
2. Handle index name changes without modifying code
3. Support different environments with different index configurations via YAML/JSON

Usage:
    # Using YAML config (recommended):
    # 1. Copy index_mappings.example.yaml to index_mappings.yaml
    # 2. Edit it with your custom mappings
    # pat2vec loads the config lazily on first use, so the file can be created
    # after `import pat2vec`. Call refresh_index_mapping() to reload it.

    from pat2vec.util.elasticsearch_index_mapping import (
        IndexMapping,
        get_default_index_mapping,
        resolve_index_name,
    )

    mapping = get_default_index_mapping()
    print(mapping.get_index_for_method("get_current_pat_bloods"))

    # Resolve an index for a get method (returns the configured index):
    index = resolve_index_name("get_current_pat_bloods")  # -> 'basic_observations'

    # Keys mapped to "" (batch-only/derived methods) fall back to the
    # caller-provided fallback:
    index = resolve_index_name("get_deprivation_index", fallback="pims_apps*")

    # Or via environment variable (JSON):
    os.environ["PAT2VEC_ELASTIC_INDEX_MAP"] = '{"get_appointments": "my_alias"}'

    # Or point at an explicit YAML file:
    os.environ["PAT2VEC_INDEX_MAPPINGS_FILE"] = "/etc/pat2vec/index_mappings.yaml"

Configuration sources are layered, each applied on top of the previous:
    1. Built-in DEFAULT_INDEX_MAP values
    2. YAML file: explicit argument > PAT2VEC_INDEX_MAPPINGS_FILE env var >
       ./index_mappings.yaml (current directory) > ~/index_mappings.yaml
    3. PAT2VEC_ELASTIC_INDEX_MAP environment variable (JSON object). The
       legacy name PAT2VECELERLASTICINDEXMAP is also accepted.

Per-key precedence: environment variable > YAML > built-in defaults. A source
that sets a key overrides only that key; keys it does not mention keep the
value from the previous layer.

Notes:
    - YAML values must be plain strings. Quote values that YAML would
      otherwise interpret as non-strings (e.g. "no", "on", "null" are parsed
      as booleans/None by YAML 1.1).
    - ./index_mappings.yaml is resolved relative to the current working
      directory. Spawned worker processes (e.g. multiprocessing) may have a
      different cwd; set PAT2VEC_INDEX_MAPPINGS_FILE to an absolute path to
      guarantee every process reads the same file.
    - Deprecated keys (get_epic_*_annotations) and alias keys (e.g.
      get_demographics_data, get_bed_features) are forwarded to their
      canonical keys at load time; see DEPRECATED_KEY_MAP / ALIAS_KEY_MAP.

"""

import difflib
import json
import logging
import os
import re
from pathlib import Path
from typing import ClassVar

logger = logging.getLogger(__name__)

#: Legacy key names kept for backward compatibility with user configs written
#: against the old (incorrect) key names. Overrides set under a deprecated key
#: are forwarded to the canonical key at load time, with a deprecation warning.
DEPRECATED_KEY_MAP: dict[str, str] = {
    "get_epic_clinical_notes_annotations": "get_current_pat_epic_clinical_notes_annotations",
    "get_epic_clinical_notes_appointments_annotations": "get_current_pat_epic_clinical_notes_appointments_annotations",
    "get_epic_imaging_reports_annotations": "get_current_pat_epic_imaging_reports_annotations",
    "get_epic_medical_history_annotations": "get_current_pat_epic_medical_history_annotations",
}

#: Alias key names whose ES queries are actually performed under a different,
#: canonical key (the feature/batch wrappers delegate to the base get method).
#: Overrides set under an alias are forwarded to the canonical key at load time
#: so that overriding either name propagates.
ALIAS_KEY_MAP: dict[str, str] = {
    "get_demographics_data": "get_demo",
    "get_current_pat_smoking": "get_smoking",
    "get_height_features": "get_current_pat_height",
    "get_drug_features": "get_current_pat_drugs",
    "get_bed_features": "get_bed",
    "get_news_features": "get_news",
    "get_vte_status_features": "get_vte_status",
    "get_appointments_features": "get_appointments",
    "get_obs_features": "get_current_pat_obs",
    "get_weight_features": "get_current_pat_weight",
    "get_current_pat_annotations_features": "get_current_pat_annotations",
    "get_deprivation_features": "get_deprivation_index",
}


class IndexMapping:
    """Manages Elasticsearch index mappings with support for aliases."""

    DEFAULT_INDEX_MAP: ClassVar[dict[str, str]] = {
        "get_appointments": "pims_apps*",
        "get_deprivation_index": "",
        "get_bed": "observations",
        "get_current_pat_bloods": "basic_observations",
        "get_bmi_features": "observations",
        "get_core_02": "observations",
        "get_core_resus": "observations",
        "get_demographics3": "epr_documents",
        "get_demo": "epr_documents",
        "get_current_pat_diagnostics": "order",
        "get_current_pat_drugs": "order",
        "get_hosp_site": "observations",
        "get_news": "observations",
        "get_smoking": "observations",
        "get_vte_status": "observations",
        "get_current_pat_annotations": "epr_documents",
        "get_current_pat_annotations_mrc_cs": "observations",
        "get_current_pat_textual_obs_annotations": "basic_observations",
        "get_current_pat_report_annotations": "basic_observations",
        "get_current_pat_epic_orders_annotations": "epic_orders",
        "get_current_pat_epic_clinical_notes_annotations": "epic_clinical_notes",
        "get_current_pat_epic_clinical_notes_appointments_annotations": "epic_clinical_notes_appointments",
        "get_current_pat_epic_imaging_reports_annotations": "epic_imaging_reports",
        "get_current_pat_epic_medical_history_annotations": "epic_medical_history",
        "get_covid": "basic_observations",
        "get_ascribe_translog": "ascribe_translog",
        "get_epic_encounters": "epic_encounters",
        "get_epic_imaging_reports": "epic_imaging_reports",
        "get_epic_patients": "epic_patients",
        "get_epic_lab_results": "epic_lab_results",
        "get_epic_orders": "epic_orders",
        "get_epic_medical_history": "epic_medical_history",
        "get_epic_clinical_notes": "epic_clinical_notes",
        "get_epic_clinical_notes_appointments": "epic_clinical_notes_appointments",
        "get_current_pat_height": "observations",
        "get_obs_features": "observations",
        "get_weight_features": "observations",
        "get_appointments_features": "pims_apps*",
        "get_bed_features": "observations",
        "get_news_features": "observations",
        "get_vte_status_features": "observations",
        "get_current_pat_annotations_features": "",
        "get_current_pat_obs": "observations",
        "get_current_pat_problem_list": "observations",
        "get_current_pat_weight": "observations",
        "get_demographics_data": "epr_documents",
        "get_deprivation_features": "",
        "get_drug_features": "",
        "get_height_features": "",
        "get_current_pat_smoking": "",
        # Deprecated alias keys kept for backward compatibility with user configs
        # written against the old (incorrect) key names. Overrides set under
        # these keys are forwarded to the get_current_pat_epic_*_annotations
        # keys at load time (see DEPRECATED_KEY_MAP).
        "get_epic_clinical_notes_annotations": "",
        "get_epic_clinical_notes_appointments_annotations": "",
        "get_epic_imaging_reports_annotations": "",
        "get_epic_medical_history_annotations": "",
    }

    def __init__(self, overrides: dict[str, str] | None = None) -> None:
        self._index_map: dict[str, str] = self.DEFAULT_INDEX_MAP.copy()
        self._overridden_keys: set[str] = set()

        if overrides:
            # Apply deprecated/alias keys first so that an explicit canonical
            # key in the same overrides dict always wins.
            forwarded: set[str] = set()
            for key, value in overrides.items():
                target = DEPRECATED_KEY_MAP.get(key) or ALIAS_KEY_MAP.get(key)
                if target is None:
                    continue
                if key in DEPRECATED_KEY_MAP:
                    logger.warning(
                        "Index mapping key '%s' is deprecated; use '%s' "
                        "instead. Forwarding the override to the canonical key.",
                        key,
                        target,
                    )
                else:
                    logger.info(
                        "Index mapping key '%s' is an alias for '%s'. "
                        "Forwarding the override to the canonical key.",
                        key,
                        target,
                    )
                self._validate_index_name(value)
                self._index_map[key] = value
                self._index_map[target] = value
                self._overridden_keys.add(key)
                forwarded.add(key)

            for key, value in overrides.items():
                if key in forwarded:
                    continue
                if key not in self.DEFAULT_INDEX_MAP:
                    self._warn_unknown_key(key)
                self._validate_index_name(value)
                self._index_map[key] = value
                self._overridden_keys.add(key)

    @staticmethod
    def _warn_unknown_key(key: str) -> None:
        """Warn that an override key is not a known get-method key."""
        msg = (
            f"Index mapping key '{key}' is not a known pat2vec get method key "
            "and will have no effect."
        )
        suggestions = difflib.get_close_matches(
            key,
            list(IndexMapping.DEFAULT_INDEX_MAP),
            n=3,
            cutoff=0.6,
        )
        if suggestions:
            msg += f" Did you mean: {', '.join(suggestions)}?"
        logger.warning(msg)

    def _validate_index_name(self, index_name: str) -> None:
        if not isinstance(index_name, str):
            msg = f"Index name must be a string, got {type(index_name).__name__}"
            raise ValueError(
                msg,
            )

        if index_name == "":
            return

        # Wildcards (*) and comma-separated multi-index targets are valid
        # Elasticsearch targets and are intentionally allowed.
        invalid_chars = r'[\\/"<>|\s;#?]'
        if re.search(invalid_chars, index_name):
            logger.warning(
                f"Index name '{index_name}' contains characters that are invalid "
                "in Elasticsearch index names (backslash, /, double quote, <, >, "
                "|, whitespace, ;, #, ?).",
            )

        if index_name != index_name.lower():
            logger.warning(
                f"Index name '{index_name}' contains uppercase characters; "
                "Elasticsearch index names must be lowercase.",
            )

        if len(index_name) > 255:
            logger.warning(f"Index name '{index_name}' exceeds 255 character limit.")

    def get_index_for_method(self, method_name: str) -> str | None:
        return self._index_map.get(method_name)

    def update_index(self, method_name: str, index_name: str) -> None:
        self._validate_index_name(index_name)

        target = DEPRECATED_KEY_MAP.get(method_name) or ALIAS_KEY_MAP.get(method_name)
        if target is not None:
            if method_name in DEPRECATED_KEY_MAP:
                logger.warning(
                    "Index mapping key '%s' is deprecated; use '%s' instead. "
                    "Forwarding the override to the canonical key.",
                    method_name,
                    target,
                )
            else:
                logger.info(
                    "Index mapping key '%s' is an alias for '%s'. "
                    "Forwarding the override to the canonical key.",
                    method_name,
                    target,
                )
            self._index_map[method_name] = index_name
            self._index_map[target] = index_name
            self._overridden_keys.add(method_name)
            return

        if method_name not in self.DEFAULT_INDEX_MAP:
            self._warn_unknown_key(method_name)
        self._index_map[method_name] = index_name
        self._overridden_keys.add(method_name)

    def get_overridden_keys(self) -> set[str]:
        """Return the set of keys explicitly overridden (incl. forwarded ones)."""
        return set(self._overridden_keys)

    def get_all_mappings(self) -> dict[str, str]:
        return self._index_map.copy()

    def to_dict(self) -> dict[str, str]:
        return self._index_map.copy()


def _strip_yaml_comment(value: str) -> str:
    """Strip an inline comment from a raw YAML value (fallback parser helper)."""
    value = value.strip()
    if value[:1] in ('"', "'"):
        quote = value[0]
        end = value.find(quote, 1)
        if end != -1:
            return value[1:end]
        return value.strip(quote)
    idx = value.find(" #")
    if idx != -1:
        value = value[:idx]
    return value.strip().strip('"').strip("'")


def _parse_yaml_index_map_fallback(yaml_content: str) -> dict[str, str]:
    """Simple line-based YAML parser used only when PyYAML is unavailable."""
    result: dict[str, str] = {}
    lines = yaml_content.split("\n")
    i = 0
    while i < len(lines):
        raw_line = lines[i]
        i += 1
        line = raw_line.strip()
        if not line or line.startswith("#") or ":" not in line:
            continue
        if raw_line[:1] in (" ", "\t"):
            # Indented line without a parent value: skip (nested structure).
            continue
        key, _, value = line.partition(":")
        key = key.strip()
        if not key:
            continue
        value = _strip_yaml_comment(value)
        if value == "":
            # Empty value: either an explicit empty mapping or the start of a
            # nested block. Skip any following more-indented lines.
            while i < len(lines):
                nxt = lines[i]
                if nxt.strip() and not nxt.startswith("#"):
                    if nxt[:1] in (" ", "\t"):
                        i += 1
                        continue
                    break
                i += 1
        result[key] = value
    return result


def _parse_yaml_index_map(yaml_content: str) -> dict[str, str] | None:
    """Parse YAML index mappings from file content."""
    try:
        import yaml

        parsed = yaml.safe_load(yaml_content)
    except ImportError:
        return _parse_yaml_index_map_fallback(yaml_content) or None
    except yaml.YAMLError as e:
        logger.error(
            f"Malformed YAML in index mappings configuration: {e}. Ignoring this "
            "source; lower-priority configuration (or built-in defaults) apply.",
        )
        return None

    if parsed is None:
        return {}

    if not isinstance(parsed, dict):
        logger.warning(
            "YAML should contain a dictionary mapping method names to indices",
        )
        return None

    result: dict[str, str] = {}
    for key, value in parsed.items():
        if isinstance(value, (dict, list)):
            logger.warning(
                f"Ignoring non-scalar index mapping for '{key}': "
                "values must be a single index name or alias",
            )
            continue
        if isinstance(value, bool):
            # YAML 1.1 parses bare yes/no/on/off/true/false as booleans.
            # Keep them as lowercase strings; quote such values in config files.
            result[str(key)] = str(value).lower()
        else:
            result[str(key)] = "" if value is None else str(value)
    return result


def _parse_env_index_map(env_value: str | None) -> dict[str, str] | None:
    """Parse index mappings from environment variable (JSON format)."""
    if not env_value:
        return None

    try:
        parsed = json.loads(env_value)
        if not isinstance(parsed, dict):
            logger.warning(
                "PAT2VEC_ELASTIC_INDEX_MAP should be a JSON object/dictionary",
            )
            return None
        return {str(k): "" if v is None else str(v) for k, v in parsed.items()}
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning(f"Failed to parse PAT2VEC_ELASTIC_INDEX_MAP: {e}")
        return None


def get_index_mapping_from_env() -> dict[str, str] | None:
    """Load index mappings from environment variable.

    Accepts the preferred ``PAT2VEC_ELASTIC_INDEX_MAP`` name and the legacy
    ``PAT2VECELERLASTICINDEXMAP`` name. When both are set, the preferred
    variable wins.
    """
    new_value = os.environ.get("PAT2VEC_ELASTIC_INDEX_MAP")
    legacy_value = os.environ.get("PAT2VECELERLASTICINDEXMAP")
    if new_value and legacy_value:
        logger.warning(
            "Both PAT2VEC_ELASTIC_INDEX_MAP and legacy "
            "PAT2VECELERLASTICINDEXMAP are set; using "
            "PAT2VEC_ELASTIC_INDEX_MAP.",
        )
    elif legacy_value:
        logger.warning(
            "PAT2VECELERLASTICINDEXMAP is deprecated; use "
            "PAT2VEC_ELASTIC_INDEX_MAP instead.",
        )
    env_value = new_value or legacy_value
    return _parse_env_index_map(env_value)


def load_index_mapping_from_yaml(yaml_path: str | Path) -> IndexMapping:
    """Load index mappings from a YAML configuration file."""
    yaml_path = Path(yaml_path)

    if not yaml_path.exists():
        msg = f"Configuration file not found: {yaml_path}"
        raise FileNotFoundError(msg)

    with open(yaml_path) as f:
        yaml_content = f.read()

    mappings = _parse_yaml_index_map(yaml_content)

    if mappings is None or not mappings:
        logger.warning(f"No valid index mappings found in {yaml_path}")
        return IndexMapping()

    logger.info(f"Loaded {len(mappings)} index overrides from YAML file: {yaml_path}")
    return IndexMapping(overrides=mappings)


def _yaml_search_candidates(yaml_path: str | Path | None) -> list[Path]:
    """Ordered list of candidate YAML config locations."""
    if yaml_path:
        return [Path(yaml_path)]

    candidates: list[Path] = []
    env_path = os.environ.get("PAT2VEC_INDEX_MAPPINGS_FILE")
    if env_path:
        candidates.append(Path(env_path))
    candidates.append(Path("index_mappings.yaml"))
    candidates.append(Path("~/index_mappings.yaml").expanduser())
    return candidates


def get_index_mapping_from_yaml(
    yaml_path: str | Path | None = None,
) -> dict[str, str] | None:
    """Load index mappings from YAML configuration locations.

    Search order: explicit ``yaml_path`` argument > ``PAT2VEC_INDEX_MAPPINGS_FILE``
    environment variable > ``./index_mappings.yaml`` (current directory) >
    ``~/index_mappings.yaml``.

    Returns ``None`` when no usable configuration is found. A file that exists
    but yields no valid mappings is treated as "no configuration" (returns
    ``None``) rather than silently falling back to the full default map.
    """
    for candidate in _yaml_search_candidates(yaml_path):
        if not candidate.exists():
            if yaml_path:
                logger.error(
                    f"Index mappings configuration file not found: {candidate}",
                )
            continue

        try:
            with open(candidate) as f:
                yaml_content = f.read()
        except OSError as e:
            logger.error(f"Failed to read index mappings file {candidate}: {e}")
            continue

        mappings = _parse_yaml_index_map(yaml_content)
        if not mappings:
            logger.warning(
                f"No valid index mappings found in {candidate}; ignoring it",
            )
            continue

        logger.info(
            f"Loaded {len(mappings)} index overrides from YAML file: "
            f"{candidate.resolve()}",
        )
        return mappings

    return None


def update_indices_from_yaml(mapping: IndexMapping | None = None) -> IndexMapping:
    """Update index mappings from default YAML location if available."""
    yaml_mappings = get_index_mapping_from_yaml()

    if yaml_mappings is None:
        return mapping or IndexMapping()

    if mapping is None:
        mapping = IndexMapping(overrides=yaml_mappings)
    else:
        for method_name, index_name in yaml_mappings.items():
            mapping.update_index(method_name, index_name)

    logger.info(f"Loaded {len(yaml_mappings)} index overrides from YAML")
    return mapping


def update_indices_from_env(mapping: IndexMapping | None = None) -> IndexMapping:
    """Update index mappings from environment variable."""
    env_mappings = get_index_mapping_from_env()

    if env_mappings is None:
        return mapping or IndexMapping()

    if mapping is None:
        mapping = IndexMapping(overrides=env_mappings)
    else:
        for method_name, index_name in env_mappings.items():
            mapping.update_index(method_name, index_name)

    logger.info(f"Loaded {len(env_mappings)} index overrides from environment variable")
    return mapping


def get_default_index_mapping(
    yaml_path: str | Path | None = None,
) -> IndexMapping:
    """Get the index mapping configuration from all sources.

    Sources are layered, each applied on top of the previous:
    built-in defaults, then the YAML file, then the environment variable.
    Per key, environment variable > YAML > built-in defaults.
    """
    mapping = IndexMapping()
    sources: list[str] = []

    yaml_mappings = get_index_mapping_from_yaml(yaml_path)
    if yaml_mappings:
        for method_name, index_name in yaml_mappings.items():
            mapping.update_index(method_name, index_name)
        sources.append("yaml")

    env_mappings = get_index_mapping_from_env()
    if env_mappings:
        for method_name, index_name in env_mappings.items():
            mapping.update_index(method_name, index_name)
        sources.append("env (PAT2VEC_ELASTIC_INDEX_MAP)")

    if sources:
        logger.info(
            "Index mappings layered: built-in defaults < %s",
            " < ".join(sources),
        )
    else:
        logger.debug("Index mappings: using built-in defaults only")

    return mapping


_SHARED_MAPPING: IndexMapping | None = None


def _get_shared_mapping() -> IndexMapping:
    """Return the process-wide mapping, initialized lazily on first use.

    Lazy initialization means configuration created after ``import pat2vec``
    (e.g. writing index_mappings.yaml or exporting PAT2VEC_ELASTIC_INDEX_MAP
    inside a notebook) is still picked up on first access.
    """
    global _SHARED_MAPPING
    if _SHARED_MAPPING is None:
        _SHARED_MAPPING = get_default_index_mapping()
    return _SHARED_MAPPING


def refresh_index_mapping(
    yaml_path: str | Path | None = None,
) -> IndexMapping:
    """Re-read environment/YAML configuration and rebuild the shared mapping.

    Call this after changing index configuration at runtime (services, long
    lived notebooks) to pick up the new values. ``yaml_path`` optionally
    points at an explicit YAML configuration file.
    """
    global _SHARED_MAPPING
    _SHARED_MAPPING = get_default_index_mapping(yaml_path)
    logger.debug("Index mapping refreshed from configuration sources")
    return _SHARED_MAPPING


def resolve_index_name(method_name: str, fallback: str | None = None) -> str | None:
    """Resolve the configured index for a get method.

    Returns the current (possibly overridden) index for ``method_name``. If no
    index is configured (method unknown or mapped to an empty string), returns
    ``fallback`` instead.
    """
    index_name = _get_shared_mapping().get_index_for_method(method_name)
    if index_name:
        return index_name
    return fallback


def get_canonical_index_name(index_name: str) -> str:
    """Map a (possibly overridden) index name back to its canonical default.

    Used by dummy-data/test routing code that dispatches on logical index
    names: if ``index_name`` matches a user override, the built-in default for
    the method(s) using that override is returned instead. Names that are
    already canonical (or unknown) are returned unchanged.

    Note: when several methods share one override value that differs from
    their defaults, the mapping is ambiguous; the alphabetically first
    method's default is returned and a warning is logged. Prefer a unique
    alias per method in that case.
    """
    if not index_name:
        return index_name

    defaults = IndexMapping.DEFAULT_INDEX_MAP
    if index_name in defaults.values():
        return index_name

    current = _get_shared_mapping().get_all_mappings()
    candidates = [
        (method, defaults[method])
        for method in sorted(current)
        if current[method] == index_name
        and defaults.get(method)
        and defaults[method] != index_name
    ]

    if not candidates:
        return index_name

    distinct_defaults = {default for _, default in candidates}
    if len(distinct_defaults) > 1:
        logger.warning(
            "Index name '%s' is configured as an override for multiple methods "
            "with different default indices (%s); dummy-data routing cannot "
            "disambiguate. Use a unique alias per method.",
            index_name,
            ", ".join(sorted(distinct_defaults)),
        )
    return candidates[0][1]


def save_index_mapping_to_config(
    mapping: IndexMapping,
    config_path: str | Path,
    overrides_only: bool = False,
) -> None:
    """Save current index mappings to a configuration file.

    By default the full resolved map (defaults + overrides) is written. Set
    ``overrides_only=True`` to write only the explicitly overridden keys,
    producing a small diff-style config file.
    """
    config_path = Path(config_path)
    config_path.parent.mkdir(parents=True, exist_ok=True)

    payload = mapping.to_dict()
    if overrides_only:
        overridden = mapping.get_overridden_keys()
        payload = {key: value for key, value in payload.items() if key in overridden}

    with open(config_path, "w") as f:
        json.dump(payload, f, indent=2)

    logger.info(f"Index mappings saved to {config_path}")


def load_index_mapping_from_config(config_path: str | Path) -> IndexMapping:
    """Load index mappings from a JSON configuration file."""
    config_path = Path(config_path)

    if not config_path.exists():
        msg = f"Configuration file not found: {config_path}"
        raise FileNotFoundError(msg)

    with open(config_path) as f:
        mappings = json.load(f)

    return IndexMapping(overrides=mappings)


def create_index_mapping_with_aliases(aliases: dict[str, str]) -> IndexMapping:
    """Create an index mapping using provided aliases."""
    return IndexMapping(overrides=aliases)


__all__ = [
    "ALIAS_KEY_MAP",
    "DEPRECATED_KEY_MAP",
    "IndexMapping",
    "create_index_mapping_with_aliases",
    "get_canonical_index_name",
    "get_default_index_mapping",
    "get_index_mapping_from_env",
    "get_index_mapping_from_yaml",
    "load_index_mapping_from_config",
    "load_index_mapping_from_yaml",
    "refresh_index_mapping",
    "resolve_index_name",
    "save_index_mapping_to_config",
    "update_indices_from_env",
    "update_indices_from_yaml",
]
