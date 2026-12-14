import logging
import os
from pathlib import Path
from typing import Any

from pat2vec.util.error_handling import ConfigValidationError

logger = logging.getLogger(__name__)


def _get_config_value(config: dict[str, Any] | object, key: str) -> Any:
    """Get a value from config dict or config_class attribute."""
    if isinstance(config, dict):
        return config.get(key)
    return getattr(config, key, None)


def _get_nested_config_value(config: dict[str, Any] | object, *keys: str) -> Any:
    """Get nested value from config (dict or object)."""
    value = config
    for key in keys:
        if isinstance(value, dict):
            if key not in value:
                return None
            value = value[key]
        else:
            if not hasattr(value, key):
                return None
            value = getattr(value, key)
    return value


def validate_config_before_run(
    config: dict[str, Any] | object,
) -> tuple[list[str], list[str]]:
    """Validate configuration before running the analysis."""
    errors = []
    warnings = []

    errors.extend(_check_paths(config))
    errors.extend(_validate_deprivation_index(config))
    errors.extend(_check_temporal_config(config))
    errors.extend(_check_feature_conflicts(config))
    errors.extend(_check_batch_compatibility(config))

    if errors:
        error_description = [
            "❌ Configuration has critical errors:",
        ]
        for i, error in enumerate(errors, 1):
            error_description.append(f"{i}. {error}")

        raise ConfigValidationError("\n".join(error_description))

    return errors, warnings


def _check_paths(config: dict[str, Any] | object) -> list[str]:
    """Check required path configurations."""
    errors = []

    treatment_doc_filename = _get_config_value(config, "treatment_doc_filename")

    # In testing mode, test_data_path can serve as the treatment document file
    test_data_path = _get_config_value(config, "test_data_path")

    treatment_file = None

    # If treatment_doc_filename exists and is valid, use it
    if treatment_doc_filename:
        treatment_file = Path(treatment_doc_filename)
        if not treatment_file.exists():
            # Check if test_data_path provides a valid file as fallback
            if test_data_path:
                test_file = Path(test_data_path)
                if test_file.exists():
                    treatment_file = test_file  # Use test_data_path as the valid source

    # Validate that we have either treatment_doc_filename or test_data_path pointing to an existing file
    has_valid_file = False
    if treatment_file and treatment_file.exists():
        has_valid_file = True

    if not treatment_doc_filename and not test_data_path:
        errors.append(
            "Required path 'treatment_doc_filename' or 'test_data_path' is missing",
        )
    elif not has_valid_file:
        # Report the file that doesn't exist
        missing_file = treatment_doc_filename or test_data_path
        errors.append(
            f"Treatment document file does not exist: {missing_file}",
        )

    return errors


def validate_deprivation_index_paths(
    config: dict[str, Any] | object,
) -> list[str]:
    """Validate IMD and postcode-to-LSOA map paths when deprivation_index is enabled."""
    errors: list[str] = []

    main_options = _get_config_value(config, "main_options") or {}
    if isinstance(main_options, dict):
        depr_enabled = bool(main_options.get("deprivation_index", False))
    else:
        depr_enabled = bool(getattr(main_options, "deprivation_index", False))

    if not depr_enabled:
        return errors

    try:
        from pat2vec.pat2vec_get_methods.get_method_deprivation_index import (
            IMD_FILENAMES,
            _candidate_directories,
        )
    except ImportError:
        logger.warning(
            "MAIN_OPTIONS['deprivation_index'] is ENABLED but deprivation index module not available. "
            "Proceeding without validation.",
        )
        # Return empty errors so validation passes, but log the warning
        # The runtime will fail with a clearer error if the module is truly missing
        return errors

    deprivation_path = _get_config_value(config, "deprivation_path")
    postcode_to_lsoa_path = _get_config_value(config, "postcode_to_lsoa_path")
    is_testing = bool(_get_config_value(config, "testing"))

    if deprivation_path and not os.path.exists(deprivation_path):
        logger.warning(
            "DEPRIVATION DEBUG: User-declared deprivation path does not exist. Path: %s",
            deprivation_path,
        )

    candidate_dirs = _candidate_directories(deprivation_path, config)
    imd_file_found = False

    # 1. Check exact filenames first, then recursive search in candidate directories
    for directory in candidate_dirs:
        if not os.path.isdir(directory):
            continue
        for filename in IMD_FILENAMES:
            candidate = os.path.join(directory, filename)
            if os.path.isfile(candidate):
                logger.info("DEPRIVATION FOUND: %s at %s", filename, candidate)
                imd_file_found = True
                break
        if imd_file_found:
            break

    if not imd_file_found:
        for directory in candidate_dirs:
            if not os.path.isdir(directory):
                continue
            for match in Path(directory).rglob("*"):
                if not match.is_file():
                    continue
                name_lower = match.name.lower()
                if "iod2025" in name_lower and match.suffix.lower() in (
                    ".csv",
                    ".xlsx",
                ):
                    logger.info("DEPRIVATION FOUND (recursive): %s", match)
                    imd_file_found = True
                    break
            if imd_file_found:
                break

    if not imd_file_found and not is_testing:
        errors.append(
            "MAIN_OPTIONS['deprivation_index'] is ENABLED but no IMD file found. "
            f"Tried directories: {candidate_dirs}. "
            f"Expected files: {IMD_FILENAMES}",
        )

    # 2. Check explicit postcode_to_lsoa_path first, then candidate directories
    postcode_map_found = False
    map_search_targets: list[str] = []
    if postcode_to_lsoa_path:
        map_search_targets.append(str(postcode_to_lsoa_path))
    map_search_targets.extend(candidate_dirs)

    for target in map_search_targets:
        if os.path.isfile(target) and str(target).lower().endswith(".csv"):
            postcode_map_found = True
            break
        if os.path.isdir(target):
            for f in Path(target).rglob("*.csv"):
                fname_lower = f.name.lower()
                if (
                    any(p in fname_lower for p in ("postcode", "lsoa"))
                    or "nspl" in fname_lower
                    or "onspd" in fname_lower
                ):
                    postcode_map_found = True
                    break
        if postcode_map_found:
            break

    if not postcode_map_found and not is_testing:
        errors.append(
            "MAIN_OPTIONS['deprivation_index'] is ENABLED but no postcode-to-LSOA map file found. "
            f"Tried paths: {map_search_targets}. "
            "Expected files matching patterns: *postcode*lsoa*.csv, NSPL*.csv, or ONSPD*.csv",
        )

    return errors


def _validate_deprivation_index(config: dict[str, Any] | object) -> list[str]:
    """Wrapper for deprivation index path validation."""
    return validate_deprivation_index_paths(config)


def _check_temporal_config(config: dict[str, Any] | object) -> list[str]:
    """Check temporal window settings."""
    errors = []

    # For dict config (new schema), check all required fields
    if isinstance(config, dict):
        required_temporal_keys = [
            "index_date_column",
            "lookback_window",
            "followup_window",
        ]
        for key in required_temporal_keys:
            if key not in config:
                errors.append(f"Missing temporal configuration: {key}")

        lookback = config.get("lookback_window")
        followup = config.get("followup_window")
    else:
        # For object config (config_class), check if temporal fields exist
        # If they don't exist, skip validation (backwards compatible)
        has_temporal_fields = all(
            [
                hasattr(config, "index_date_column"),
                hasattr(config, "lookback_window"),
                hasattr(config, "followup_window"),
            ],
        )

        if not has_temporal_fields:
            return errors

        lookback = getattr(config, "lookback_window", None)
        followup = getattr(config, "followup_window", None)

    # Validate negative values if window fields exist
    if lookback is not None:
        if isinstance(lookback, dict):
            if "days" in lookback and lookback["days"] < 0:
                errors.append("Lookback window cannot be negative")
        elif isinstance(lookback, (int, float)) and lookback < 0:
            errors.append("Lookback window cannot be negative")

    if followup is not None:
        if isinstance(followup, dict):
            if "days" in followup and followup["days"] < 0:
                errors.append("Followup window cannot be negative")
        elif isinstance(followup, (int, float)) and followup < 0:
            errors.append("Followup window cannot be negative")

    return errors


def _check_feature_conflicts(config: dict[str, Any] | object) -> list[str]:
    """Check for conflicting feature configurations."""
    errors = []

    features_config = _get_config_value(config, "features") or {}
    if isinstance(features_config, dict):
        feature_types = features_config.get("feature_types", [])
    else:
        feature_types = getattr(features_config, "feature_types", [])

    if "temporal" in feature_types and "lra" in feature_types:
        errors.append(
            "Conflicting feature types: temporal and lra cannot be used together",
        )

    if "patvec" in feature_types:
        patvec_config = _get_nested_config_value(features_config, "patvec") or {}
        if patvec_config:
            medcat_config = _get_nested_config_value(patvec_config, "medcat_model")
            if not medcat_config:
                errors.append("patvec feature type requires medcat_model configuration")

    return errors


def _check_batch_compatibility(config: dict[str, Any] | object) -> list[str]:
    """Check batch processing compatibility (prefetch vs IPW conflict)."""
    errors = []

    batch_config = _get_config_value(config, "batch") or {}
    if isinstance(batch_config, dict):
        prefetch_enabled = bool(batch_config.get("prefetch", False))
    else:
        prefetch_enabled = getattr(batch_config, "prefetch", False)

    ipw_config = _get_config_value(config, "ipw") or {}
    if isinstance(ipw_config, dict):
        ipw_enabled = bool(ipw_config.get("enable", False))
    else:
        ipw_enabled = getattr(ipw_config, "enable", False)

    if prefetch_enabled and ipw_enabled:
        errors.append("Prefetch batch processing is not compatible with IPW weighting")

    return errors
