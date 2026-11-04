from pathlib import Path
from typing import Any

import pandas as pd

try:
    from pat2vec.util.anonymisation_deid_documents import DeIdAnonymizer, _logger

    logger = _logger
except ImportError:
    from logging import getLogger

    logger = getLogger(__name__)
    DeIdAnonymizer = None


#: Global cache for DeIdAnonymizer instances (one per model path)
_cached_anonymizers: dict[str, Any] = {}


TABLE_TEXT_COLUMNS = {
    "raw_epr_docs": ["body_analysed"],
    "raw_mct_docs": ["body_analysed"],
    "raw_textual_obs": ["textualObs", "free_text"],
    "raw_reports": ["textualObs", "basicobs_value_analysed"],
    "raw_epic_clinical_notes": ["document_Content", "body_analysed"],
    "raw_epic_medical_history": ["document_Comment", "body_analysed"],
    "raw_epic_orders": ["document_Content", "body_analysed"],
    "raw_epic_imaging_reports": ["document_Content", "body_analysed"],
    "raw_epic_clinical_notes_appointments": ["document_Content", "body_analysed"],
    # Annotation tables that may contain text samples
    "ann_epr_docs": ["text_sample", "full_doc"],
    "ann_mct_docs": ["text_sample", "full_doc"],
    "ann_textual_obs": ["text_sample", "full_doc"],
    "ann_reports": ["text_sample", "full_doc"],
    "ann_epic_clinical_notes": ["text_sample", "full_doc"],
    "ann_epic_medical_history": ["text_sample", "full_doc"],
    "ann_epic_orders": ["text_sample", "full_doc"],
    "ann_epic_imaging_reports": ["text_sample", "full_doc"],
    "ann_epic_clinical_notes_appointments": ["text_sample", "full_doc"],
}


def get_text_columns_for_table(table_name: str) -> list[str] | None:
    """Get the text column(s) to anonymize for a given raw data table.

    Args:
        table_name: The table name without schema prefix (e.g., 'raw_epr_docs').

    Returns:
        List of column names to anonymize, or None if table not recognized.

    """
    return TABLE_TEXT_COLUMNS.get(table_name)


def get_or_create_anonymizer(
    model_path: str | Path,
    cached_anonymizers: dict[str, Any] | None = None,
) -> Any:
    """Get a pre-cached DeIdAnonymizer or create one if needed.

    Args:
        model_path: Path to the DeIdModel pack.
        cached_anonymizers: Dict mapping model paths to anonymizer instances.
            If None, uses module-level cache.

    Returns:
        A loaded DeIdAnonymizer instance.

    Raises:
        ImportError: If MedCAT is not installed.

    """
    if DeIdAnonymizer is None:
        msg = "MedCAT is required but not installed. Install with: pip install medcat"
        raise ImportError(msg)

    if cached_anonymizers is None:
        global _cached_anonymizers
        if "_cached_anonymizers" not in globals():
            _cached_anonymizers = {}
        cached_anonymizers = _cached_anonymizers

    model_path_str = str(Path(model_path).resolve())

    if model_path_str not in cached_anonymizers:
        logger.info(f"Loading DeIdModel from: {model_path}")
        anonymizer = DeIdAnonymizer(model_path=model_path)
        cached_anonymizers[model_path_str] = anonymizer

    return cached_anonymizers[model_path_str]


def clear_cached_anonymizers() -> None:
    """Clear all cached DeIdAnonymizer instances to free memory."""
    global _cached_anonymizers
    if "_cached_anonymizers" in globals():
        _cached_anonymizers.clear()


def anonymize_dataframe_for_raw_table(
    df: pd.DataFrame,
    table_name: str,
    model_path: str | Path | None = None,
    redact: bool = True,
    suffix: str = "_anonymized",
    inplace: bool = False,
    anonymizer: Any | None = None,
) -> pd.DataFrame:
    """Anonymize text columns in a DataFrame for a specific raw data table.

    Args:
        df: Input DataFrame containing document data.
        table_name: Table name (without schema) to determine which columns to anonymize.
        model_path: Path to the DeIdModel pack. Required if anonymizer is not provided.
        redact: If True, replaces PII with asterisks. If False, uses type tags.
        suffix: Suffix appended to new anonymized column names (ignored if inplace).
        inplace: If True, overwrites original columns instead of adding new ones.
        anonymizer: Optional pre-loaded DeIdAnonymizer instance. If provided,
            model_path is ignored and the cached model is reused.

    Returns:
        DataFrame with text columns anonymized. New columns have _anonymized suffix
        unless inplace=True.

    Note:
        For efficiency, use an existing anonymizer instance when processing multiple
        tables/files. This avoids reloading the heavy DeIdModel repeatedly.

    """
    if DeIdAnonymizer is None:
        msg = "MedCAT is required but not installed. Install with: pip install medcat"
        raise ImportError(msg)

    text_columns = get_text_columns_for_table(table_name)

    if text_columns is None:
        available_tables = list(TABLE_TEXT_COLUMNS.keys())
        message = (
            f"Unknown table name '{table_name}'. Available tables: {available_tables}"
        )
        raise ValueError(message)

    cols_to_anonymize = [col for col in text_columns if col in df.columns]

    if not cols_to_anonymize:
        logger.debug(
            f"No matching text columns found in DataFrame for table '{table_name}'. "
            f"Expected: {text_columns}",
        )
        return df

    # Use provided anonymizer or get/create one from cache
    if anonymizer is None:
        if model_path is None:
            ValueError_MSG = "Either 'anonymizer' or 'model_path' must be provided"
            raise ValueError(ValueError_MSG)
        anonymizer = get_or_create_anonymizer(model_path)

    logger.info(
        f"Anonymizing {len(cols_to_anonymize)} text columns in table '{table_name}'",
    )

    return anonymizer.anonymize_dataframe(
        df=df,
        text_columns=cols_to_anonymize,
        redact=redact,
        suffix=suffix,
        inplace=inplace,
    )
