import logging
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


class DummyDeIdAnonymizer:
    """A dummy anonymizer for testing when MedCAT is not available.

    This class simulates anonymization by replacing PII patterns with placeholders
    without actually using MedCAT's NLP models. Useful for testing workflows and
    unit tests where the actual de-identification is not required.

    Attributes:
        pii_labels: List of PII label types this dummy simulates.
        anonymization_log: List of dictionaries logging each operation.
        logger: A configured logger instance for the class.

    """

    def __init__(
        self,
        model_path: str | Path | None = None,
        log_level: str = "INFO",
    ):
        """Initialize the DummyDeIdAnonymizer.

        Args:
            model_path: Optional path (kept for API compatibility, not used).
            log_level: The logging level for the instance (e.g., "INFO", "DEBUG").

        """
        self.model_path = model_path
        self.pii_labels: list[str] = [
            "Name",
            "Date",
            "Nhs Number",
            "Address Line",
            "Postcode",
            "Telephone Number",
            "Email",
        ]
        self.anonymization_log: list[dict[str, Any]] = []
        self.is_loaded = True
        self.logger = logging.getLogger(f"{__name__}.DummyDeIdAnonymizer")
        self.logger.setLevel(log_level)

    def _redact_text(self, text: str) -> str:
        """Replace PII patterns with [REDACTED_PII] placeholder.

        Args:
            text: The input text to anonymize.

        Returns:
            Text with simulated PII replaced by placeholders.

        """
        if not isinstance(text, str) or not text:
            return text

        import re

        result = text

        NHS_NUMBER_PATTERN = r"\b(?:\d{3}\s*\d{3}\s*\d{4}|\d{10})\b"
        DATE_PATTERN = r"\b\d{1,2}/\d{1,2}/\d{2,4}\b|\b\d{4}-\d{1,2}-\d{1,2}\b"
        POSTCODE_PATTERN = r"\b[A-Z]{1,2}\d{1,2}\s*\d[A-Z]{2}\b"
        PHONE_PATTERN = r"\b(?:\+44\s?7\d{3}|\(?0\d{4}\)?\s?\d{6})\b"
        EMAIL_PATTERN = r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b"

        result = re.sub(NHS_NUMBER_PATTERN, "[REDACTED_PII]", result)
        result = re.sub(DATE_PATTERN, "[REDACTED_PII]", result)
        result = re.sub(POSTCODE_PATTERN, "[REDACTED_PII]", result)
        result = re.sub(PHONE_PATTERN, "[REDACTED_PII]", result)
        result = re.sub(EMAIL_PATTERN, "[REDACTED_PII]", result)

        NAME_PATTERN = r"\b(?:Mr|Mrs|Ms|Miss|Dr)\s+[A-Z][a-z]+\b"
        return re.sub(NAME_PATTERN, "[REDACTED_PII]", result)

    def _tag_text(self, text: str) -> str:
        """Replace PII patterns with type tags instead of asterisks.

        Args:
            text: The input text to anonymize.

        Returns:
            Text with simulated PII replaced by type tags.

        """
        if not isinstance(text, str) or not text:
            return text

        import re

        result = text

        NHS_NUMBER_PATTERN = r"\b(?:\d{3}\s*\d{3}\s*\d{4}|\d{10})\b"
        DATE_PATTERN = r"\b\d{1,2}/\d{1,2}/\d{2,4}\b|\b\d{4}-\d{1,2}-\d{1,2}\b"
        POSTCODE_PATTERN = r"\b[A-Z]{1,2}\d{1,2}\s*\d[A-Z]{2}\b"
        PHONE_PATTERN = r"\b(?:\+44\s?7\d{3}|\(?0\d{4}\)?\s?\d{6})\b"
        EMAIL_PATTERN = r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b"
        NAME_PATTERN = r"\b(?:Mr|Mrs|Ms|Miss|Dr)\s+[A-Z][a-z]+\b"

        result = re.sub(NHS_NUMBER_PATTERN, "<NHS_NUMBER>", result)
        result = re.sub(DATE_PATTERN, "<DATE>", result)
        result = re.sub(POSTCODE_PATTERN, "<POSTCODE>", result)
        result = re.sub(PHONE_PATTERN, "<TELEPHONE_NUMBER>", result)
        result = re.sub(EMAIL_PATTERN, "<EMAIL>", result)
        return re.sub(NAME_PATTERN, "<NAME>", result)

    def anonymize_dataframe(
        self,
        df: pd.DataFrame,
        text_columns: str | list[str],
        redact: bool = True,
        inplace: bool = False,
        suffix: str = "_anonymized",
        n_process: int = 1,
        batch_size: int = 100,
        suppress_gc: bool = True,
        quiet_medcat_progress: bool = False,
    ) -> pd.DataFrame:
        """Anonymizes specified text columns in a pandas DataFrame.

        This dummy implementation simulates anonymization by replacing PII patterns
        with placeholders without using MedCAT's NLP models.

        Args:
            df: The input DataFrame.
            text_columns: A column name (str) or list of column names containing
                the text to be anonymized.
            redact: If True, replaces PII with [REDACTED_PII]. If False, uses type tags.
            inplace: If True, modifies the DataFrame in place. If False, returns a
                new DataFrame with anonymized columns added.
            suffix: The suffix to add to new anonymized column names. Ignored if
                `inplace` is True.
            n_process: Kept for API compatibility (not used in dummy).
            batch_size: Kept for API compatibility (not used in dummy).
            suppress_gc: Kept for API compatibility (not used in dummy).
            quiet_medcat_progress: Kept for API compatibility (not used in dummy).

        Returns:
            A DataFrame with the specified text columns anonymized.

        Raises:
            ValueError: If specified columns are not found in the DataFrame.

        """
        if isinstance(text_columns, str):
            text_columns = [text_columns]

        missing_cols = [col for col in text_columns if col not in df.columns]
        if missing_cols:
            msg = f"Columns not found in DataFrame: {missing_cols}"
            raise ValueError(msg)

        result_df = df if inplace else df.copy()

        for col in text_columns:
            self.logger.info(f"Anonymizing column: {col}")

            anonymized_col_name = col if inplace else f"{col}{suffix}"

            if redact:
                result_df[anonymized_col_name] = result_df[col].apply(self._redact_text)
            else:
                result_df[anonymized_col_name] = result_df[col].apply(self._tag_text)

            self.anonymization_log.append(
                {
                    "operation": "dataframe",
                    "column": col,
                    "rows_processed": len(df),
                    "timestamp": pd.Timestamp.now(),
                },
            )

        return result_df


#: Global cache for DeIdAnonymizer instances (one per model path)
_cached_anonymizers: dict[str, Any] = {}


TABLE_TEXT_COLUMNS = {
    "raw_epr_docs": ["body_analysed"],
    "raw_mct_docs": ["body_analysed", "observation_valuetext_analysed"],
    "raw_textual_obs": [
        "body_analysed",
        "textualObs",
        "free_text",
        "basicobs_value_analysed",
        "basicobs_itemname_analysed",
    ],
    "raw_reports": [
        "body_analysed",
        "textualObs",
        "basicobs_value_analysed",
        "obscatalogmasteritem_displayname",
    ],
    "raw_epic_clinical_notes": ["document_Content", "body_analysed", "document_Name"],
    "raw_epic_medical_history": ["document_Comment", "body_analysed"],
    "raw_epic_orders": ["document_Content", "body_analysed"],
    "raw_epic_imaging_reports": ["document_Content", "body_analysed"],
    "raw_epic_clinical_notes_appointments": ["document_Content", "body_analysed"],
    "raw_epic_lab_results": ["document_Content", "body_analysed", "document_Name"],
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
        model_path: Path to the DeIdModel pack. Use "dummy" to use DummyDeIdAnonymizer.
        cached_anonymizers: Dict mapping model paths to anonymizer instances.
            If None, uses module-level cache.

    Returns:
        A loaded DeIdAnonymizer instance.

    """
    if cached_anonymizers is None:
        global _cached_anonymizers
        if "_cached_anonymizers" not in globals():
            _cached_anonymizers = {}
        cached_anonymizers = _cached_anonymizers

    model_path_str = str(Path(model_path).resolve())

    if model_path_str not in cached_anonymizers:
        if DeIdAnonymizer is None or "dummy" in str(model_path).lower():
            logger.info(
                "Using DummyDeIdAnonymizer (MedCAT not available or dummy requested)",
            )
            anonymizer = DummyDeIdAnonymizer(model_path=model_path)
        else:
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
    if DeIdAnonymizer is None and "dummy" not in str(model_path).lower():
        msg = "MedCAT is required but not installed. Install with: pip install medcat"
        raise ImportError(msg)

    text_columns = get_text_columns_for_table(table_name)

    if text_columns is None:
        msg = (
            f"Unknown table name '{table_name}'. "
            f"Available document tables: {list(TABLE_TEXT_COLUMNS.keys())}"
        )
        raise ValueError(msg)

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
            value_error_msg = "Either 'anonymizer' or 'model_path' must be provided"
            raise ValueError(value_error_msg)

        model_path_obj = Path(model_path)
        if not model_path_obj.exists():
            msg = f"DeIdModel file not found: {model_path}"
            raise FileNotFoundError(msg)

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
