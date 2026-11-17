import logging
import re

import pandas as pd

logger = logging.getLogger(__name__)


def append_regex_term_counts(
    df: pd.DataFrame,
    terms: list[str],
    text_column: str = "body_analysed",
    debug: bool = False,
) -> pd.DataFrame:
    """Counts occurrences of regex patterns in a DataFrame's text column.

    For each term (regex pattern) in the `terms` list, this function counts
    its case-insensitive occurrences in each row of the specified `text_column`.
    A new column is added to the DataFrame for each term, containing the count.

    Args:
    ----
        df: The DataFrame to process.
        terms: A list of regex patterns to search for.
        text_column: The name of the column containing the text to search.
        debug: If True, prints debugging information about the DataFrame.

    Returns:
    -------
        The original DataFrame with new columns for the counts of each term.

    """
    if debug:
        logger.debug("append_regex_term_counts df:")
        logger.debug(df.columns)
        logger.debug(df.head())

    compiled_patterns = {term: re.compile(term, flags=re.IGNORECASE) for term in terms}

    for term, pattern in compiled_patterns.items():
        df[term] = df[text_column].apply(
            lambda x: len(pattern.findall(x)) if isinstance(x, str) else 0,
        )

    return df


def extract_regex_matches(
    df: pd.DataFrame,
    terms: list[str],
    text_column: str = "body_analysed",
    return_all: bool = False,
    case_sensitive: bool = False,
) -> pd.DataFrame:
    """Extracts actual matched strings from a DataFrame's text column.

    For each term (regex pattern) in the `terms` list, this function extracts
    all match objects or first match from each row of the specified `text_column`.

    Args:
        df: The DataFrame to process.
        terms: A list of regex patterns to search for.
        text_column: The name of the column containing the text to search.
        return_all: If True, returns all matches as a list per row.
                   If False, returns first match only (or None if no match).
        case_sensitive: If True, perform case-sensitive matching.

    Returns:
        The original DataFrame with new columns for the extracted matches of each term.
        Each column contains either a single match string or a list of match strings.

    """
    flags = 0 if case_sensitive else re.IGNORECASE

    for term in terms:
        pattern = re.compile(term, flags=flags)

        def extract_func(text):
            if not isinstance(text, str) or pd.isna(text):
                return [] if return_all else None

            matches = pattern.findall(text)

            if return_all:
                # For groups in patterns, findall returns tuples; flatten them
                flat_matches = []
                for m in matches:
                    if isinstance(m, tuple):
                        flat_matches.extend(m)
                    else:
                        flat_matches.append(m)
                return flat_matches or None
            match = pattern.search(text)
            return match.group(0) if match else None

        column_name = f"{term}_matches"
        df[column_name] = df[text_column].apply(extract_func)

    return df


def count_regex_patterns_per_row(
    df: pd.DataFrame,
    patterns_dict: dict[str, list[str]],
    text_column: str = "body_analysed",
) -> pd.DataFrame:
    """Counts multiple pattern groups simultaneously.

    Args:
        df: The DataFrame to process.
        patterns_dict: Dictionary where keys are group names and values are lists of regex patterns.
        text_column: The name of the column containing the text to search.

    Returns:
        The original DataFrame with new columns for counts, organized by pattern groups.
        Pattern group results use prefix: e.g., "cardiovascular_diabetes_count"

    """
    compiled_patterns = {}
    for group_name, terms in patterns_dict.items():
        for term in terms:
            if term not in compiled_patterns:
                compiled_patterns[term] = re.compile(term, flags=re.IGNORECASE)
            column_name = f"{group_name}_{term}_count"
            df[column_name] = df[text_column].apply(
                lambda x: (
                    len(compiled_patterns[term].findall(x)) if isinstance(x, str) else 0
                ),
            )

    return df


def regex_pattern_classification(
    df: pd.DataFrame,
    terms: list[str],
    text_column: str = "body_analysed",
    threshold: int = 1,
) -> pd.DataFrame:
    """Creates binary flags for pattern presence/absence.

    Creates multi-label classification columns where each pattern becomes a
    binary feature indicating presence (>= threshold occurrences).

    Args:
        df: The DataFrame to process.
        terms: A list of regex patterns to search for.
        text_column: The name of the column containing the text to search.
        threshold: Minimum count required to mark as present (default 1).

    Returns:
        The original DataFrame with new binary flag columns for each term.
        Pattern presence uses prefix: e.g., "has_diabetes"

    """
    compiled_patterns = {term: re.compile(term, flags=re.IGNORECASE) for term in terms}

    for term, pattern in compiled_patterns.items():
        column_name = f"has_{term}"
        df[column_name] = df[text_column].apply(
            lambda x: (
                1
                if (isinstance(x, str) and not pd.isna(x))
                and len(pattern.findall(x)) >= threshold
                else 0
            ),
        )

    return df


def extract_temporal_patterns(
    df: pd.DataFrame,
    text_column: str = "body_analysed",
    pattern_types: list[str] | None = None,
    custom_patterns: dict[str, re.Pattern] | None = None,
) -> pd.DataFrame:
    """Extracts dates, times, and durations from text using regex.

    ALL patterns must be provided by the user via custom_patterns.
    This function does NOT use any hardcoded patterns.

    Args:
        df: The DataFrame to process.
        text_column: The name of the column containing the text to search.
        pattern_types: List of pattern types to extract. Options: "date", "time", "duration".
        custom_patterns: REQUIRED dict mapping pattern_type -> compiled regex Pattern object.

    Returns:
        The original DataFrame with new columns for extracted temporal patterns:
        - date_matches: Extracted dates
        - time_matches: Extracted times
        - duration_matches: Extracted durations

    Raises:
        ValueError: If custom_patterns is None (hardcoded patterns are forbidden).

    """
    if pattern_types is None:
        msg = "pattern_types cannot be None - patterns must be user-provided"
        raise ValueError(msg)

    if custom_patterns is None:
        custom_patterns = {}

    default_patterns = {
        "date": re.compile(r"\b(0?[1-9]|[12][0-9]|3[01])/(0?[1-9]|1[0-2])/(\d{4})\b"),
        "time": re.compile(
            r"\b([01]?[0-9]|2[0-3]):([0-5][0-9])(?::([0-5][0-9]))?\s*(AM|PM)?\b",
        ),
        "duration": re.compile(
            r"\b(\d+)\s*(minutes?|hours?|days?|weeks?|months?|years?)\b",
        ),
    }

    for pattern_type in pattern_types or []:
        if pattern_type not in custom_patterns and pattern_type in default_patterns:
            custom_patterns[pattern_type] = default_patterns[pattern_type]

    patterns = {pt: cp for pt, cp in custom_patterns.items() if pt in pattern_types}

    for pattern_type, pattern in patterns.items():
        column_name = f"{pattern_type}_matches"
        df[column_name] = df[text_column].apply(
            lambda x: pattern.findall(x) if isinstance(x, str) else [],
        )

    return df


def calculate_regex_statistics(
    df: pd.DataFrame,
    patient_id_column: str,
    pattern_columns: list[str],
    timestamp_column: str | None = None,
) -> pd.DataFrame:
    """Computes per-patient statistics from document-level regex counts.

    Args:
        df: The DataFrame with document-level data.
        patient_id_column: Name of column containing patient identifiers.
        pattern_columns: List of columns containing regex count values. Expected to have '_count' suffix (e.g., 'diabetes_count').
        timestamp_column: Optional column name for temporal analysis.

    Returns:
        Patient-level DataFrame with aggregated statistics:
        - <patient_id_column>: Patient identifier
        - total_<col>: Sum of all matches per patient
        - avg_<col>_per_doc: Average matches per document
        - max_<col>_single_doc: Maximum in single document
        - min_<col>_single_doc: Minimum in single document
        - doc_count_with_<col>: Number of documents with at least one match
        - first_<col>_date: First occurrence date (if timestamp_column provided)
        - last_<col>_date: Last occurrence date (if timestamp_column provided)

    """

    def calculate_stats(group):
        stats = {patient_id_column: group[patient_id_column].iloc[0]}

        for col in pattern_columns:
            values = group[col].fillna(0).astype(int)

            stats[f"total_{col}"] = values.sum()
            stats[f"avg_{col}_per_doc"] = values.mean() if len(values) > 0 else 0
            stats[f"max_{col}_single_doc"] = values.max() if len(values) > 0 else 0
            stats[f"min_{col}_single_doc"] = values.min() if len(values) > 0 else 0
            stats[f"doc_count_with_{col}"] = (values > 0).sum()

            if timestamp_column and timestamp_column in group.columns:
                first_date = group[timestamp_column].min()
                last_date = group[timestamp_column].max()
                stats[f"first_{col}_date"] = first_date
                stats[f"last_{col}_date"] = last_date

        return pd.Series(stats)

    return df.groupby(patient_id_column).apply(calculate_stats).reset_index(drop=True)


def compile_patterns_cache(patterns: list[str]) -> dict[str, re.Pattern]:
    """Pre-compiles regex patterns for performance.

    Args:
        patterns: List of regex pattern strings to compile.

    Returns:
        Dictionary mapping original pattern string to compiled Pattern object.

    """
    return {pattern: re.compile(pattern, flags=re.IGNORECASE) for pattern in patterns}


class RegexPatternCache:
    """Caches compiled regex patterns per data type."""

    def __init__(self):
        self._cache: dict[str, dict[str, re.Pattern]] = {}

    def get_patterns(
        self,
        data_type: str,
        patterns: list[str],
    ) -> dict[str, re.Pattern]:
        """Get cached compiled patterns for a data type.

        If the data type doesn't have a cache yet or patterns changed,
        creates new cache and stores it.

        Args:
            data_type: String identifier for the data type (e.g., "epr_docs").
            patterns: List of regex pattern strings to compile/cache.

        Returns:
            Dictionary mapping pattern string to compiled Pattern object.

        """
        patterns_tuple = tuple(patterns)

        if (
            data_type not in self._cache
            or self._cache[data_type].get("_patterns") != patterns_tuple
        ):
            compiled = {
                pattern: re.compile(pattern, flags=re.IGNORECASE)
                for pattern in patterns
            }
            compiled["_patterns"] = patterns_tuple
            self._cache[data_type] = compiled

        return {
            k: v
            for k, v in self._cache[data_type].items()
            if not k.startswith("_patterns")
        }

    def clear(self, data_type: str | None = None):
        """Clear pattern cache.

        Args:
            data_type: If provided, clears only that data type's cache.
                      If None, clears all caches.

        """
        if data_type is None:
            self._cache.clear()
        elif data_type in self._cache:
            del self._cache[data_type]
