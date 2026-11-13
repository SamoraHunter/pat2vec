"""N-gram pattern detection for document classification.

Generates n-gram patterns from query definitions to score documents
based on semantic phrase matching without hardcoded keywords.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


def get_ngram_patterns_from_query(
    query_definition: str,
    aliases: list[str],
    ngram_size: int = 2,
) -> dict:
    """Generate n-gram patterns from query definition and aliases.

    Extracts consecutive word pairs (bigrams) after removing stopwords.
    These patterns serve as semantic indicators without hardcoded keywords.

    Args:
        query_definition: Query definition text
        aliases: List of query aliases
        ngram_size: Size of n-grams to generate (default 2 for bigrams)

    Returns:
        Dict with 'text_patterns' key containing list of n-gram strings

    """
    all_text = f"{query_definition} {' '.join(aliases)}".lower()

    stopwords = {"the", "and", "with", "for", "of", "to", "in"}
    words = [
        w
        for w in re.findall(r"\b\w+\b", all_text)
        if len(w) > 2 and w.lower() not in stopwords
    ]

    patterns = []
    for i in range(len(words) - ngram_size + 1):
        pattern = " ".join(words[i : i + ngram_size])
        if len(pattern) > 4:
            patterns.append(pattern)

    return {"text_patterns": patterns}


def score_by_ngram_patterns(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on n-gram pattern matching.

    Matches consecutive word phrases from the query definition against
    document text. Higher coverage indicates better semantic alignment.

    Args:
        df: Document DataFrame
        query_name: Name of the query being scored
        definition: Query definition text
        aliases: List of query aliases
        config: Optional config dict with 'ngram_weight' key

    Returns:
        Dict with 'ngram_score' key containing normalized scores [0,1]

    """
    if aliases is None:
        aliases = []

    ngram_size = 2
    if config and "ngram_size" in config:
        ngram_size = config["ngram_size"]

    patterns_data = get_ngram_patterns_from_query(definition, aliases, ngram_size)
    text_patterns = patterns_data.get("text_patterns", [])

    if not text_patterns:
        return {"ngram_score": np.zeros(len(df), dtype=np.float32)}

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", "")).lower()

        match_count = sum(1 for p in text_patterns if p.lower() in text)

        coverage = min(match_count / len(text_patterns), 1.0) if text_patterns else 0.0

        scores.append(coverage + (0.1 if match_count >= 2 else 0))

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"ngram_score": np.clip(normalized_scores, 0.0, 1.0)}


def score_by_ngram_fuzzy(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents using fuzzy n-gram matching (partial word matches).

    More lenient than score_by_ngram_patterns - allows partial matches
    at the beginning of words.

    Args:
        df: Document DataFrame
        query_name: Name of the query being scored
        definition: Query definition text
        aliases: List of query aliases
        config: Optional config dict

    Returns:
        Dict with 'ngram_fuzzy_score' key containing normalized scores [0,1]

    """
    if aliases is None:
        aliases = []

    patterns_data = get_ngram_patterns_from_query(definition, aliases)
    text_patterns = patterns_data.get("text_patterns", [])

    if not text_patterns:
        return {"ngram_fuzzy_score": np.zeros(len(df), dtype=np.float32)}

    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", "")).lower()
        words = re.findall(r"\b\w+\b", text)

        match_count = 0
        for pattern in text_patterns:
            pattern_words = pattern.split()
            if len(pattern_words) < 2:
                continue

            for i in range(len(words) - len(pattern_words) + 1):
                window = words[i : i + len(pattern_words)]
                if all(
                    w.startswith(pw[:3]) or pw.startswith(w[:3])
                    for w, pw in zip(window, pattern_words, strict=True)
                    if len(pw) > 2 and len(w) > 2
                ):
                    match_count += 1
                    break

        coverage = min(match_count / len(text_patterns), 1.0) if text_patterns else 0.0

        scores.append(coverage + (0.15 if match_count >= 1 else 0))

    from .embed import normalize_scores_percentile

    normalized_scores = normalize_scores_percentile(
        np.array(scores),
        q_low=5,
        q_high=95,
    )

    return {"ngram_fuzzy_score": np.clip(normalized_scores, 0.0, 1.0)}
