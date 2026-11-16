"""Query-driven document classification for pat2vec."""

from .pipeline import (
    aggregate_classification_votes,
    classify_documents,
    mark_unclassified_documents,
    top1_classification,
)
from .queries import DocTypeQuery, get_standard_query, suggest_query_from_examples
from .rules import (
    compute_adaptive_threshold,
    compute_thresholds_per_query,
    estimate_prediction_confidence,
    fuse_rule_scores,
)

__all__ = [
    "DocTypeQuery",
    "aggregate_classification_votes",
    "classify_documents",
    "compute_adaptive_threshold",
    "compute_thresholds_per_query",
    "estimate_prediction_confidence",
    "fuse_rule_scores",
    "get_standard_query",
    "mark_unclassified_documents",
    "suggest_query_from_examples",
    "top1_classification",
]
