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
)
from .section_classify import (
    SectionMatchResult,
    classify_by_sections,
    classify_by_sections_batch,
    combine_section_and_embedding_scores,
    extract_sections,
    get_section_stats_for_doc,
    match_sections_to_requirements,
)

__all__ = [
    "DocTypeQuery",
    "SectionMatchResult",
    "aggregate_classification_votes",
    "classify_by_sections",
    "classify_by_sections_batch",
    "classify_documents",
    "combine_section_and_embedding_scores",
    "compute_adaptive_threshold",
    "compute_thresholds_per_query",
    "estimate_prediction_confidence",
    "extract_sections",
    "get_section_stats_for_doc",
    "get_standard_query",
    "mark_unclassified_documents",
    "match_sections_to_requirements",
    "suggest_query_from_examples",
    "top1_classification",
]
