"""Query-driven document classification for pat2vec."""

from .pipeline import classify_documents, top1_classification
from .queries import DocTypeQuery, get_standard_query

__all__ = [
    "DocTypeQuery",
    "classify_documents",
    "get_standard_query",
    "top1_classification",
]
