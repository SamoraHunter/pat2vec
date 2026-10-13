"""pat2vec semantic module - embedding models and similarity search."""

__version__ = "0.1.0"

from .concept_index import ConceptIndex
from .document_classification import DocumentClassifier, classify_documents
from .document_discovery import DocumentClusterer, discover_document_families
from .document_similarity import (
    DocumentSimilarity,
    compare_document_fingerprints,
    compute_document_fingerprint,
)
from .filters import PandasFilterAccessor, register_pandas_filters
from .hybrid_ranking import HybridRanking, ReciprocalRankFusion, hybrid_search_fusion
from .hybrid_search import HybridSearch
from .keyword_search import LocalKeywordSearch
from .semantic_search import SemanticSearch

__all__ = [
    "ConceptIndex",
    "DocumentClassifier",
    "DocumentClusterer",
    "DocumentSimilarity",
    "HybridRanking",
    "HybridSearch",
    "LocalKeywordSearch",
    "PandasFilterAccessor",
    "ReciprocalRankFusion",
    "SemanticSearch",
    "classify_documents",
    "compare_document_fingerprints",
    "compute_document_fingerprint",
    "discover_document_families",
    "hybrid_search_fusion",
    "register_pandas_filters",
]
