"""pat2vec semantic module - embedding models and similarity search."""

__version__ = "0.1.0"

from pat2vec.pat2vec_semantic.concept_index import ConceptIndex
from pat2vec.pat2vec_semantic.searching.document_classification import (
    DocumentClassifier,
    classify_documents,
)

from .document_discovery import DocumentClusterer
from .document_searcher import DocumentSearcher, QueryTemplateBuilder
from .document_similarity import (
    DocumentSimilarity,
    compare_document_fingerprints,
    compute_document_fingerprint,
)
from .document_type_discovery import (
    classify_document_families,
    find_document_types,
    integrate_document_types_and_families,
)
from .document_type_scoring import (
    classify_documents_by_type,
    compute_likelihood_scores,
    export_scored_documents,
    generate_summary_statistics,
    get_top_matches,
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
    "DocumentSearcher",
    "DocumentSimilarity",
    "HybridRanking",
    "HybridSearch",
    "LocalKeywordSearch",
    "PandasFilterAccessor",
    "QueryTemplateBuilder",
    "ReciprocalRankFusion",
    "SemanticSearch",
    "classify_document_families",
    "classify_documents",
    "classify_documents_by_type",
    "compare_document_fingerprints",
    "compute_document_fingerprint",
    "compute_likelihood_scores",
    "export_scored_documents",
    "find_document_types",
    "generate_summary_statistics",
    "get_top_matches",
    "hybrid_search_fusion",
    "integrate_document_types_and_families",
    "register_pandas_filters",
]
