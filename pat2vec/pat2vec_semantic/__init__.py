"""pat2vec semantic module - semantic analysis methods for patient documents."""

__version__ = "0.1.0"

# Core searching methods
from .concept_index import ConceptIndex
from .doctype.embed import DenseEmbedder
from .doctype.rerank import LLMJudge, route_to_judge
from .doctype.rules import fuse_rule_scores

# Run battery functions
from .run_battery import run_battery_from_pat2vec, run_semantic_battery
from .searching.document_classification import DocumentClassifier, classify_documents
from .searching.document_searcher import DocumentSearcher, QueryTemplateBuilder
from .searching.document_similarity import DocumentSimilarity
from .searching.document_type_scoring import (
    classify_documents_by_type,
    compute_likelihood_scores,
    export_scored_documents,
    generate_summary_statistics,
    get_top_matches,
)
from .searching.filters import PandasFilterAccessor, register_pandas_filters
from .searching.hybrid_ranking import (
    HybridRanking,
    ReciprocalRankFusion,
    hybrid_search_fusion,
)
from .searching.hybrid_search import HybridSearch
from .searching.keyword_search import LocalKeywordSearch
from .searching.semantic_search import SemanticSearch

__all__ = [
    "ConceptIndex",
    "DenseEmbedder",
    "DocumentClassifier",
    "DocumentSearcher",
    "DocumentSimilarity",
    "HybridRanking",
    "HybridSearch",
    "LLMJudge",
    "LocalKeywordSearch",
    "PandasFilterAccessor",
    "QueryTemplateBuilder",
    "ReciprocalRankFusion",
    "SemanticSearch",
    "classify_documents",
    "classify_documents_by_type",
    "compute_likelihood_scores",
    "export_scored_documents",
    "fuse_rule_scores",
    "generate_summary_statistics",
    "get_top_matches",
    "hybrid_search_fusion",
    "register_pandas_filters",
    "route_to_judge",
    "run_battery_from_pat2vec",
    "run_semantic_battery",
]
