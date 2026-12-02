"""pat2vec semantic module - semantic analysis methods for patient documents."""

__version__ = "0.1.0"

# Core searching methods
# Doctype methods
from .concept_index import ConceptIndex
from .doctype.embed import DenseEmbedder
from .doctype.rerank import LLMJudge, route_to_judge
from .doctype.rules import fuse_rule_scores

# Run battery functions
from .run_battery import run_battery_from_pat2vec, run_semantic_battery
from .searching.document_similarity import DocumentSimilarity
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
    "DocumentSimilarity",
    "HybridRanking",
    "HybridSearch",
    "LLMJudge",
    "LocalKeywordSearch",
    "PandasFilterAccessor",
    "ReciprocalRankFusion",
    "SemanticSearch",
    "fuse_rule_scores",
    "hybrid_search_fusion",
    "register_pandas_filters",
    "route_to_judge",
    "run_battery_from_pat2vec",
    "run_semantic_battery",
]
