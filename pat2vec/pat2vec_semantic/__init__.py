"""pat2vec semantic module - embedding models and similarity search."""

__version__ = "0.1.0"

from .concept_index import ConceptIndex
from .filters import PandasFilterAccessor, register_pandas_filters
from .hybrid_ranking import HybridRanking, ReciprocalRankFusion, hybrid_search_fusion
from .hybrid_search import HybridSearch
from .keyword_search import LocalKeywordSearch
from .semantic_search import SemanticSearch

__all__ = [
    "ConceptIndex",
    "HybridRanking",
    "HybridSearch",
    "LocalKeywordSearch",
    "PandasFilterAccessor",
    "ReciprocalRankFusion",
    "SemanticSearch",
    "hybrid_search_fusion",
    "register_pandas_filters",
]
