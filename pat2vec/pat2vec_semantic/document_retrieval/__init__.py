"""Medical semantic document retrieval system.

This module provides a complete document retrieval pipeline:
1. Configurable pretrained embedding model loading and fine-tuning
2. Scalable document indexing with batching and caching
3. Semantic search over indexed document collection
4. Evaluation framework for measuring retrieval performance

The system uses existing sentence-transformers infrastructure while adding
advanced features like fine-tuning, version management, and incremental indexing.
"""

from .config import IndexingConfig, RetrievalConfig, TrainingConfig
from .evaluation import RetrievalEvaluator
from .indexer import DocumentIndexer
from .model_loader import (
    ModelLoader,
    get_default_model_name,
    load_embedding_model,
)
from .retriever import SemanticRetriever
from .training_pipeline import DocumentRetrievalTrainer, train_embedding_model

__all__ = [
    "DocumentIndexer",
    "DocumentRetrievalTrainer",
    "IndexingConfig",
    "ModelLoader",
    "RetrievalConfig",
    "RetrievalEvaluator",
    "SemanticRetriever",
    "TrainingConfig",
    "get_default_model_name",
    "load_embedding_model",
    "train_embedding_model",
]
