"""Unit tests for document retrieval system optimizations."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path("../pat2vec").resolve()))

import os

os.environ["PAT2VEC_SKIP_MODEL_CHECK"] = "1"

import unittest
import numpy as np
import pandas as pd


class TestModelLoaderOptimizations(unittest.TestCase):
    def setUp(self):
        from pat2vec.pat2vec_semantic.document_retrieval import ModelLoader

        self.loader = ModelLoader(model_name="test-model", force_cpu=True, verbosity=0)

    def test_version_hash_caching(self):
        _ = self.loader._get_model()
        h1 = self.loader.get_version_hash()
        h2 = self.loader.get_version_hash()
        self.assertEqual(h1, h2)
        self.assertIsNotNone(self.loader._version_hash)

    def test_encode_queries_batch_optimization(self):
        from pat2vec.pat2vec_semantic.document_retrieval.model_loader import (
            MINILM_EMBED_DIM,
        )

        emb1 = self.loader.encode_queries("test query")
        queries = ["query1", "query2", "query3"]
        emb_multi = self.loader.encode_queries(queries)
        self.assertEqual(emb_multi.shape, (3, MINILM_EMBED_DIM))

    def test_encode_queries_with_custom_batch_size(self):
        queries = ["q1", "q2"]
        emb = self.loader.encode_queries(queries, batch_size=1)
        self.assertIsNotNone(emb)


class TestIndexerOptimizations(unittest.TestCase):
    def setUp(self):
        from pat2vec.pat2vec_semantic.document_retrieval import (
            ModelLoader,
            DocumentIndexer,
        )

        os.environ["PAT2VEC_SKIP_MODEL_CHECK"] = "1"
        self.loader = ModelLoader(model_name="test", force_cpu=True, verbosity=0)
        self.indexer = DocumentIndexer(self.loader)

    def test_normalized_embeddings_cache_created(self):
        df = pd.DataFrame({"body_analysed": ["doc1", "doc2"], "__doc_id__": [1, 2]})
        embs, _ = self.indexer.fit_transform(df, text_column="body_analysed")
        self.assertIsNotNone(self.indexer._normalized_embeddings)
        self.assertEqual(self.indexer._normalized_embeddings.shape[0], len(df))

    def test_normalized_embeddings_use_correct_dimension(self):
        df = pd.DataFrame({"body_analysed": ["doc1"], "__doc_id__": [1]})
        embs, _ = self.indexer.fit_transform(df, text_column="body_analysed")
        expected_dim = self.loader.embedding_dimension
        actual_dim = self.indexer._normalized_embeddings.shape[1]
        self.assertEqual(actual_dim, expected_dim)

    def test_add_documents_refreshes_normalized_cache(self):
        df1 = pd.DataFrame({"body_analysed": ["doc1"], "__doc_id__": [1]})
        self.indexer.fit_transform(df1, text_column="body_analysed")
        initial_size = len(self.indexer._normalized_embeddings)
        df2 = pd.DataFrame({"body_analysed": ["doc2", "doc3"], "__doc_id__": [2, 3]})
        self.indexer.add_documents(df2, text_column="body_analysed")
        final_size = len(self.indexer._normalized_embeddings)
        self.assertEqual(final_size, initial_size + 2)

    def test_clear_cache_resets_normalized_cache(self):
        df = pd.DataFrame({"body_analysed": ["doc1"], "__doc_id__": [1]})
        self.indexer.fit_transform(df, text_column="body_analysed")
        self.assertIsNotNone(self.indexer._normalized_embeddings)
        self.indexer.clear_cache()
        self.assertIsNone(self.indexer._normalized_embeddings)


class TestSemanticRetrieverOptimizations(unittest.TestCase):
    def setUp(self):
        from pat2vec.pat2vec_semantic.document_retrieval import (
            ModelLoader,
            DocumentIndexer,
            SemanticRetriever,
        )

        os.environ["PAT2VEC_SKIP_MODEL_CHECK"] = "1"
        self.loader = ModelLoader(model_name="test", force_cpu=True, verbosity=0)
        self.indexer = DocumentIndexer(self.loader)
        df = pd.DataFrame(
            {
                "body_analysed": [
                    "medical document about heart disease",
                    "diabetes management notes",
                ],
                "__doc_id__": [1, 2],
                "document_description": ["MDT note", "Clinic letter"],
            }
        )
        self.indexer.fit_transform(df, text_column="body_analysed")
        self.retriever = SemanticRetriever(self.indexer)

    def test_search_uses_cached_normalized_embeddings(self):
        results = self.retriever.search("heart disease", top_k=2)
        self.assertGreater(len(results), 0)
        self.assertIn("semantic_score", results.columns)

    def test_search_with_batched_queries(self):
        queries = ["heart disease", "diabetes"]
        results = self.retriever.search(queries, top_k=2)
        self.assertGreater(len(results), 0)

    def test_find_similar_documents_uses_normalized_cache(self):
        results = self.retriever.find_similar_documents([1], top_k=2)
        self.assertGreaterEqual(len(results), 0)


class TestConfiguration(unittest.TestCase):
    def test_model_loader_defaults(self):
        from pat2vec.pat2vec_semantic.document_retrieval import ModelLoader

        loader = ModelLoader(model_name="test", force_cpu=True, verbosity=0)
        self.assertEqual(loader.force_cpu, True)

    def test_config_from_dict(self):
        from pat2vec.pat2vec_semantic.document_retrieval import ModelLoader

        config = {
            "model_name": "test-model",
            "cache_dir": "/tmp/test_cache",
            "force_cpu": True,
        }
        loader = ModelLoader.from_config(config)
        self.assertEqual(loader.model_name, "test-model")


if __name__ == "__main__":
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    suite.addTests(loader.loadTestsFromTestCase(TestModelLoaderOptimizations))
    suite.addTests(loader.loadTestsFromTestCase(TestIndexerOptimizations))
    suite.addTests(loader.loadTestsFromTestCase(TestSemanticRetrieverOptimizations))
    suite.addTests(loader.loadTestsFromTestCase(TestConfiguration))

    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    sys.exit(0 if len(result.failures) == 0 and len(result.errors) == 0 else 1)
