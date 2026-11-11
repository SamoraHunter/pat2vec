"""Unit tests for memory-efficient clustering methods."""

import os
import unittest
from unittest import mock

import numpy as np
import pandas as pd


class TestClusterDocsBatched(unittest.TestCase):
    """Test cluster_docs_batched() function."""

    @classmethod
    def setUpClass(cls):
        """Set up test fixtures and skip local model check."""
        os.environ["PAT2VEC_SKIP_MODEL_CHECK"] = "1"
        from pat2vec.pat2vec_clustering.cluster_by_queries import (
            cluster_docs_batched,
        )

        cls.cluster_docs_batched = cluster_docs_batched

    def setUp(self):
        """Set up test fixtures per-test."""
        self.cluster_docs_batched = self.__class__.cluster_docs_batched

    @mock.patch("sentence_transformers.SentenceTransformer")
    def test_happy_path_with_kmeans(self, mock_model_class):
        """Test batched clustering with K-Means returns DataFrame."""
        df = pd.DataFrame(
            {
                "_id": [1, 2, 3, 4],
                "body_analysed": [
                    "Medical consultation note",
                    "Laboratory test results",
                    "Radiology imaging report",
                    "Surgical procedure notes",
                ],
            },
        )
        queries = ["MDT notes", "Lab results", "Imaging", "Surgery"]

        mock_model = mock.Mock()

        def encode_side_effect(texts, **kwargs):
            n_texts = len(texts)
            return np.random.rand(n_texts, 384).astype(np.float32)

        mock_model.encode.side_effect = encode_side_effect
        mock_model_class.return_value = mock_model

        result = self.cluster_docs_batched(
            df,
            queries=queries,
            batch_size=2,
            method="kmeans",
            model_name="all-MiniLM-L6-v2",
        )

        self.assertIn("kmeans_cluster", result.columns)
        self.assertEqual(len(result), 4)
        self.assertTrue(
            all(isinstance(x, (int, np.integer)) for x in result["kmeans_cluster"]),
        )

    @mock.patch("sentence_transformers.SentenceTransformer")
    def test_happy_path_with_hierarchical(self, mock_model_class):
        """Test batched clustering with hierarchical returns DataFrame."""
        df = pd.DataFrame(
            {
                "_id": [1, 2, 3],
                "body_analysed": ["Note 1", "Note 2", "Note 3"],
            },
        )
        queries = ["MDT notes"]

        mock_model = mock.Mock()

        def encode_side_effect(texts, **kwargs):
            n_texts = len(texts)
            return np.random.rand(n_texts, 384).astype(np.float32)

        mock_model.encode.side_effect = encode_side_effect
        mock_model_class.return_value = mock_model

        result = self.cluster_docs_batched(
            df,
            queries=queries,
            batch_size=2,
            method="hierarchical",
            model_name="all-MiniLM-L6-v2",
        )

        self.assertIn("hierarchical_cluster", result.columns)
        self.assertEqual(len(result), 3)

    @mock.patch("sentence_transformers.SentenceTransformer")
    def test_empty_dataframe(self, mock_model_class):
        """Test empty DataFrame returns empty result."""
        df = pd.DataFrame(columns=["_id", "body_analysed"])
        queries = ["MDT notes"]

        result = self.cluster_docs_batched(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
        )

        self.assertTrue(result.empty)

    def test_invalid_method_raises_error(self):
        """Test that invalid method raises ValueError."""
        df = pd.DataFrame({"_id": [1], "body_analysed": ["Note"]})
        queries = ["MDT notes"]

        with self.assertRaises(ValueError) as ctx:
            self.cluster_docs_batched(
                df,
                queries=queries,
                method="invalid_method",
                model_name="all-MiniLM-L6-v2",
            )

        self.assertIn("Batched mode only supports", str(ctx.exception))

    @mock.patch("sentence_transformers.SentenceTransformer")
    def test_uses_specified_batch_size(self, mock_model_class):
        """Test that batch_size parameter is respected."""
        df = pd.DataFrame(
            {
                "_id": list(range(10)),
                "body_analysed": [f"Note {i}" for i in range(10)],
            },
        )
        queries = ["MDT notes"]

        mock_model = mock.Mock()

        def encode_side_effect(texts, **kwargs):
            n_texts = len(texts)
            return np.random.rand(n_texts, 384).astype(np.float32)

        mock_model.encode.side_effect = encode_side_effect
        mock_model_class.return_value = mock_model

        result = self.cluster_docs_batched(
            df,
            queries=queries,
            batch_size=3,
            method="kmeans",
            model_name="all-MiniLM-L6-v2",
        )

        self.assertIn("kmeans_cluster", result.columns)
        self.assertEqual(len(result), 10)


class TestClusterDocsApproximate(unittest.TestCase):
    """Test cluster_docs_approximate() function."""

    @classmethod
    def setUpClass(cls):
        """Set up test fixtures and skip local model check."""
        os.environ["PAT2VEC_SKIP_MODEL_CHECK"] = "1"
        from pat2vec.pat2vec_clustering.cluster_by_queries import (
            cluster_docs_approximate,
        )

        cls.cluster_docs_approximate = cluster_docs_approximate

    def setUp(self):
        """Set up test fixtures per-test."""
        self.cluster_docs_approximate = self.__class__.cluster_docs_approximate

    @unittest.skip("hnswlib not installed in test environment")
    @mock.patch("hnswlib.Index")
    @mock.patch("sentence_transformers.SentenceTransformer")
    def test_happy_path_with_hnsw(self, mock_model_class, mock_index_class):
        """Test approximate clustering with HNSW returns DataFrame."""
        df = pd.DataFrame(
            {
                "_id": [1, 2, 3],
                "body_analysed": ["Note 1", "Note 2", "Note 3"],
            },
        )
        queries = ["MDT notes"]

        mock_model = mock.Mock()

        def encode_side_effect(texts, **kwargs):
            n_texts = len(texts)
            return np.random.rand(n_texts, 384).astype(np.float32)

        mock_model.encode.side_effect = encode_side_effect
        mock_model_class.return_value = mock_model

        mock_index = mock.Mock()
        mock_index.init_map = mock.Mock()
        mock_index.add_items = mock.Mock()
        mock_index.knn_query.return_value = (
            np.array([[1, 2], [0, 2], [0, 1]]),
            np.array([[0.1, 0.2], [0.1, 0.3], [0.2, 0.3]]),
        )
        mock_index.free_memory = mock.Mock()
        mock_index_class.return_value = mock_index

        result = self.cluster_docs_approximate(
            df,
            queries=queries,
            method="hnsw",
            model_name="all-MiniLM-L6-v2",
        )

        self.assertIn("hnsw_cluster", result.columns)
        self.assertEqual(len(result), 3)

    @unittest.skip("hnswlib not installed in test environment")
    def test_hnswlib_not_installed_raises_error(self):
        """Test that missing hnswlib raises ImportError."""
        df = pd.DataFrame({"_id": [1], "body_analysed": ["Note"]})
        queries = ["MDT notes"]

        with mock.patch.dict("sys.modules", {"hnswlib": None}):
            import sys

            if "hnswlib" in sys.modules:
                del sys.modules["hnswlib"]

            from pat2vec.pat2vec_clustering.cluster_by_queries import (
                cluster_docs_approximate,
            )

            with self.assertRaises(ImportError) as ctx:
                cluster_docs_approximate(
                    df,
                    queries=queries,
                    model_name="all-MiniLM-L6-v2",
                )

            self.assertIn("hnswlib not installed", str(ctx.exception))


class TestClusterDocsStreaming(unittest.TestCase):
    """Test cluster_docs_streaming() function."""

    @classmethod
    def setUpClass(cls):
        """Set up test fixtures and skip local model check."""
        os.environ["PAT2VEC_SKIP_MODEL_CHECK"] = "1"
        from pat2vec.pat2vec_clustering.cluster_by_queries import (
            cluster_docs_streaming,
        )

        cls.cluster_docs_streaming = cluster_docs_streaming

    def setUp(self):
        """Set up test fixtures per-test."""
        self.cluster_docs_streaming = self.__class__.cluster_docs_streaming

    @mock.patch("sentence_transformers.SentenceTransformer")
    @mock.patch("sklearn.cluster.MiniBatchKMeans")
    def test_happy_path(self, mock_mbkm_class, mock_model_class):
        """Test streaming clustering returns DataFrame."""
        df = pd.DataFrame(
            {
                "_id": [1, 2, 3, 4, 5],
                "body_analysed": ["Note 1", "Note 2", "Note 3", "Note 4", "Note 5"],
            },
        )
        queries = ["MDT notes"]

        mock_model = mock.Mock()

        def encode_side_effect(texts, **kwargs):
            n_texts = len(texts)
            return np.random.rand(n_texts, 384).astype(np.float32)

        mock_model.encode.side_effect = encode_side_effect
        mock_model_class.return_value = mock_model

        mock_mbkm = mock.Mock()
        mock_mbkm.fit_predict.return_value = np.array([0, 1, 0, 1, 0])
        mock_mbkm_class.return_value = mock_mbkm

        result = self.cluster_docs_streaming(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
        )

        self.assertIn("streaming_kmeans", result.columns)
        self.assertEqual(len(result), 5)

    def test_empty_dataframe(self):
        """Test empty DataFrame returns empty result."""
        df = pd.DataFrame(columns=["_id", "body_analysed"])
        queries = ["MDT notes"]

        result = self.cluster_docs_streaming(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
        )

        self.assertTrue(result.empty)


if __name__ == "__main__":
    unittest.main()
