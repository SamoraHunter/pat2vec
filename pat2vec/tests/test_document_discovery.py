"""Unit tests for document discovery and clustering module."""

import sys
import unittest
from unittest import mock

import numpy as np
import pandas as pd
import pytest

try:
    import hdbscan

    HAS_HDBSCAN = True
except ImportError:
    HAS_HDBSCAN = False


@unittest.skipUnless(HAS_HDBSCAN, "hdbscan not installed")
class TestDocumentClustererHelperFunctions(unittest.TestCase):
    """Test helper functions without requiring sentence-transformers."""

    def test_cosine_similarity_computation(self):
        """Test that cosine similarity is computed correctly."""
        from pat2vec.pat2vec_semantic.searching.document_discovery import (
            DocumentClusterer,
        )

        DocumentClusterer()

        embeddings = np.array(
            [
                [1.0, 0.0],
                [0.0, 1.0],
                [1.0, 1.0] / np.sqrt(2),
            ],
            dtype=np.float32,
        )

        norms = np.linalg.norm(embeddings, axis=1, keepdims=True)
        normalized = embeddings / (norms + 1e-8)

        similarity_matrix = np.dot(normalized, normalized.T)

        assert similarity_matrix.shape == (3, 3)
        self.assertAlmostEqual(similarity_matrix[0, 2], 1.0 / np.sqrt(2), places=5)

    def test_cluster_summary_empty_clusters(self):
        """Test cluster summary with empty clusters."""
        from pat2vec.pat2vec_semantic.searching.document_discovery import (
            DocumentClusterer,
        )

        clusterer = DocumentClusterer()

        df = pd.DataFrame(
            {
                "body_analysed": ["doc1", "doc2"],
                "label": [0, 1],
            },
        )

        summary = clusterer.get_cluster_summary(df, cluster_labels=[-1, -1])

        assert "-1" in summary
        assert summary["-1"]["count"] == 2


class TestDocumentClustererWithMockEmbeddings(unittest.TestCase):
    """Test clustering using fixed embeddings."""

    def setUp(self):
        """Set up test with mocked embedding function."""
        from pat2vec.pat2vec_semantic.searching.document_discovery import (
            DocumentClusterer,
        )

        embeddings_dict = {}

        class MockModel:
            def encode(self, texts, **kwargs):
                results = []
                for text in texts:
                    if text not in embeddings_dict:
                        if "medical" in text.lower():
                            embeddings_dict[text] = np.array([1.0, 0.0, 0.0])
                        elif "financial" in text.lower():
                            embeddings_dict[text] = np.array([0.0, 1.0, 0.0])
                        else:
                            embeddings_dict[text] = np.array([0.0, 0.0, 1.0])
                    results.append(embeddings_dict[text])
                return np.vstack(results).astype(np.float32)

        clusterer = DocumentClusterer(model_name="mock-model")
        clusterer._model = MockModel()
        self.clusterer = clusterer

    def test_kmeans_clustering(self):
        """Test k-means clustering with mocked embeddings."""
        df = pd.DataFrame(
            {
                "body_analysed": [
                    "medical patient record",
                    "medical lab results",
                    "financial invoice",
                    "financial billing",
                ],
            },
        )

        result = self.clusterer.kmeans(df, n_clusters=2)

        assert "cluster_labels" in result
        assert result["n_clusters"] == 2

    def test_hierarchical_clustering(self):
        """Test hierarchical clustering with mocked embeddings."""
        df = pd.DataFrame({"body_analysed": ["doc1", "doc2", "doc3"]})

        result = self.clusterer.hierarchical(df, n_clusters=2)

        assert "cluster_labels" in result
        assert result["n_clusters"] == 2

    @unittest.skipIf(
        HAS_HDBSCAN,
        "_SKIP because hdbscan is installed (test requires missing library)",
    )
    def test_hdbscan_clustering_without_library(self):
        """Test that HDBSCAN raises ImportError without library."""
        df = pd.DataFrame({"body_analysed": ["doc1", "doc2"]})

        with pytest.raises(ImportError) as ctx:
            self.clusterer.hdbscan(df, min_cluster_size=2)

        assert "hdbscan" in str(ctx.value).lower()

    def test_get_cluster_summary(self):
        """Test cluster summary generation."""
        df = pd.DataFrame(
            {
                "body_analysed": ["doc1", "doc2", "doc3"],
            },
        )

        labels = [0, 0, 1]
        summary = self.clusterer.get_cluster_summary(df, cluster_labels=labels)

        assert "0" in summary
        assert "1" in summary
        assert summary["0"]["count"] == 2


class TestDocumentClustererEdgeCases(unittest.TestCase):
    """Test edge cases and error handling."""

    def setUp(self):
        """Set up test fixtures."""
        from pat2vec.pat2vec_semantic.searching.document_discovery import (
            DocumentClusterer,
        )

        self.clusterer = DocumentClusterer()

    def test_get_cluster_summary_without_run_raises_error(self):
        """Test that get_cluster_summary raises error without prior clustering."""
        df = pd.DataFrame({"body_analysed": ["test"]})

        with pytest.raises(ValueError):
            self.clusterer.get_cluster_summary(df)

    def test_discover_document_families_unknown_method(self):
        """Test discover function with unknown method."""
        from pat2vec.pat2vec_semantic.searching.document_discovery import (
            discover_document_families,
        )

        df = pd.DataFrame({"body_analysed": ["test"]})

        with pytest.raises(ValueError):
            discover_document_families(df, method="unknown_method")

    def test_discover_document_families_valid_methods(self):
        """Test discover function with valid methods."""
        from pat2vec.pat2vec_semantic.searching.document_discovery import (
            discover_document_families,
        )

        df = pd.DataFrame(
            {
                "body_analysed": [
                    "medical patient",
                    "financial invoice",
                    "administrative form",
                ],
            },
        )

        methods = ["kmeans", "hierarchical"]

        for method in methods:
            result = discover_document_families(df, method=method, n_clusters=2)
            assert "n_clusters" in result


class TestMockHDBSCAN(unittest.TestCase):
    """Test HDBSCAN clustering with mock library."""

    def setUp(self):
        """Set up test with mock hdbscan and mocked embeddings."""
        from pat2vec.pat2vec_semantic.searching.document_discovery import (
            DocumentClusterer,
        )

        class MockModel:
            def encode(self, texts, **kwargs):
                results = []
                for _ in texts:
                    results.append(np.array([1.0, 0.0, 0.0], dtype=np.float32))
                return np.vstack(results)

        class MockHDBSCAN:
            def __init__(self, **kwargs):
                self.kwargs = kwargs

            def fit(self, X):
                n_samples = len(X)
                if n_samples >= 3:
                    self.labels_ = [0, 0, 1]
                    self.probabilities_ = np.array([0.9, 0.85, 0.7])
                else:
                    self.labels_ = [0, 0]
                    self.probabilities_ = np.array([0.9, 0.85])
                return self

        mock_module = type(sys)("hdbscan")
        mock_module.HDBSCAN = MockHDBSCAN
        sys.modules["hdbscan"] = mock_module

        self.clusterer = DocumentClusterer(model_name="mock-model")
        self.clusterer._model = MockModel()

    def tearDown(self):
        """Clean up mock module."""
        if "hdbscan" in sys.modules:
            del sys.modules["hdbscan"]

    def test_hdbscan_with_mock_library(self):
        """Test HDBSCAN with mocked library."""
        df = pd.DataFrame(
            {
                "body_analysed": ["doc1", "doc2", "doc3"],
            },
        )

        result = self.clusterer.hdbscan(df, min_cluster_size=2)

        assert "cluster_labels" in result
        assert result["n_clusters"] == 2


class TestDiscoverDocumentFamiliesFunction(unittest.TestCase):
    """Test the discover_document_families convenience function."""

    @mock.patch("sentence_transformers.SentenceTransformer")
    def test_default_hdbscan_method(self, mock_st):
        """Test default method selection with mock hdbscan to avoid ImportError."""
        from pat2vec.pat2vec_semantic.searching.document_discovery import (
            discover_document_families,
        )

        df = pd.DataFrame({"body_analysed": ["doc1", "doc2"]})

        class MockHDBSCAN:
            def __init__(self, **kwargs):
                self.kwargs = kwargs

            def fit(self, X):
                n_samples = len(X)
                if n_samples >= 3:
                    self.labels_ = [0, 0, 1]
                    from numpy import array

                    self.probabilities_ = array([0.9, 0.85, 0.7])
                else:
                    self.labels_ = [0, 0]
                    from numpy import array

                    self.probabilities_ = array([0.9, 0.85])
                return self

        mock_module = type(sys)("hdbscan")
        mock_module.HDBSCAN = MockHDBSCAN
        sys.modules["hdbscan"] = mock_module

        # Setup mock for sentence-transformers model
        mock_model_instance = mock.MagicMock()
        mock_st.return_value = mock_model_instance

        def mock_encode(texts, **kwargs):
            results = []
            for _ in texts:
                results.append(np.array([1.0, 0.0, 0.0], dtype=np.float32))
            return np.vstack(results).astype(np.float32)

        mock_model_instance.encode = mock_encode

        try:
            result = discover_document_families(df)
        finally:
            if "hdbscan" in sys.modules:
                del sys.modules["hdbscan"]

        assert result.get("n_clusters") == 1

    @mock.patch("sentence_transformers.SentenceTransformer")
    def test_method_selection(self, mock_st):
        """Test method parameter selection."""
        from pat2vec.pat2vec_semantic.searching.document_discovery import (
            discover_document_families,
        )

        df = pd.DataFrame(
            {
                "body_analysed": [
                    "medical patient",
                    "financial invoice",
                    "administrative form",
                ],
            },
        )

        # Setup mock for sentence-transformers model
        mock_model_instance = mock.MagicMock()
        mock_st.return_value = mock_model_instance

        def mock_encode(texts, **kwargs):
            results = []
            for text in texts:
                if "medical" in str(text).lower():
                    results.append(np.array([1.0, 0.0, 0.0], dtype=np.float32))
                elif "financial" in str(text).lower():
                    results.append(np.array([0.0, 1.0, 0.0], dtype=np.float32))
                else:
                    results.append(np.array([0.0, 0.0, 1.0], dtype=np.float32))
            return np.vstack(results).astype(np.float32)

        mock_model_instance.encode = mock_encode

        result = discover_document_families(df, method="kmeans", n_clusters=2)

        assert "n_clusters" in result


if __name__ == "__main__":
    unittest.main()
