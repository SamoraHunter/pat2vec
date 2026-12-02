"""Unit tests for document similarity module."""

import unittest

import numpy as np


class TestDocumentSimilarityHelperFunctions(unittest.TestCase):
    """Unit tests for DocumentSimilarity helper functions.

    These tests don't require sentence-transformers model.
    """

    def test_compute_document_fingerprint_deterministic(self):
        """Test that document fingerprint is deterministic."""
        from pat2vec.pat2vec_semantic.searching.document_similarity import (
            compute_document_fingerprint,
        )

        text = "Test document for fingerprinting"
        fp1 = compute_document_fingerprint(text)
        fp2 = compute_document_fingerprint(text)

        assert fp1 == fp2

    def test_compute_document_fingerprint_unique(self):
        """Test that different texts have different fingerprints."""
        from pat2vec.pat2vec_semantic.searching.document_similarity import (
            compute_document_fingerprint,
        )

        text1 = "Patient has diabetes"
        text2 = "Patient has hypertension"

        fp1 = compute_document_fingerprint(text1)
        fp2 = compute_document_fingerprint(text2)

        assert fp1 != fp2

    def test_compute_document_fingerprint_length(self):
        """Test that fingerprint is always 64 hex characters."""
        from pat2vec.pat2vec_semantic.searching.document_similarity import (
            compute_document_fingerprint,
        )

        text = "Any text"
        fp = compute_document_fingerprint(text)

        assert len(fp) == 64
        # Verify it's valid hex
        int(fp, 16)  # Will raise ValueError if not valid hex

    def test_compare_document_fingerprints_equal_strings(self):
        """Test fingerprint comparison with identical fingerprints."""
        from pat2vec.pat2vec_semantic.searching.document_similarity import (
            compare_document_fingerprints,
            compute_document_fingerprint,
        )

        text = "Test text"
        fp = compute_document_fingerprint(text)

        assert compare_document_fingerprints(fp, fp)

    def test_compare_document_fingerprints_different(self):
        """Test fingerprint comparison with different fingerprints."""
        from pat2vec.pat2vec_semantic.searching.document_similarity import (
            compare_document_fingerprints,
            compute_document_fingerprint,
        )

        text1 = "Document A"
        text2 = "Document B"

        fp1 = compute_document_fingerprint(text1)
        fp2 = compute_document_fingerprint(text2)

        assert not compare_document_fingerprints(fp1, fp2)
        # Also test string mismatch
        assert not compare_document_fingerprints(fp1, "not_a_real_fingerprint")


class TestDocumentSimilarityWithFakeModel(unittest.TestCase):
    """Unit tests for DocumentSimilarity using mock embeddings.

    These tests use fixed embeddings to avoid sentence-transformers dependency.
    """

    def setUp(self):
        """Set up test fixtures with fixed np arrays."""
        self.embeddings = np.array(
            [
                [1.0, 0.0, 0.0],  # doc 0
                [0.95, 0.1, 0.0],  # doc 1 - similar to doc 0
                [0.0, 1.0, 0.0],  # doc 2 - different
            ],
            dtype=np.float32,
        )

    def test_cosine_similarity_matrix_computation(self):
        """Test that cosine similarity matrix is computed correctly with fake data."""
        from pat2vec.pat2vec_semantic.searching.document_similarity import (
            DocumentSimilarity,
        )

        sim = DocumentSimilarity()
        sim_matrix = sim._cosine_similarity_matrix(self.embeddings)

        assert sim_matrix.shape == (3, 3)

    def test_cosine_similarity_single_query(self):
        """Test that single query cosine similarity works."""
        from pat2vec.pat2vec_semantic.searching.document_similarity import (
            DocumentSimilarity,
        )

        sim = DocumentSimilarity()

        query_vec = np.array([1.0, 0.0], dtype=np.float32)
        corpus_matrix = np.array(
            [
                [1.0, 0.0],  # Perfect match
                [0.0, 1.0],  # No match
                [0.7, 0.7],  # Medium match
            ],
            dtype=np.float32,
        )

        similarities = sim._cosine_similarity(query_vec, corpus_matrix)

        assert len(similarities) == 3
        # First should be highest (1.0)
        assert similarities[0] >= 0.9


if __name__ == "__main__":
    unittest.main()
