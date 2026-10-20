"""Unit tests for document type scoring utility."""

import unittest

import pandas as pd


class TestComputeLikelihoodScores(unittest.TestCase):
    """Test compute_likelihood_scores function."""

    def setUp(self):
        """Set up test fixtures."""
        self.documents_df = pd.DataFrame(
            {
                "_id": ["doc1", "doc2", "doc3"],
                "body_analysed": [
                    "Multidisciplinary team discussion about patient treatment plan",
                    "Radiology report showing pulmonary nodule",
                    "Pathology report with histopathological examination",
                ],
            },
        )

    def test_basic_scoring(self):
        """Test basic scoring functionality."""
        from pat2vec.pat2vec_semantic import compute_likelihood_scores

        queries = {
            "MDT notes": "multidisciplinary team discussion",
            "Radiology reports": "radiology report imaging",
        }

        results = compute_likelihood_scores(self.documents_df, queries)

        assert not results.empty
        assert len(results) == 3

    def test_multiple_queries_per_type(self):
        """Test scoring with multiple queries per document type."""
        from pat2vec.pat2vec_semantic import compute_likelihood_scores

        queries = {
            "MDT notes": [
                "multidisciplinary team discussion",
                "tumour board meeting",
            ],
        }

        results = compute_likelihood_scores(self.documents_df, queries)

        assert not results.empty
        assert len(results) == 3

    def test_empty_dataframe(self):
        """Test handling of empty DataFrame."""
        from pat2vec.pat2vec_semantic import compute_likelihood_scores

        queries = {"test": "query text"}
        empty_df = pd.DataFrame(columns=["body_analysed", "_id"])

        results = compute_likelihood_scores(empty_df, queries)

        assert results.empty


class TestGetTopMatches(unittest.TestCase):
    """Test get_top_matches function."""

    def setUp(self):
        """Set up test fixtures."""
        self.documents_df = pd.DataFrame(
            {
                "_id": ["doc1", "doc2", "doc3"],
                "body_analysed": [
                    "Multidisciplinary team discussion",
                    "Multidisciplinary team meeting planned",
                    "Radiology report showing finding",
                ],
            },
        )

    def test_get_top_matches_basic(self):
        """Test basic top matches retrieval."""
        from pat2vec.pat2vec_semantic import compute_likelihood_scores, get_top_matches

        queries = {"MDT notes": "multidisciplinary team discussion"}
        scored = compute_likelihood_scores(self.documents_df, queries)

        top_docs = get_top_matches(scored, "MDT notes", n=2)

        assert len(top_docs) <= 2


class TestClassifyDocumentsByType(unittest.TestCase):
    """Test classify_documents_by_type function."""

    def test_classification_with_threshold(self):
        """Test document classification with custom thresholds."""
        from pat2vec.pat2vec_semantic import classify_documents_by_type

        scored_df = pd.DataFrame(
            {
                "MDT notes_best_method": ["hybrid"],
                "MDT notes_hybrid_score": [75.0],
                "Radiology_best_method": ["semantic"],
                "Radiology_semantic_score": [45.0],
            },
        )

        classified = classify_documents_by_type(
            scored_df,
            query_names=["MDT notes", "Radiology"],
            threshold=60.0,
        )

        assert "assigned_type" in classified.columns
        assert "assignment_confidence" in classified.columns


class TestSummaryStatistics(unittest.TestCase):
    """Test generate_summary_statistics function."""

    def test_summary_generation(self):
        """Test summary statistics generation."""
        from pat2vec.pat2vec_semantic import generate_summary_statistics

        scored_df = pd.DataFrame(
            {
                "_id": ["doc1", "doc2"],
                "MDT notes_best_method": ["semantic", "keyword"],
                "MDT notes_semantic_score": [80.0, 70.0],
                "Radiology_best_method": ["keyword", "semantic"],
                "Radiology_keyword_score": [60.0, 55.0],
            },
        )

        stats = generate_summary_statistics(scored_df, ["MDT notes", "Radiology"])

        assert "overall" in stats
        assert "MDT notes" in stats
        assert stats["overall"]["total_documents"] == 2


class TestExportScoredDocuments(unittest.TestCase):
    """Test export_scored_documents function."""

    def test_export_functionality(self):
        """Test CSV export with scoring columns."""
        import os
        import tempfile

        from pat2vec.pat2vec_semantic import export_scored_documents

        scored_df = pd.DataFrame(
            {
                "_id": ["doc1"],
                "body_analysed": ["test content"],
                "MDT notes_hybrid_score": [75.0],
            },
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            output_path = os.path.join(tmpdir, "output.csv")
            result_path = export_scored_documents(scored_df, output_path)

            assert os.path.exists(result_path)
            exported_df = pd.read_csv(result_path)
            assert len(exported_df) == 1


if __name__ == "__main__":
    unittest.main()
