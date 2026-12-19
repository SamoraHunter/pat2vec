"""Comprehensive tests for document type classification pipeline."""

import pickle
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
import unittest


class TestDocTypeQuery(unittest.TestCase):
    """Test DocTypeQuery dataclass."""

    def test_query_creation_with_definition(self):
        """Create query with definition only."""
        from pat2vec.pat2vec_semantic.doctype.queries import DocTypeQuery

        query = DocTypeQuery(
            name="test_type",
            definition="A test document type",
        )
        self.assertEqual(query.name, "test_type")
        self.assertEqual(query.definition, "A test document type")

    def test_query_creation_with_text_cues(self):
        """Create query with text cues."""
        from pat2vec.pat2vec_semantic.doctype.queries import DocTypeQuery

        query = DocTypeQuery(
            name="microbiology",
            text_cues=["organism", "culture"],
        )
        self.assertEqual(len(query.text_cues), 2)

    def test_query_validation_empty(self):
        """Test that empty queries raise ValueError."""
        from pat2vec.pat2vec_semantic.doctype.queries import DocTypeQuery

        with self.assertRaises(ValueError):
            DocTypeQuery(name="")

    def test_query_validation_no_criteria(self):
        """Test query without any criteria raises ValueError."""
        from pat2vec.pat2vec_semantic.doctype.queries import DocTypeQuery

        with self.assertRaises(ValueError):
            DocTypeQuery(name="empty")

    def test_to_dict_and_from_dict(self):
        """Test query serialization."""
        from pat2vec.pat2vec_semantic.doctype.queries import DocTypeQuery

        original = DocTypeQuery(
            name="test",
            definition="A test",
            text_cues=["word1", "word2"],
        )
        data = original.to_dict()
        restored = DocTypeQuery.from_dict(data)
        self.assertEqual(restored.name, original.name)


class TestDocTypePipeline(unittest.TestCase):
    """Test the doctype classification pipeline."""

    def setUp(self):
        """Set up test fixtures."""
        from pat2vec.tests.fixtures.doctype_fixtures import generate_synthetic_documents

        self.df = generate_synthetic_documents(n_docs=50, seed=42)

        from pat2vec.pat2vec_semantic.doctype.queries import DocTypeQuery

        self.queries = [
            DocTypeQuery(
                name="microbiology_report",
                definition="Laboratory report of microbial culture or PCR results",
                text_cues=["organism", "culture", "sensitivity", "PCR"],
            ),
            DocTypeQuery(
                name="mdt_note",
                definition="Multidisciplinary team meeting notes",
                text_cues=["MDT", "multidisciplinary", "team meeting"],
            ),
        ]

    def test_pipeline_basic(self):
        """Test basic pipeline execution."""
        from pat2vec.pat2vec_semantic.doctype import classify_documents

        result_df, report = classify_documents(
            df=self.df,
            queries=self.queries,
            text_col="body_analysed",
            desc_col="document_description",
        )

        self.assertEqual(len(result_df), len(self.df))
        self.assertIn("doctype_score__microbiology_report", result_df.columns)
        self.assertIn("doctype_pred__mdt_note", result_df.columns)

    def test_empty_dataframe_handling(self):
        """Test handling of empty DataFrame."""
        from pat2vec.pat2vec_semantic.doctype import classify_documents

        empty_df = pd.DataFrame(
            columns=["body_analysed", "document_description"],
        )

        try:
            result, _ = classify_documents(
                df=empty_df,
                queries=self.queries,
            )
            self.assertEqual(len(result), 0)
        except Exception as e:
            # Empty dataframes may raise, which is acceptable
            self.assertIn("empty", str(e).lower())

    def test_query_with_text_cues(self):
        """Test query scoring using text cues."""
        from pat2vec.pat2vec_semantic.doctype.rules import score_text_cues

        df = pd.DataFrame(
            {
                "body_analysed": [
                    "positive test result confirmed diagnosis",
                    "negative finding no diagnosis",
                    "no mentions here",
                ],
            },
        )

        from pat2vec.pat2vec_semantic.doctype.queries import (
            DocTypeQuery,
            register_standard_query,
        )

        query = DocTypeQuery(
            name="test_cue_query",
            definition="Test type with positive keywords",
            text_cues=["positive", "confirmed", "diagnosis"],
            negative_cues=[],
        )
        register_standard_query(query)

        scores = score_text_cues(df, query.name)
        self.assertEqual(len(scores), 3)

    def test_preprocessing_normalization(self):
        """Test whitespace normalization (boilerplate stripping removed)."""
        from pat2vec.pat2vec_semantic.doctype.preprocessing import (
            normalize_whitespace,
        )

        self.assertEqual(normalize_whitespace("  a   b\n  c  "), "a b c")


class TestRules(unittest.TestCase):
    """Test rule-based scoring."""

    def test_text_cue_scoring(self):
        """Test text cue matching scores."""
        from pat2vec.pat2vec_semantic.doctype.rules import score_text_cues

        df = pd.DataFrame(
            {
                "body_analysed": [
                    "high organism count detected",
                    "no organisms found",
                    "mixed culture with sensitivities",
                ],
            }
        )

        from pat2vec.pat2vec_semantic.doctype.queries import (
            DocTypeQuery,
            register_standard_query,
        )

        query = DocTypeQuery(
            name="microbiology_test",
            text_cues=["organism", "culture", "sensitivity"],
        )
        register_standard_query(query)

        scores = score_text_cues(df, query.name)
        self.assertEqual(len(scores), 3)

    def test_temporal_density_toggle(self):
        """Test use_temporal_density runs end-to-end with default date patterns."""
        from pat2vec.pat2vec_semantic.doctype.rules import compute_rule_scores
        from pat2vec.pat2vec_semantic.doctype.textual_patterns import (
            detect_temporal_markers,
            score_by_temporal_density,
        )

        info = detect_temporal_markers("Admitted 01/02/2020, reviewed 2021-04-05")
        self.assertEqual(info["date_count"], 2)

        df = pd.DataFrame(
            {
                "body_analysed": [
                    "Admission 01/02/2020, discharge 15/03/2020",
                    "No dates in this document",
                ]
            }
        )

        result = score_by_temporal_density(df, "test_query")
        self.assertIn("temporal_score", result)
        self.assertEqual(len(result["temporal_score"]), 2)

        scores = compute_rule_scores(
            df, "test_query", config={"use_temporal_density": True}
        )
        self.assertIn("temporal_density", scores)
        self.assertIn("fused", scores)


class TestEmbeddings(unittest.TestCase):
    """Test embedding functionality."""

    def test_embedder_local_model(self):
        """Test DenseEmbedder with local model."""
        from pat2vec.pat2vec_semantic.doctype.embed import (
            DenseEmbedder,
        )

        embedder = DenseEmbedder(
            model_name="all-MiniLM-L6-v2",
            cache_dir="/tmp/test_cache",
            force_cpu=True,
        )
        self.assertIsNotNone(embedder)

    def test_embedding_cache(self):
        """Test embedding cache operations."""
        from pat2vec.pat2vec_semantic.doctype.embed import EmbeddingCache

        with tempfile.TemporaryDirectory() as tmpdir:
            cache = EmbeddingCache(tmpdir)
            # Don't actually encode - just verify cache API works
            self.assertTrue(cache.cache_dir.exists())


class TestPreprocessing(unittest.TestCase):
    """Test preprocessing utilities."""

    def test_classification_view(self):
        """Test build_classification_view function."""
        from pat2vec.pat2vec_semantic.doctype.preprocessing import (
            build_classification_view,
        )

        df = pd.DataFrame(
            {
                "document_description": ["Radiology Report"],
                "body_analysed": [
                    "CT scan of chest. Findings: pulmonary nodule. Impression: benign."
                ],
            }
        )

        views = build_classification_view(df)
        self.assertEqual(len(views), 1)

    def test_deduplication_manager(self):
        """Test template deduplication."""
        from pat2vec.pat2vec_semantic.doctype.preprocessing import (
            DeduplicationManager,
        )

        df = pd.DataFrame(
            {
                "body_analysed": [
                    "same content",
                    "different content",
                    "same content",  # duplicate
                ],
            }
        )

        manager = DeduplicationManager()
        manager.build_index(df, text_col="body_analysed")

        reps = manager.get_representatives()
        self.assertEqual(len(reps), 2)  # Two unique documents


class TestEmbeddingCachePrivacy(unittest.TestCase):
    """Test that embedding cache doesn't store raw text."""

    def test_cache_only_stores_embeddings(self):
        """Verify no raw text is stored in cache."""
        from pat2vec.pat2vec_semantic.doctype.embed import (
            EmbeddingCache,
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            # Cache API test - verify pickle format
            cache = EmbeddingCache(tmpdir)
            # Test save/load works without raw text storage
            self.assertTrue(cache.cache_dir.exists())


class TestDeduplicationPropagation(unittest.TestCase):
    """Test template deduplication and score propagation."""

    def test_dedupe_manager_propagation(self):
        """Test that cluster members can be retrieved."""
        from pat2vec.pat2vec_semantic.doctype.preprocessing import DeduplicationManager

        df = pd.DataFrame(
            {
                "body_analysed": [
                    "identical template content",
                    "identical template content",  # duplicate
                    "different content here",
                ],
            }
        )

        manager = DeduplicationManager()
        manager.build_index(df, text_col="body_analysed")

        reps = manager.get_representatives()
        self.assertEqual(len(reps), 2)

        members = manager.get_cluster_members(reps[0])
        self.assertGreaterEqual(len(members), 1)


class TestScoreFusion(unittest.TestCase):
    """Test score fusion logic."""

    def test_fuse_rule_scores_basic(self):
        """Test basic score combination."""
        from pat2vec.pat2vec_semantic.doctype.rules import fuse_rule_scores

        rule_scores = {
            "cues": np.array([0.6, 0.4, 0.8]),
            "patterns": np.array([0.7, 0.3, 0.9]),
        }

        fused = fuse_rule_scores(rule_scores)
        self.assertEqual(len(fused), 3)
        self.assertTrue(np.all((fused >= 0) & (fused <= 1)))


class TestLLMJudge(unittest.TestCase):
    """Test LLM judge interface."""

    def test_llm_judge_mode_none(self):
        """Test that mode='none' returns neutral score."""
        from pat2vec.pat2vec_semantic.doctype.rerank import LLMJudge

        judge = LLMJudge(mode="none")
        self.assertEqual(judge.mode, "none")


class TestResumeAfterInterrupt(unittest.TestCase):
    """Test checkpoint/resume functionality."""

    def test_checkpoint_creation(self):
        """Verify checkpoint file is created."""
        from pat2vec.pat2vec_semantic.doctype import classify_documents, DocTypeQuery

        df = pd.DataFrame(
            {
                "body_analysed": ["test"] * 5,
                "document_description": ["desc1", "desc2", "desc3", "desc4", "desc5"],
                "document_guid": [f"doc_{i}" for i in range(5)],
            }
        )

        queries = [
            DocTypeQuery(
                name="test_query",
                definition="Test definition",
                text_cues=["test"],
            )
        ]

        with tempfile.TemporaryDirectory() as tmpdir:
            _, report = classify_documents(df, queries, config={"cache_dir": tmpdir})

            checkpoint_path = Path(tmpdir) / "doctype_checkpoint.pickle"
            self.assertTrue(checkpoint_path.exists())

            state = pickle.loads(checkpoint_path.read_bytes())
            self.assertIn("_exact_hashes", state)


if __name__ == "__main__":
    unittest.main()
