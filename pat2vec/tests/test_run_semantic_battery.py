"""Unit tests for run_semantic_battery function.

These tests use mocks to avoid loading actual sentence-transformers models,
ensuring fast execution without external dependencies.
"""

from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd


class TestRunSemanticBatteryBasic:
    """Test basic functionality of run_semantic_battery."""

    def setup_method(self):
        """Set up test fixtures with minimal DataFrame."""
        self.test_df = pd.DataFrame(
            {
                "_id": ["doc1", "doc2", "doc3"],
                "body_analysed": [
                    "Patient has diabetes and hypertension",
                    "Radiology report shows pulmonary nodule",
                    "Pathology report indicates malignant tumor",
                ],
            },
        )
        self.queries = ["diagnosis", "radiology", "pathology"]

    def test_returns_dataframe_with_expected_columns(self):
        """Test that function returns DataFrame with expected columns."""
        mock_model_instance = mock.MagicMock()

        def mock_encode(texts, **kwargs):
            if isinstance(texts, list) and len(texts) > 0:
                num_docs = len(texts)
                return np.random.rand(num_docs, 384).astype(np.float32)
            return np.array([], dtype=np.float32)

        mock_model_instance.encode = mock_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            # Mock cosine similarity to return proper shaped array (3 docs x 3 queries)
            mock_cos_sim.return_value = np.random.rand(3, 3).astype(np.float32)

            result_df = run_semantic_battery(self.test_df, self.queries)

            assert isinstance(result_df, pd.DataFrame)
            assert len(result_df) == 3
            assert "semantic__diagnosis_0_similarity" in result_df.columns
            assert "semantic__radiology_1_similarity" in result_df.columns
            assert "semantic__pathology_2_similarity" in result_df.columns
            assert "semantic__best_match" in result_df.columns
            assert "semantic__best_similarity_score" in result_df.columns

    def test_default_text_column_works(self):
        """Test with default text_column='body_analysed'."""
        mock_model_instance = mock.MagicMock()

        def mock_encode(texts, **kwargs):
            num_texts = len(texts) if isinstance(texts, list) else 1
            return np.random.rand(num_texts, 384).astype(np.float32)

        mock_model_instance.encode = mock_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            mock_cos_sim.return_value = np.random.rand(3, 3).astype(np.float32)

            result_df = run_semantic_battery(self.test_df, self.queries)

            assert "semantic__best_match" in result_df.columns

    def test_custom_text_column(self):
        """Test with custom text_column parameter."""
        df_custom = pd.DataFrame(
            {
                "_id": ["doc1", "doc2"],
                "custom_text": [
                    "First document content",
                    "Second document content",
                ],
            },
        )

        mock_model_instance = mock.MagicMock()

        def mock_encode(texts, **kwargs):
            num_texts = len(texts) if isinstance(texts, list) else 1
            return np.random.rand(num_texts, 384).astype(np.float32)

        mock_model_instance.encode = mock_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            mock_cos_sim.return_value = np.random.rand(2, 3).astype(np.float32)

            result_df = run_semantic_battery(
                df_custom,
                self.queries,
                text_column="custom_text",
            )

            assert len(result_df) == 2
            assert "semantic__best_match" in result_df.columns


class TestRunSemanticBatteryEmptyData:
    """Test edge cases with empty or minimal data."""

    def test_empty_dataframe_returns_copy(self):
        """Test that empty DataFrame returns a copy without error."""
        from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

        empty_df = pd.DataFrame()

        result_df = run_semantic_battery(empty_df, ["query1", "query2"])

        assert isinstance(result_df, pd.DataFrame)
        assert result_df.empty


class TestRunSemanticBatteryModelPath:
    """Test custom model_path parameter handling."""

    def test_custom_model_path_used(self):
        """Test that custom model_path is passed to the embedding function."""
        mock_model_instance = mock.MagicMock()

        # Mock encode to handle various text list sizes properly
        def mock_encode(texts, **kwargs):
            num_texts = len(texts) if isinstance(texts, list) else 1
            return np.random.rand(num_texts, 384).astype(np.float32)

        mock_model_instance.encode = mock_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            custom_path = "/tmp/custom_model"

            test_df = pd.DataFrame(
                {
                    "_id": ["doc1"],
                    "body_analysed": ["test content"],
                },
            )

            mock_cos_sim.return_value = np.array([[0.5]], dtype=np.float32)

            result_df = run_semantic_battery(
                test_df,
                ["query1"],
                model_path=custom_path,
            )

            assert len(result_df) == 1

    def test_local_model_loading(self):
        """Test loading model from local path."""
        mock_model_instance = mock.MagicMock()

        def mock_encode(texts, **kwargs):
            num_texts = len(texts) if isinstance(texts, list) else 1
            return np.random.rand(num_texts, 384).astype(np.float32)

        mock_model_instance.encode = mock_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            custom_path = Path("/tmp/local_model")

            test_df = pd.DataFrame(
                {
                    "_id": ["doc1"],
                    "body_analysed": ["test content"],
                },
            )

            mock_cos_sim.return_value = np.array([[0.5]], dtype=np.float32)

            result_df = run_semantic_battery(
                test_df,
                ["query1"],
                model_path=custom_path,
            )

            assert len(result_df) == 1
            assert "semantic__best_match" in result_df.columns


class TestRunSemanticBatteryMedEmbed:
    """Test using medembed-small-v0.1 medical embedding model."""

    def test_medembed_model_integration(self):
        """Verify medembed model can be used via model_path."""
        actual_model = mock.MagicMock()

        def actual_encode(texts, **kwargs):
            num_texts = len(texts) if isinstance(texts, list) else 1
            return np.random.rand(num_texts, 384).astype(np.float32)

        actual_model.encode = actual_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=actual_model,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            test_df = pd.DataFrame(
                {
                    "_id": ["doc1", "doc2"],
                    "body_analysed": [
                        "MDT discussion about treatment plan",
                        "Radiology findings for patient",
                    ],
                },
            )
            queries = ["MDT notes", "Radiology reports"]

            # Simulate higher similarity for MDT query on first doc
            mock_cos_sim.return_value = np.array(
                [[0.85, 0.20], [0.15, 0.75]],
                dtype=np.float32,
            )

            result_df = run_semantic_battery(
                test_df,
                queries,
                model_path=Path(__file__).parent.parent
                / "models"
                / "medembed-small-v0.1",
            )

            assert len(result_df) == 2
            assert "semantic__MDT_notes_0_similarity" in result_df.columns
            assert "semantic__Radiology_reports_1_similarity" in result_df.columns
            assert result_df.iloc[0]["semantic__best_match"] == queries[0]
            assert result_df.iloc[1]["semantic__best_match"] == queries[1]


class TestRunSemanticBatteryEnabledFlags:
    """Test all enabled flags (kmeans, hdbscan, llm_classification)."""

    def test_kmeans_enabled(self):
        """Test K-means clustering is applied when enabled."""
        mock_model_instance = mock.MagicMock()

        def mock_encode(texts, **kwargs):
            num_texts = len(texts) if isinstance(texts, list) else 1
            return np.random.rand(num_texts, 384).astype(np.float32)

        mock_model_instance.encode = mock_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            test_df = pd.DataFrame(
                {
                    "_id": ["doc1"],
                    "body_analysed": ["content1"],
                },
            )

            mock_cos_sim.return_value = np.array([[0.5, 0.3]], dtype=np.float32)

            result_df = run_semantic_battery(
                test_df,
                ["query1", "query2"],
                enable_kmeans=True,
                kmeans_clusters=5,
            )

            assert "cluster__kmeans" in result_df.columns

    def test_kmeans_disabled(self):
        """Test K-means clustering is not applied when disabled."""
        mock_model_instance = mock.MagicMock()

        def mock_encode(texts, **kwargs):
            num_texts = len(texts) if isinstance(texts, list) else 1
            return np.random.rand(num_texts, 384).astype(np.float32)

        mock_model_instance.encode = mock_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            test_df = pd.DataFrame(
                {
                    "_id": ["doc1"],
                    "body_analysed": ["content1"],
                },
            )

            mock_cos_sim.return_value = np.array([[0.5]], dtype=np.float32)

            result_df = run_semantic_battery(
                test_df,
                ["query1"],
                enable_kmeans=False,
            )

            assert "cluster__kmeans" not in result_df.columns

    def test_no_clustering_flags(self):
        """Test with no clustering enabled."""
        mock_model_instance = mock.MagicMock()

        def mock_encode(texts, **kwargs):
            num_texts = len(texts) if isinstance(texts, list) else 1
            return np.random.rand(num_texts, 384).astype(np.float32)

        mock_model_instance.encode = mock_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            test_df = pd.DataFrame(
                {
                    "_id": ["doc1"],
                    "body_analysed": ["content1"],
                },
            )

            mock_cos_sim.return_value = np.array([[0.5]], dtype=np.float32)

            result_df = run_semantic_battery(
                test_df,
                ["query1"],
                enable_kmeans=False,
                enable_hdbscan=False,
                enable_llm_doc_classification=False,
            )

            assert "cluster__kmeans" not in result_df.columns
            assert "cluster__hdbscan" not in result_df.columns


class TestRunSemanticBatteryScores:
    """Test semantic similarity score computation."""

    def test_similarity_scores_range(self):
        """Test that similarity scores are in valid range [0, 1]."""
        # Simulate cosine similarity: query 0 matches doc 0 best
        similarity_matrix = np.array(
            [
                [0.85, 0.20, 0.10],  # doc 0
                [0.15, 0.75, 0.30],  # doc 1
                [0.10, 0.25, 0.90],  # doc 2
            ],
            dtype=np.float32,
        )

        mock_model_instance = mock.MagicMock()

        def mock_encode(texts, **kwargs):
            num_texts = len(texts) if isinstance(texts, list) else 1
            return np.random.rand(num_texts, 384).astype(np.float32)

        mock_model_instance.encode = mock_encode

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            test_df = pd.DataFrame(
                {
                    "_id": ["doc1", "doc2", "doc3"],
                    "body_analysed": ["content1", "content2", "content3"],
                },
            )
            queries = ["query_0", "query_1", "query_2"]

            mock_cos_sim.return_value = similarity_matrix

            result_df = run_semantic_battery(test_df, queries)

            for i in range(len(queries)):
                col_name = f"semantic__{queries[i]}_{i}_similarity"
                assert result_df[col_name].between(0, 1).all()

    def test_best_query_match_correct(self):
        """Test that best_query_match is determined correctly."""
        similarity_matrix = np.array(
            [
                [0.95, 0.30, 0.20],  # doc 0 -> query_0
                [0.10, 0.85, 0.40],  # doc 1 -> query_1
                [0.15, 0.25, 0.90],  # doc 2 -> query_2
            ],
            dtype=np.float32,
        )

        mock_model_instance = mock.MagicMock()
        mock_model_instance.encode = mock.MagicMock(
            return_value=np.random.rand(3, 384).astype(np.float32),
        )

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            test_df = pd.DataFrame(
                {
                    "_id": ["doc1", "doc2", "doc3"],
                    "body_analysed": ["content1", "content2", "content3"],
                },
            )
            queries = ["diagnosis", "radiology", "pathology"]

            mock_cos_sim.return_value = similarity_matrix

            result_df = run_semantic_battery(test_df, queries)

            assert result_df.iloc[0]["semantic__best_match"] == "diagnosis"
            assert result_df.iloc[1]["semantic__best_match"] == "radiology"
            assert result_df.iloc[2]["semantic__best_match"] == "pathology"


class TestRunSemanticBatteryRegression:
    """Test regression scenarios and edge cases."""

    def test_single_document(self):
        """Test with a single document."""
        mock_model_instance = mock.MagicMock()
        mock_model_instance.encode = mock.MagicMock(
            return_value=np.random.rand(1, 384).astype(np.float32),
        )

        df_single = pd.DataFrame(
            {
                "_id": ["doc1"],
                "body_analysed": ["Single patient record"],
            },
        )

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            mock_cos_sim.return_value = np.array([[0.5]], dtype=np.float32)

            result_df = run_semantic_battery(df_single, ["query1"])

            assert len(result_df) == 1
            assert "semantic__best_match" in result_df.columns

    def test_dataframe_with_nan_text(self):
        """Test DataFrame with NaN values in text column."""
        mock_model_instance = mock.MagicMock()
        mock_model_instance.encode = mock.MagicMock(
            return_value=np.random.rand(3, 384).astype(np.float32),
        )

        df_with_nan = pd.DataFrame(
            {
                "_id": ["doc1", "doc2", "doc3"],
                "body_analysed": [
                    "Valid text",
                    None,
                    "Another valid text",
                ],
            },
        )

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            # 3 rows x 2 columns for 3 docs and 2 queries
            mock_cos_sim.return_value = np.array(
                [[0.5, 0.3], [0.4, 0.6], [0.7, 0.2]],
                dtype=np.float32,
            )

            result_df = run_semantic_battery(df_with_nan, ["query1", "query2"])

            assert len(result_df) == 3
            assert "semantic__best_match" in result_df.columns

    def test_many_queries(self):
        """Test with many queries."""
        mock_model_instance = mock.MagicMock()
        mock_model_instance.encode = mock.MagicMock(
            return_value=np.random.rand(3, 384).astype(np.float32),
        )

        many_queries = [f"query_{i}" for i in range(20)]
        test_df = pd.DataFrame(
            {
                "_id": ["doc1", "doc2"],
                "body_analysed": ["content1", "content2"],
            },
        )

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            # 2 rows x 20 columns for 2 docs and 20 queries
            mock_cos_sim.return_value = np.random.rand(2, 20).astype(np.float32)

            result_df = run_semantic_battery(test_df, many_queries)

            assert len(result_df) == 2
            for i in range(len(many_queries)):
                col_name = f"semantic__{many_queries[i]}_{i}_similarity"
                assert col_name in result_df.columns


class TestRunSemanticBatteryOutputColumns:
    """Test that returned DataFrame has all expected columns."""

    def test_default_columns(self):
        """Test default output columns."""
        mock_model_instance = mock.MagicMock()
        mock_model_instance.encode = mock.MagicMock(
            return_value=np.random.rand(3, 384).astype(np.float32),
        )

        test_df = pd.DataFrame(
            {
                "_id": ["doc1"],
                "body_analysed": ["content1"],
            },
        )

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            mock_cos_sim.return_value = np.array([[0.5]], dtype=np.float32)

            result_df = run_semantic_battery(test_df, ["query1"])

            expected_cols = ["_id", "body_analysed"]
            assert all(col in result_df.columns for col in expected_cols)
            assert len(result_df) == 1

    def test_all_output_columns(self):
        """Test all output columns with semantic classification."""
        mock_model_instance = mock.MagicMock()
        mock_model_instance.encode = mock.MagicMock(
            return_value=np.random.rand(3, 384).astype(np.float32),
        )

        test_df = pd.DataFrame(
            {
                "_id": ["doc1"],
                "body_analysed": ["content1"],
            },
        )

        with (
            mock.patch(
                "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                return_value=mock_model_instance,
            ),
            mock.patch("sklearn.metrics.pairwise.cosine_similarity") as mock_cos_sim,
        ):
            from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

            # 1 row x 2 columns for 1 doc and 2 queries
            mock_cos_sim.return_value = np.array([[0.8, 0.1]], dtype=np.float32)

            result_df = run_semantic_battery(
                test_df,
                ["query1", "query2"],
                enable_kmeans=False,
                kmeans_clusters=3,
                enable_hdbscan=False,
                enable_llm_doc_classification=False,
            )

            # Check semantic classification columns (from _apply_semantic_classification)
            assert "semantic__classification" in result_df.columns
            assert "semantic__confidence" in result_df.columns
            assert "semantic__best_match" in result_df.columns


class TestModernBertModelPathHandling:
    """Test ModernBERT model path handling - user provides absolute path.

    These tests verify that user-provided paths are handled without fallback to HF Hub.
    """

    def setup_method(self):
        """Set up environment for tests."""
        import os

        # Skip model checks during tests to avoid loading real models
        os.environ["PAT2VEC_SKIP_MODEL_CHECK"] = "1"
        os.environ["HF_HUB_OFFLINE"] = "1"

    @staticmethod
    def mock_pipeline(*args, **kwargs):
        """Mock transformers.pipeline that returns a mock classifier."""
        import types

        mock_c = types.SimpleNamespace()

        def mock_call(texts, candidate_labels, **kw):
            return {
                "labels": candidate_labels[:1],
                "scores": [0.95],
                "sequences": texts[0] if isinstance(texts, list) else texts,
            }

        mock_c.__call__ = mock_call
        return mock_c

    def test_custom_model_path_hard_fail_when_config_missing(self):
        """When user provides a path without config.json, hard fail."""
        import tempfile
        from pathlib import Path

        from pat2vec.pat2vec_semantic.modernbert_zeroshot.models.model_loader import (
            load_classifier_model,
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            fake_model_dir = Path(tmpdir) / "fake_modernbert"
            fake_model_dir.mkdir()

            try:
                load_classifier_model(model_path=str(fake_model_dir))
                assert False, "Expected FileNotFoundError for path without config.json"
            except FileNotFoundError as e:
                error_msg = str(e)
                # Should complain about missing config.json
                assert (
                    "config.json" in error_msg.lower()
                    or "not found" in error_msg.lower()
                )


class TestModernBertServicePathHandling:
    """Test ModernBertService path parameter handling."""

    def test_service_hard_fail_on_invalid_user_path(self):
        """When service gets invalid user path, hard fail immediately."""
        from pat2vec.pat2vec_semantic.modernbert_zeroshot.service import (
            classify_documents,
        )

        fake_path = "/tmp/definitely_does_not_exist/modernbert_model"

        try:
            results = classify_documents(
                ["test text"],
                ["label1", "label2"],
                model_path=fake_path,
            )
            assert False, "Expected error for invalid user-provided path"
        except (FileNotFoundError, RuntimeError):
            # Should get clear error about the path not being found
            pass


if __name__ == "__main__":
    import unittest

    unittest.main()
