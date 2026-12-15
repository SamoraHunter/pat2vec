"""Unit tests for run_semantic_battery checkpoint/resume functionality.

These tests verify that the checkpoint/resume feature correctly:
1. Saves results after each method completes
2. Loads existing results when resuming
3. Applies only methods not yet completed
4. Preserves existing columns from previous runs
"""

from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd


class TestCheckpointResume:
    """Test checkpoint/resume functionality for run_semantic_battery."""

    def setup_method(self):
        """Set up test fixtures."""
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
        self.queries = ["diagnosis", "radiology"]

    def test_checkpoint_resumes_missing_methods(self):
        """Test that resume applies only methods not in checkpoint."""
        import tempfile

        with tempfile.TemporaryDirectory() as tmpdir:
            mock_model_instance = mock.MagicMock()

            def mock_encode(texts, **kwargs):
                num_texts = len(texts) if isinstance(texts, list) else 1
                return np.random.rand(num_texts, 384).astype(np.float32)

            mock_model_instance.encode = mock_encode

            checkpoint_dir = Path(tmpdir) / "checkpoint"

            with (
                mock.patch(
                    "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                    return_value=mock_model_instance,
                ),
                mock.patch(
                    "sklearn.metrics.pairwise.cosine_similarity"
                ) as mock_cos_sim,
            ):
                from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

                mock_cos_sim.return_value = np.array(
                    [[0.8, 0.3], [0.4, 0.7], [0.2, 0.6]],
                    dtype=np.float32,
                )

                result_df = run_semantic_battery(
                    self.test_df.copy(),
                    self.queries,
                    enable_kmeans=True,
                    kmeans_clusters=5,
                    checkpoint_dir=str(checkpoint_dir),
                )

                assert "semantic__diagnosis_0_similarity" in result_df.columns
                assert "semantic__radiology_1_similarity" in result_df.columns
                assert "cluster__kmeans" in result_df.columns
                assert len(result_df) == 3

            with (
                mock.patch(
                    "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                    return_value=mock_model_instance,
                ),
                mock.patch(
                    "sklearn.metrics.pairwise.cosine_similarity"
                ) as mock_cos_sim,
                mock.patch(
                    "pat2vec.pat2vec_semantic.run_battery._apply_kmeans_clustering",
                ) as mock_kmeans,
            ):
                mock_cos_sim.return_value = np.array(
                    [[0.8, 0.3], [0.4, 0.7], [0.2, 0.6]],
                    dtype=np.float32,
                )

                run_semantic_battery(
                    self.test_df.copy(),
                    self.queries,
                    enable_kmeans=True,
                    kmeans_clusters=5,
                    checkpoint_dir=str(checkpoint_dir),
                )

                mock_kmeans.assert_not_called()

    def test_resume_applies_missing_modernbert(self):
        """Test resume applies ModernBERT when it was not in original run."""
        import tempfile

        with tempfile.TemporaryDirectory() as tmpdir:
            checkpoint_dir = Path(tmpdir) / "checkpoint"
            checkpoint_dir.mkdir(parents=True, exist_ok=True)

            test_df_2 = pd.DataFrame(
                {
                    "_id": ["doc1", "doc2"],
                    "body_analysed": [
                        "Patient has diabetes and hypertension",
                        "Radiology report shows pulmonary nodule",
                    ],
                },
            )

            result_df_partial = pd.DataFrame(
                {
                    "_id": ["doc1", "doc2"],
                    "semantic__diagnosis_0_similarity": [0.8, 0.4],
                    "semantic__radiology_1_similarity": [0.3, 0.7],
                    "semantic__best_match": ["diagnosis", "radiology"],
                    "semantic__best_similarity_score": [0.8, 0.7],
                },
            )

            result_df_partial.to_pickle(checkpoint_dir / "result_df.pkl")

            import pickle

            checkpoint_file = checkpoint_dir / "run_battery_checkpoint.pickle"
            with open(checkpoint_file, "wb") as f:
                pickle.dump(
                    {
                        "stage": "semantics_complete",
                        "methods_applied": [
                            "semantic__diagnosis_0_similarity",
                            "semantic__radiology_1_similarity",
                            "semantic__best_match",
                            "semantic__best_similarity_score",
                        ],
                        "timestamp": "2026-12-14 21:00:00",
                        "record_count": 2,
                        "processed_indices": [0, 1],
                    },
                    f,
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
                mock.patch(
                    "sklearn.metrics.pairwise.cosine_similarity"
                ) as mock_cos_sim,
                mock.patch(
                    "pat2vec.pat2vec_semantic.run_battery._apply_modernbert_classification",
                ) as mock_modernbert,
            ):
                from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

                mock_cos_sim.return_value = np.array(
                    [[0.8, 0.3], [0.4, 0.7]],
                    dtype=np.float32,
                )

                # Return a DataFrame with the columns ModernBERT would add
                mock_modernbert.return_value = pd.DataFrame(
                    {
                        "_id": ["doc1", "doc2"],
                        "semantic__diagnosis_0_similarity": [0.8, 0.4],
                        "semantic__radiology_1_similarity": [0.3, 0.7],
                        "semantic__best_match": ["diagnosis", "radiology"],
                        "semantic__best_similarity_score": [0.8, 0.7],
                        "modernbert__predicted_label": ["diagnosis", "radiology"],
                        "modernbert__confidence": [0.95, 0.92],
                    },
                )

                result_df_resumed = run_semantic_battery(
                    test_df_2.copy(),
                    self.queries,
                    enable_modernbert_classification=True,
                    checkpoint_dir=str(checkpoint_dir),
                )

                assert "modernbert__predicted_label" in result_df_resumed.columns
                assert "modernbert__confidence" in result_df_resumed.columns
                mock_modernbert.assert_called_once()

    def test_resume_with_incomplete_methods(self):
        """Test that resume only applies methods that weren't completed."""
        import tempfile

        with tempfile.TemporaryDirectory() as tmpdir:
            checkpoint_dir = Path(tmpdir) / "checkpoint"
            checkpoint_dir.mkdir(parents=True, exist_ok=True)

            test_df_2 = pd.DataFrame(
                {
                    "_id": ["doc1", "doc2"],
                    "body_analysed": [
                        "Patient has diabetes and hypertension",
                        "Radiology report shows pulmonary nodule",
                    ],
                },
            )

            result_df_partial = pd.DataFrame(
                {
                    "_id": ["doc1", "doc2"],
                    "semantic__diagnosis_0_similarity": [0.8, 0.4],
                    "semantic__radiology_1_similarity": [0.3, 0.7],
                    "semantic__best_match": ["diagnosis", "radiology"],
                    "semantic__best_similarity_score": [0.8, 0.7],
                },
            )

            result_df_partial.to_pickle(checkpoint_dir / "result_df.pkl")

            import pickle

            checkpoint_file = checkpoint_dir / "run_battery_checkpoint.pickle"
            with open(checkpoint_file, "wb") as f:
                pickle.dump(
                    {
                        "stage": "semantics_complete",
                        "methods_applied": [
                            "semantic__diagnosis_0_similarity",
                            "semantic__radiology_1_similarity",
                            "semantic__best_match",
                            "semantic__best_similarity_score",
                        ],
                        "timestamp": "2026-12-14 21:00:00",
                        "record_count": 2,
                        "processed_indices": [0, 1],
                    },
                    f,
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
                mock.patch(
                    "sklearn.metrics.pairwise.cosine_similarity"
                ) as mock_cos_sim,
                mock.patch(
                    "pat2vec.pat2vec_semantic.run_battery._apply_kmeans_clustering",
                ) as mock_kmeans,
            ):
                from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

                mock_cos_sim.return_value = np.array(
                    [[0.8, 0.3], [0.4, 0.7]],
                    dtype=np.float32,
                )

                # Return a copy with cluster__kmeans column added
                def kmeans_side_effect(df, n_clusters):
                    result = df.copy()
                    result["cluster__kmeans"] = [0] * len(df)
                    return result

                mock_kmeans.side_effect = kmeans_side_effect

                result_df_resumed = run_semantic_battery(
                    test_df_2.copy(),
                    self.queries,
                    enable_kmeans=True,
                    kmeans_clusters=5,
                    checkpoint_dir=str(checkpoint_dir),
                )

                assert "cluster__kmeans" in result_df_resumed.columns
                mock_kmeans.assert_called_once()

    def test_resume_preserves_existing_columns(self):
        """Test that resume preserves columns from original run."""
        import tempfile

        with tempfile.TemporaryDirectory() as tmpdir:
            checkpoint_dir = Path(tmpdir) / "checkpoint"
            checkpoint_dir.mkdir(parents=True, exist_ok=True)

            test_df_2 = pd.DataFrame(
                {
                    "_id": ["doc1", "doc2"],
                    "body_analysed": [
                        "Patient has diabetes and hypertension",
                        "Radiology report shows pulmonary nodule",
                    ],
                },
            )

            result_df_partial = pd.DataFrame(
                {
                    "_id": ["doc1", "doc2"],
                    "semantic__diagnosis_0_similarity": [0.8, 0.4],
                    "semantic__radiology_1_similarity": [0.3, 0.7],
                    "semantic__best_match": ["diagnosis", "radiology"],
                    "semantic__best_similarity_score": [0.8, 0.7],
                    "cluster__kmeans": [0, 1],
                },
            )

            result_df_partial.to_pickle(checkpoint_dir / "result_df.pkl")

            import pickle

            checkpoint_file = checkpoint_dir / "run_battery_checkpoint.pickle"
            with open(checkpoint_file, "wb") as f:
                pickle.dump(
                    {
                        "stage": "semantics_complete",
                        "methods_applied": [
                            "semantic__diagnosis_0_similarity",
                            "semantic__radiology_1_similarity",
                            "semantic__best_match",
                            "semantic__best_similarity_score",
                            "cluster__kmeans",
                        ],
                        "timestamp": "2026-12-14 21:00:00",
                        "record_count": 2,
                        "processed_indices": [0, 1],
                    },
                    f,
                )

            with (
                mock.patch(
                    "pat2vec.pat2vec_semantic.run_battery._get_embedding_model",
                ),
                mock.patch("sklearn.metrics.pairwise.cosine_similarity"),
            ):
                from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

                result_df_resumed = run_semantic_battery(
                    test_df_2.copy(),
                    self.queries,
                    checkpoint_dir=str(checkpoint_dir),
                )

                for col in [
                    "semantic__diagnosis_0_similarity",
                    "semantic__radiology_1_similarity",
                    "cluster__kmeans",
                ]:
                    assert col in result_df_resumed.columns
                    assert (
                        result_df_resumed[col].tolist()
                        == result_df_partial[col].tolist()
                    )


if __name__ == "__main__":
    import unittest

    unittest.main()
