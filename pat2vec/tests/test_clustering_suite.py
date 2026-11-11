"""Unit tests for clustering suite including LLM classification."""

import unittest
from unittest import mock

import pandas as pd
import requests


class TestClusterDocsWithLlmClassification(unittest.TestCase):
    """Test cluster_docs_with_llm_classification() with mocked Ollama API."""

    def setUp(self):
        """Set up test fixtures."""
        from pat2vec.pat2vec_clustering.cluster_by_queries import (
            cluster_docs_with_llm_classification,
        )

        self.cluster_docs_with_llm_classification = cluster_docs_with_llm_classification

    @mock.patch("requests.get")
    @mock.patch("requests.post")
    def test_happy_path_valid_json_response(self, mock_post, mock_get):
        """Test happy path - Ollama returns valid JSON with classification."""
        df = pd.DataFrame(
            {
                "_id": [1, 2],
                "body_analysed": ["Patient discharge summary", "Radiology report"],
            },
        )
        queries = ["MDT notes", "Discharge summaries"]

        mock_get_response = mock.Mock()
        mock_get_response.json.return_value = {
            "models": [{"model": "gemma2:latest"}],
        }
        mock_get_response.status_code = 200
        mock_get.return_value = mock_get_response

        mock_post_response = mock.Mock()
        mock_post_response.raise_for_status = mock.Mock()
        mock_post_response.json.return_value = {
            "message": {"content": '{"category_index": 1, "confidence": 0.95}'},
        }
        mock_post_response.text = ""
        mock_post_response.status_code = 200
        mock_post.return_value = mock_post_response

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            ollama_base_url="http://localhost:11434",
            max_retries=1,
        )

        self.assertIn("llm_document_type", result.columns)
        self.assertIn("llm_score", result.columns)
        self.assertEqual(len(result), 2)

    @mock.patch("requests.get")
    @mock.patch("requests.post")
    def test_ollama_connection_error_fallback_to_semantic(self, mock_post, mock_get):
        """Test Ollama connection error falls back to semantic similarity."""
        df = pd.DataFrame(
            {
                "_id": [1],
                "body_analysed": ["Medical consultation note"],
            },
        )
        queries = ["MDT notes", "Radiology reports"]

        mock_get.side_effect = requests.exceptions.ConnectionError("Connection refused")

        mock_post.side_effect = requests.exceptions.ConnectionError(
            "Connection refused",
        )

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            ollama_base_url="http://localhost:11434",
            max_retries=1,
        )

        self.assertIn("llm_document_type", result.columns)
        self.assertEqual(len(result), 1)

    def test_empty_document_list(self):
        """Test empty document list returns empty DataFrame."""
        df = pd.DataFrame(columns=["_id", "body_analysed"])
        queries = ["MDT notes"]

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
        )

        self.assertTrue(result.empty)

    @mock.patch("requests.get")
    @mock.patch("requests.post")
    def test_malformed_json_response(self, mock_post, mock_get):
        """Test malformed JSON response falls back to semantic similarity."""
        df = pd.DataFrame(
            {
                "_id": [1],
                "body_analysed": ["Clinical note"],
            },
        )
        queries = ["MDT notes"]

        mock_get_response = mock.Mock()
        mock_get_response.json.return_value = {
            "models": [{"model": "gemma2:latest"}],
        }
        mock_get_response.status_code = 200
        mock_get.return_value = mock_get_response

        mock_post_response = mock.Mock()
        mock_post_response.raise_for_status = mock.Mock()
        mock_post_response.json.return_value = {"response": "invalid"}
        mock_post_response.text = ""
        mock_post_response.status_code = 200
        mock_post.return_value = mock_post_response

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            ollama_base_url="http://localhost:11434",
            max_retries=1,
        )

        self.assertIn("llm_document_type", result.columns)
        self.assertEqual(len(result), 1)

    @mock.patch("requests.get")
    @mock.patch("requests.post")
    def test_missing_fields_in_response(self, mock_post, mock_get):
        """Test response with missing 'response' field."""
        df = pd.DataFrame(
            {
                "_id": [1],
                "body_analysed": ["Test note"],
            },
        )
        queries = ["MDT notes"]

        mock_get_response = mock.Mock()
        mock_get_response.json.return_value = {
            "models": [{"model": "gemma2:latest"}],
        }
        mock_get_response.status_code = 200
        mock_get.return_value = mock_get_response

        mock_post_response = mock.Mock()
        mock_post_response.raise_for_status = mock.Mock()
        mock_post_response.json.return_value = {}
        mock_post_response.text = ""
        mock_post_response.status_code = 200
        mock_post.return_value = mock_post_response

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            ollama_base_url="http://localhost:11434",
            max_retries=1,
        )

        self.assertIn("llm_document_type", result.columns)
        self.assertEqual(len(result), 1)

    @mock.patch("requests.get")
    @mock.patch("requests.post")
    def test_retry_logic_multiple_failures_before_success(self, mock_post, mock_get):
        """Test retry logic with multiple failures before success."""
        df = pd.DataFrame(
            {
                "_id": [1],
                "body_analysed": ["Medical note"],
            },
        )
        queries = ["MDT notes"]

        call_count = [0]

        def side_effect(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] < 3:
                response = mock.Mock()
                response.raise_for_status = mock.Mock()
                response.json.return_value = {
                    "message": {
                        "content": '{"category_index": "invalid", "confidence": 0.5}',
                    },
                }
                response.text = ""
                response.status_code = 200
                return response
            response = mock.Mock()
            response.raise_for_status = mock.Mock()
            response.json.return_value = {
                "message": {"content": '{"category_index": 0, "confidence": 0.95}'},
            }
            response.text = ""
            response.status_code = 200
            return response

        mock_get_response = mock.Mock()
        mock_get_response.json.return_value = {
            "models": [{"model": "gemma2:latest"}],
        }
        mock_get_response.status_code = 200
        mock_get.return_value = mock_get_response

        mock_post.side_effect = side_effect

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            ollama_base_url="http://localhost:11434",
            max_retries=5,
        )

        self.assertEqual(call_count[0], 3)
        self.assertIn("llm_document_type", result.columns)

    @mock.patch("requests.get")
    @mock.patch("requests.post")
    def test_verify_correct_api_endpoint_called(self, mock_post, mock_get):
        """Test that correct Ollama API endpoint is called with expected payload."""
        df = pd.DataFrame(
            {
                "_id": [1],
                "body_analysed": ["Test document"],
            },
        )
        queries = ["MDT notes"]

        mock_get_response = mock.Mock()
        mock_get_response.json.return_value = {
            "models": [{"model": "gemma2:latest"}],
        }
        mock_get_response.status_code = 200
        mock_get.return_value = mock_get_response

        mock_post_response = mock.Mock()
        mock_post_response.raise_for_status = mock.Mock()
        mock_post_response.json.return_value = {
            "message": {"content": '{"category_index": 0, "confidence": 0.95}'},
        }
        mock_post_response.text = ""
        mock_post_response.status_code = 200
        mock_post.return_value = mock_post_response

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            ollama_base_url="http://localhost:11434",
            ollama_model="gemma2:latest",
        )

        mock_post.assert_called_once()
        call_args = mock_post.call_args
        self.assertEqual(call_args[0][0], "http://localhost:11434/api/chat")
        payload = call_args[1]["json"]
        self.assertIn("model", payload)
        self.assertIn("messages", payload)
        self.assertEqual(payload["stream"], False)

    @mock.patch("requests.get")
    @mock.patch("requests.post")
    def test_multiple_documents_mixed_results(self, mock_post, mock_get):
        """Test multiple documents with some successful and some failed LLM calls."""
        df = pd.DataFrame(
            {
                "_id": [1, 2, 3],
                "body_analysed": ["Note 1", "Note 2", "Note 3"],
            },
        )
        queries = ["MDT notes", "Radiology"]

        mock_get_response = mock.Mock()
        mock_get_response.json.return_value = {
            "models": [{"model": "gemma2:latest"}],
        }
        mock_get_response.status_code = 200
        mock_get.return_value = mock_get_response

        mock_post_success = mock.Mock()
        mock_post_success.raise_for_status = mock.Mock()
        mock_post_success.json.return_value = {"response": "0"}
        mock_post_success.text = ""
        mock_post_success.status_code = 200

        mock_post_fail = mock.Mock()
        mock_post_fail.raise_for_status = mock.Mock()
        mock_post_fail.json.return_value = {"response": ""}
        mock_post_fail.text = ""
        mock_post_fail.status_code = 200

        mock_post.side_effect = [
            mock_post_success,
            mock_post_fail,
            mock_post_success,
        ]

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            ollama_base_url="http://localhost:11434",
            max_retries=1,
        )

        self.assertEqual(len(result), 3)
        self.assertIn("llm_document_type", result.columns)


class TestGetLlmClassificationSummary(unittest.TestCase):
    """Test get_llm_classification_summary()."""

    def setUp(self):
        """Set up test fixtures."""
        from pat2vec.pat2vec_clustering.cluster_by_queries import (
            get_llm_classification_summary,
        )

        self.get_llm_classification_summary = get_llm_classification_summary

    def test_valid_classification_results(self):
        """Test summary with valid classification data."""
        df = pd.DataFrame(
            {
                "llm_document_type": ["MDT notes", "MDT notes", "Radiology"],
                "llm_score": [0.9, 0.85, 0.7],
                "body_analysed": [
                    "Patient discharge summary",
                    "Follow up note",
                    "X-ray report",
                ],
            },
        )

        summary = self.get_llm_classification_summary(df)

        self.assertIn("MDT notes", summary)
        self.assertIn("Radiology", summary)
        self.assertEqual(summary["MDT notes"]["count"], 2)
        self.assertEqual(summary["Radiology"]["count"], 1)

    def test_missing_classification_column_raises_error(self):
        """Test that missing classification column raises ValueError."""
        df = pd.DataFrame(
            {
                "body_analysed": ["doc1", "doc2"],
                "llm_score": [0.9, 0.8],
            },
        )

        with self.assertRaises(ValueError) as ctx:
            self.get_llm_classification_summary(df)

        self.assertIn("classification column", str(ctx.exception).lower())

    def test_empty_dataframe(self):
        """Test summary with empty DataFrame."""
        df = pd.DataFrame(columns=["llm_document_type", "llm_score", "body_analysed"])

        summary = self.get_llm_classification_summary(df)

        self.assertEqual(summary, {})


class TestLlmClassificationEdgeCases(unittest.TestCase):
    """Test edge cases for LLM classification."""

    def setUp(self):
        """Set up test fixtures."""
        from pat2vec.pat2vec_clustering.cluster_by_queries import (
            cluster_docs_with_llm_classification,
        )

        self.cluster_docs_with_llm_classification = cluster_docs_with_llm_classification

    @mock.patch("requests.get")
    @mock.patch("requests.post")
    def test_index_out_of_range_response(self, mock_post, mock_get):
        """Test LLM returns index out of valid range."""
        df = pd.DataFrame(
            {
                "_id": [1],
                "body_analysed": ["Note"],
            },
        )
        queries = ["MDT notes"]

        mock_get_response = mock.Mock()
        mock_get_response.json.return_value = {
            "models": [{"model": "gemma2:latest"}],
        }
        mock_get_response.status_code = 200
        mock_get.return_value = mock_get_response

        mock_post_response = mock.Mock()
        mock_post_response.raise_for_status = mock.Mock()
        mock_post_response.json.return_value = {"response": "99"}
        mock_post_response.text = ""
        mock_post_response.status_code = 200
        mock_post.return_value = mock_post_response

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            ollama_base_url="http://localhost:11434",
            max_retries=1,
        )

        self.assertIn("llm_document_type", result.columns)
        self.assertEqual(len(result), 1)

    @mock.patch("requests.get")
    @mock.patch("requests.post")
    def test_no_numbers_in_response(self, mock_post, mock_get):
        """Test LLM response contains no numbers."""
        df = pd.DataFrame(
            {
                "_id": [1],
                "body_analysed": ["Note"],
            },
        )
        queries = ["MDT notes"]

        mock_get_response = mock.Mock()
        mock_get_response.json.return_value = {
            "models": [{"model": "gemma2:latest"}],
        }
        mock_get_response.status_code = 200
        mock_get.return_value = mock_get_response

        mock_post_response = mock.Mock()
        mock_post_response.raise_for_status = mock.Mock()
        mock_post_response.json.return_value = {"response": "This is a text response"}
        mock_post_response.text = ""
        mock_post_response.status_code = 200
        mock_post.return_value = mock_post_response

        result = self.cluster_docs_with_llm_classification(
            df,
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            ollama_base_url="http://localhost:11434",
            max_retries=1,
        )

        self.assertIn("llm_document_type", result.columns)
        self.assertEqual(len(result), 1)

    def test_missing_model_parameters(self):
        """Test that missing model_name and model_path raises ValueError."""
        df = pd.DataFrame({"_id": [1], "body_analysed": ["Note"]})
        queries = ["MDT notes"]

        with self.assertRaises(ValueError) as ctx:
            self.cluster_docs_with_llm_classification(
                df,
                queries=queries,
            )

        self.assertIn("model_name or model_path", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
