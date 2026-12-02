"""Unit tests for document classification module."""

import unittest
from unittest import mock

import numpy as np
import pandas as pd
import pytest


class TestDocumentClassifierHelperFunctions(unittest.TestCase):
    """Unit tests for DocumentClassifier using mock embeddings.

    These tests avoid actual model inference by testing the classifier logic
    with fixed embeddings.
    """

    def setUp(self):
        """Set up test fixtures."""
        self.classifier = __import__(
            "pat2vec.pat2vec_semantic.searching.document_classification",
            fromlist=["DocumentClassifier"],
        ).DocumentClassifier

    def test_init_defaults(self):
        """Test classifier initialization with defaults."""
        clf = self.classifier()
        assert clf.model_name == "all-MiniLM-L6-v2"
        assert clf.cache_dir == "/tmp/pat2vec_classifier"

    def test_init_custom_params(self):
        """Test classifier initialization with custom parameters."""
        clf = self.classifier(
            model_name="distilbert-base-uncased",
            cache_dir="/tmp/test_cache",
            force_cpu=False,
        )
        assert clf.model_name == "distilbert-base-uncased"
        assert clf.cache_dir == "/tmp/test_cache"

    def test_fit_with_labeled_examples(self):
        """Test supervised fitting with labeled examples."""
        clf = self.classifier()

        df = pd.DataFrame(
            {
                "body_analysed": [
                    "Patient has diabetes",
                    "Patient has hypertension",
                    "Patient needs surgery",
                ],
                "label": ["diagnosis", "diagnosis", "procedure"],
            },
        )

        result = clf.fit(df, text_column="body_analysed", label_column="label")

        assert result is clf
        assert clf.is_trained
        assert len(clf.classes_) == 2

    def test_fit_multiple_classes(self):
        """Test fitting with multiple classes."""
        clf = self.classifier()

        df = pd.DataFrame(
            {
                "body_analysed": [
                    "Patient has diabetes",
                    "Patient needs surgery",
                    "Prescribed medication",
                ],
                "label": ["diagnosis", "procedure", "treatment"],
            },
        )

        clf.fit(df, text_column="body_analysed")

        assert len(clf.classes_) == 3
        assert "diagnosis" in clf.classes_
        assert "procedure" in clf.classes_
        assert "treatment" in clf.classes_

    def test_fit_zero_shot_initialization(self):
        """Test zero-shot classifier initialization."""
        clf = self.classifier()

        class_desc = {
            "invoice": "Financial document with billing information",
            "report": "Medical assessment or clinical report",
            "letter": "Correspondence between healthcare providers",
        }

        result = clf.fit_zero_shot(class_desc)

        assert result is clf
        assert not clf.is_trained
        assert len(clf.classes_) == 3

    def test_predict_with_supervised_model(self):
        """Test prediction using a trained supervised model."""
        clf = self.classifier()

        train_df = pd.DataFrame(
            {
                "body_analysed": [
                    "Patient diagnosed with diabetes",
                    "Patient prescribed insulin",
                    "Follow-up appointment scheduled",
                ],
                "label": ["diagnosis", "treatment", "appointment"],
            },
        )

        clf.fit(train_df, text_column="body_analysed")

        test_df = pd.DataFrame(
            {
                "body_analysed": [
                    "Patient has hypertension",
                    "Medication adjusted",
                    "Annual checkup booked",
                ],
            },
        )

        result = clf.predict(test_df)

        assert "predicted_class" in result.columns
        assert len(result) == 3

    def test_predict_with_zero_shot(self):
        """Test prediction using zero-shot classification."""
        clf = self.classifier()

        class_desc = {
            "medical_note": "Clinical documentation of patient encounter",
            "lab_result": "Laboratory test results and findings",
            "admin_doc": "Administrative or organizational document",
        }

        clf.fit_zero_shot(class_desc)

        test_df = pd.DataFrame(
            {
                "body_analysed": [
                    "Blood glucose level: 120 mg/dL",
                    "Patient complaining of chest pain",
                    "Discharge summary completed",
                ],
            },
        )

        result = clf.predict(test_df)

        assert "predicted_class" in result.columns

    def test_classify_single_document(self):
        """Test classification of a single document."""
        clf = self.classifier()

        class_desc = {
            "invoice": "Financial document",
            "report": "Medical report",
        }

        clf.fit_zero_shot(class_desc)

        text = " Patient has elevated blood pressure readings."
        result = clf.classify(text)

        assert "predicted_class" in result
        assert "confidence" in result

    def test_explain_predictions(self):
        """Test natural language explanation generation."""
        clf = self.classifier()

        class_desc = {
            "invoice": "Billing document",
            "report": "Medical report",
        }

        clf.fit_zero_shot(class_desc)

        df = pd.DataFrame(
            {
                "body_analysed": ["Patient has diabetes", "Lab results pending"],
                "predicted_class": ["report", "report"],
            },
        )

        explanations = clf.explain_predictions(df, n_examples=1)

        assert "report" in explanations
        assert explanations["report"]["count"] == 2


class TestDocumentClassifierWithMockEmbeddings(unittest.TestCase):
    """Tests using fixed embeddings to avoid sentence-transformers dependency."""

    def setUp(self):
        """Set up test with mocked embedding function."""
        from pat2vec.pat2vec_semantic.searching.document_classification import (
            DocumentClassifier,
        )

        self.classifier = DocumentClassifier(model_name="mock-model")

        embeddings_dict = {}

        class MockModel:
            def encode(self, texts, **kwargs):
                results = []
                for text in texts:
                    if text not in embeddings_dict:
                        if "diagnosis" in text.lower():
                            embeddings_dict[text] = np.array([1.0, 0.0, 0.0])
                        elif "treatment" in text.lower():
                            embeddings_dict[text] = np.array([0.0, 1.0, 0.0])
                        else:
                            embeddings_dict[text] = np.array([0.0, 0.0, 1.0])
                    results.append(embeddings_dict[text])
                return np.vstack(results).astype(np.float32)

        self.classifier._model = MockModel()

    def test_fit_with_mock_embeddings(self):
        """Test fitting with mocked embeddings."""
        df = pd.DataFrame(
            {
                "body_analysed": ["diagnosis one", "treatment two"],
                "label": ["A", "B"],
            },
        )

        result = self.classifier.fit(df, text_column="body_analysed")

        assert result.is_trained

    def test_predict_with_mock_embeddings(self):
        """Test prediction with mocked embeddings."""
        df_train = pd.DataFrame(
            {
                "body_analysed": ["diagnosis example", "treatment example"],
                "label": ["A", "B"],
            },
        )

        self.classifier.fit(df_train, text_column="body_analysed")

        df_test = pd.DataFrame({"body_analysed": ["diagnosis test"]})
        result = self.classifier.predict(df_test)

        assert result.iloc[0]["predicted_class"] == "A"


class TestDocumentClassifierEdgeCases(unittest.TestCase):
    """Test edge cases and error handling."""

    def setUp(self):
        """Set up test fixtures."""
        from pat2vec.pat2vec_semantic.searching.document_classification import (
            DocumentClassifier,
        )

        self.classifier = DocumentClassifier()

    def test_predict_without_fitting_raises_error(self):
        """Test that prediction without fitting raises appropriate error."""
        df = pd.DataFrame({"body_analysed": ["test document"]})

        with pytest.raises(ValueError):
            self.classifier.predict(df)

    def test_explain_predictions_missing_column(self):
        """Test explain_predictions raises error when column missing."""
        df = pd.DataFrame({"body_analysed": ["test"]})

        with pytest.raises(ValueError):
            self.classifier.explain_predictions(df)

    def test_zero_shot_without_init_raises_error(self):
        """Test zero-shot prediction without initialization raises error."""
        from pat2vec.pat2vec_semantic.searching.document_classification import (
            DocumentClassifier,
        )

        clf = DocumentClassifier()

        df = pd.DataFrame({"body_analysed": ["test"]})

        with pytest.raises(ValueError):
            clf.predict(df)

    def test_classify_empty_text(self):
        """Test classification of empty text string."""
        from pat2vec.pat2vec_semantic.searching.document_classification import (
            DocumentClassifier,
        )

        clf = DocumentClassifier()
        clf.fit_zero_shot({"class_a": "description"})

        result = clf.classify("")

        assert "predicted_class" in result


class TestClassifyDocumentsFunction(unittest.TestCase):
    """Test the convenience classify_documents function."""

    def setUp(self):
        """Set up with mocked model for embeddings."""
        from pat2vec.pat2vec_semantic.searching.document_classification import (
            DocumentClassifier,
        )

        self.classifier = DocumentClassifier(model_name="mock-model")

        class MockModel:
            def encode(self, texts, **kwargs):
                results = []
                for text in texts:
                    if "diagnosis" in text.lower():
                        results.append(np.array([1.0, 0.0, 0.0], dtype=np.float32))
                    elif "treatment" in text.lower():
                        results.append(np.array([0.0, 1.0, 0.0], dtype=np.float32))
                    else:
                        results.append(np.array([0.0, 0.0, 1.0], dtype=np.float32))
                return np.vstack(results).astype(np.float32)

        self.classifier._model = MockModel()

    @mock.patch("sentence_transformers.SentenceTransformer")
    def test_supervised_convenience_function(self, mock_st):
        """Test supervised classification via convenience function."""
        from pat2vec.pat2vec_semantic.searching.document_classification import (
            classify_documents,
        )

        # Setup mock to return fake embeddings
        mock_model_instance = mock.MagicMock()
        mock_st.return_value = mock_model_instance

        def mock_encode(texts, **kwargs):
            results = []
            for text in texts:
                if "diagnosis" in str(text).lower():
                    results.append(np.array([1.0, 0.0, 0.0], dtype=np.float32))
                elif "treatment" in str(text).lower():
                    results.append(np.array([0.0, 1.0, 0.0], dtype=np.float32))
                else:
                    results.append(np.array([0.0, 0.0, 1.0], dtype=np.float32))
            return np.vstack(results).astype(np.float32)

        mock_model_instance.encode = mock_encode

        df = pd.DataFrame(
            {
                "body_analysed": ["diagnosis one", "treatment two"],
            },
        )

        labels = ["A", "B"]
        result = classify_documents(df, labels=labels)

        assert "predicted_class" in result.columns

    @mock.patch("sentence_transformers.SentenceTransformer")
    def test_zero_shot_convenience_function(self, mock_st):
        """Test zero-shot classification via convenience function."""
        from pat2vec.pat2vec_semantic.searching.document_classification import (
            classify_documents,
        )

        # Setup mock to return fake embeddings
        mock_model_instance = mock.MagicMock()
        mock_st.return_value = mock_model_instance

        def mock_encode(texts, **kwargs):
            results = []
            for text in texts:
                if "test" in str(text).lower():
                    results.append(np.array([1.0, 0.0, 0.0], dtype=np.float32))
                else:
                    results.append(np.array([0.0, 0.0, 1.0], dtype=np.float32))
            return np.vstack(results).astype(np.float32)

        mock_model_instance.encode = mock_encode

        df = pd.DataFrame({"body_analysed": ["test document"]})

        class_desc = {"type_a": "description"}
        result = classify_documents(df, class_descriptions=class_desc)

        assert "predicted_class" in result.columns

    def test_convenience_function_missing_args(self):
        """Test that convenience function raises error with missing args."""
        from pat2vec.pat2vec_semantic.searching.document_classification import (
            classify_documents,
        )

        df = pd.DataFrame({"body_analysed": ["test"]})

        with pytest.raises(ValueError):
            classify_documents(df)


if __name__ == "__main__":
    unittest.main()
