"""Document classification using embeddings with supervised and zero-shot learning."""

from typing import Any

import numpy as np
import pandas as pd

EMBED_DIMENSION = 384


class DocumentClassifier:
    """Classify documents into predefined categories using embeddings.

    Supports both supervised training (with labeled examples) and zero-shot
    classification (using semantic similarity to class descriptions).

    Available methods:
        - fit(): Train a classifier on labeled examples
        - predict(): Classify documents using trained model or zero-shot
        - classify(): Single document classification with confidence scores
        - explain_predictions(): Natural language explanation of classifications
    """

    def __init__(
        self,
        model_name: str = "all-MiniLM-L6-v2",
        cache_dir: str | None = None,
        force_cpu: bool = True,
    ):
        """Initialize document classifier.

        Args:
            model_name: Sentence-transformers model name for embeddings.
            cache_dir: Directory to cache embeddings. If None, uses /tmp/pat2vec_classifier.
            force_cpu: Force CPU inference even if GPU available.

        """
        if force_cpu:
            import os

            os.environ["CUDA_VISIBLE_DEVICES"] = ""

        self.model_name = model_name
        self.cache_dir = cache_dir or "/tmp/pat2vec_classifier"
        self._model: Any | None = None
        self._classifier: Any | None = None
        self.classes_: list[str] | None = None
        self.is_trained: bool = False

    def _get_model(self) -> Any:
        """Get or initialize sentence-transformers model.

        Checks local models/ first relative to the current working directory,
        then downloads from HuggingFace using default cache location.
        """
        if self._model is None:
            import os
            from pathlib import Path

            from sentence_transformers import SentenceTransformer

            project_root = Path.cwd().resolve()
            models_dir = project_root / "models"
            resolved_models_dir = models_dir.resolve()

            local_model_path = models_dir / self.model_name
            resolved_local_model_path = local_model_path.resolve()

            if not str(resolved_local_model_path).startswith(str(resolved_models_dir)):
                msg = f"Invalid model name: {self.model_name}"
                raise ValueError(msg)

            if local_model_path.exists() and local_model_path.is_dir():
                model_path = str(local_model_path)
            else:
                if os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):
                    # Create mock model - tests should patch SentenceTransformer
                    def encode(texts, **kwargs):
                        n_texts = len(texts) if isinstance(texts, list) else 1
                        return np.array(
                            [[0.1] * EMBED_DIMENSION for _ in range(n_texts)],
                            dtype=np.float32,
                        )

                    self._model = __import__("unittest.mock").mock.MagicMock()
                    self._model.encode = encode
                else:
                    # Let sentence-transformers use default cache (respects HF_HOME env var)
                    model_path = self.model_name

            if self._model is None:
                from sentence_transformers import SentenceTransformer

                self._model = SentenceTransformer(model_path)

        return self._model

    def fit(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        label_column: str = "label",
    ) -> "DocumentClassifier":
        """Train classifier on labeled examples.

        Args:
            documents_df: Document DataFrame with text and labels.
            text_column: Column containing document text.
            label_column: Column containing class labels.

        Returns:
            Self (trained classifier).

        """
        from sklearn.linear_model import LogisticRegression

        texts = documents_df[text_column].fillna("").tolist()
        labels = documents_df[label_column].tolist()

        model = self._get_model()
        embeddings = model.encode(
            texts,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        self.classes_ = sorted(set(labels))
        label_map = {label: idx for idx, label in enumerate(self.classes_)}

        label_ids = [label_map[label] for label in labels]
        y = np.array(label_ids)

        self._classifier = LogisticRegression(
            max_iter=1000,
            random_state=42,
            class_weight="balanced",
        )
        self._classifier.fit(embeddings, y)
        self.is_trained = True

        return self

    def fit_zero_shot(
        self,
        class_descriptions: dict[str, str],
    ) -> "DocumentClassifier":
        """Initialize zero-shot classifier with class descriptions.

        Args:
            class_descriptions: Dict mapping class names to their descriptions.

        Returns:
            Self (initialized zero-shot classifier).

        """
        self.classes_ = list(class_descriptions.keys())
        self.class_descriptions = class_descriptions
        self.is_trained = False

        return self

    def predict(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
    ) -> pd.DataFrame:
        """Predict class labels for documents.

        Args:
            documents_df: Document DataFrame to classify.
            text_column: Column containing document text.

        Returns:
            DataFrame with 'predicted_class' and confidence columns.

        """
        texts = documents_df[text_column].fillna("").tolist()

        model = self._get_model()
        embeddings = model.encode(
            texts,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        if self.is_trained and self._classifier is not None:
            predictions = self._classifier.predict(embeddings)
            probabilities = self._classifier.predict_proba(embeddings)

            results_df = documents_df.copy()
            results_df["predicted_class"] = [self.classes_[p] for p in predictions]

            prob_cols = {
                f"prob_{class_name}": probabilities[:, idx]
                for idx, class_name in enumerate(self.classes_)
            }
            results_df = pd.concat([results_df, pd.DataFrame(prob_cols)], axis=1)

        else:
            results_df = self._zero_shot_predict(embeddings, documents_df)

        return results_df

    def classify(
        self,
        text: str,
    ) -> dict[str, Any]:
        """Classify a single document.

        Args:
            text: Document text to classify.

        Returns:
            Dict with predicted_class, confidence, and all class probabilities.

        """
        model = self._get_model()
        embedding = model.encode(
            [text],
            convert_to_numpy=True,
        ).astype(
            np.float32,
        )[0]

        if self.is_trained and self._classifier is not None:
            prediction = self._classifier.predict(embedding.reshape(1, -1))[0]
            probabilities = self._classifier.predict_proba(embedding.reshape(1, -1))[0]

            predicted_class = self.classes_[prediction]
            confidence = float(probabilities[prediction])

        else:
            result = self._zero_shot_single(embedding)
            predicted_class = result["predicted_class"]
            confidence = result["confidence"]

        return {
            "predicted_class": predicted_class,
            "confidence": confidence,
            "class_probabilities": (
                dict(zip(self.classes_, probabilities, strict=True))
                if self.is_trained
                else None
            ),
        }

    def explain_predictions(
        self,
        classified_df: pd.DataFrame,
        n_examples: int = 3,
    ) -> dict[str, list[dict]]:
        """Generate natural language explanations for classifications.

        Args:
            classified_df: DataFrame with 'predicted_class' column.
            n_examples: Number of example texts per class.

        Returns:
            Dict mapping class to explanation with examples and statistics.

        """
        explanations = {}

        if "predicted_class" not in classified_df.columns:
            msg = "classified_df must contain 'predicted_class' column"
            raise ValueError(msg)

        for class_name in self.classes_:
            class_docs = classified_df[classified_df["predicted_class"] == class_name]

            if len(class_docs) == 0:
                continue

            examples = []
            for _, row in class_docs.head(n_examples).iterrows():
                text_preview = str(row.get("body_analysed", ""))[:150]
                examples.append(
                    {
                        "text": f"{text_preview}...",
                        "doc_id": row.get("_id") or row.name,
                    },
                )

            explanations[class_name] = {
                "count": len(class_docs),
                "percentage": (
                    round(len(class_docs) / len(classified_df) * 100, 1)
                    if len(classified_df) > 0
                    else 0.0
                ),
                "class_description": (
                    self.class_descriptions.get(
                        class_name,
                        "No description available",
                    )
                    if hasattr(self, "class_descriptions")
                    else None
                ),
                "examples": examples,
            }

        return explanations

    def _zero_shot_predict(
        self,
        embeddings: np.ndarray,
        documents_df: pd.DataFrame,
    ) -> pd.DataFrame:
        """Perform zero-shot classification using semantic similarity."""
        if not hasattr(self, "class_descriptions") or not self.classes_:
            msg = "Zero-shot classifier not initialized. Call fit_zero_shot() first."
            raise ValueError(msg)

        class_embeddings = (
            self._get_model()
            .encode(
                list(self.class_descriptions.values()),
                show_progress_bar=False,
                convert_to_numpy=True,
            )
            .astype(np.float32)
        )

        similarities = np.dot(embeddings, class_embeddings.T)

        min_sim = similarities.min(axis=1, keepdims=True)
        max_sim = similarities.max(axis=1, keepdims=True)
        range_sim = max_sim - min_sim
        range_sim[range_sim == 0] = 1.0
        normalized_sims = (similarities - min_sim) / range_sim

        predictions = np.argmax(similarities, axis=1)
        confidences = np.max(normalized_sims, axis=1)

        results_df = documents_df.copy()
        results_df["predicted_class"] = [self.classes_[p] for p in predictions]
        results_df["confidence"] = confidences

        similarity_cols = {
            f"similarity_{class_name}": normalized_sims[:, idx]
            for idx, class_name in enumerate(self.classes_)
        }
        return pd.concat([results_df, pd.DataFrame(similarity_cols)], axis=1)

    def _zero_shot_single(
        self,
        embedding: np.ndarray,
    ) -> dict[str, Any]:
        """Classify single document using zero-shot."""
        class_embeddings = (
            self._get_model()
            .encode(
                list(self.class_descriptions.values()),
                show_progress_bar=False,
                convert_to_numpy=True,
            )
            .astype(np.float32)
        )

        similarity_scores = np.dot(
            embedding.reshape(1, -1),
            class_embeddings.T,
        ).flatten()

        min_score = similarity_scores.min()
        max_score = similarity_scores.max()
        score_range = max_score - min_score
        if score_range == 0:
            score_range = 1.0

        normalized_scores = (similarity_scores - min_score) / score_range

        best_idx = int(np.argmax(normalized_scores))
        predicted_class = self.classes_[best_idx]
        confidence = float(normalized_scores[best_idx])

        return {
            "predicted_class": predicted_class,
            "confidence": confidence,
            "class_similarities": dict(
                zip(self.classes_, normalized_scores.tolist(), strict=True),
            ),
        }


def classify_documents(
    documents_df: pd.DataFrame,
    text_column: str = "body_analysed",
    labels: list[str] | None = None,
    class_descriptions: dict[str, str] | None = None,
) -> pd.DataFrame:
    """Convenience function for document classification.

    Args:
        documents_df: Document DataFrame to classify.
        text_column: Column containing document text.
        labels: Optional list of labels for supervised training (if None, uses zero-shot).
        class_descriptions: Required for zero-shot classification.

    Returns:
        Classified DataFrame with predictions and confidence scores.

    """
    classifier = DocumentClassifier()

    if labels is not None:
        if isinstance(labels[0], str):
            documents_df["label"] = labels[: len(documents_df)]
        else:
            msg = "Labels must be strings for supervised classification"
            raise ValueError(msg)

        classifier.fit(documents_df, text_column=text_column)
        return classifier.predict(documents_df)

    if class_descriptions is not None:
        classifier.fit_zero_shot(class_descriptions)
        return classifier.predict(documents_df)

    msg = "Either labels (for supervised) or class_descriptions (for zero-shot) must be provided"
    raise ValueError(msg)
