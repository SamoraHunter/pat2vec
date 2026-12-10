"""Performance benchmarking metrics."""

import re

import numpy as np
import pandas as pd


class BenchmarkMetrics:
    """Compute benchmark metrics comparing cluster labels to ground truth."""

    def __init__(self):
        self.metrics_ = {}

    def _normalize_for_comparison(self, label: str) -> str:
        """Normalize label for comparison (lowercase, remove special chars)."""
        if not isinstance(label, str):
            return ""

        # Lowercase and keep only alphanumeric and spaces
        normalized = re.sub(r"[^a-z0-9\s]", "", label.lower().strip())
        # Collapse multiple spaces
        normalized = re.sub(r"\s+", " ", normalized)
        return normalized.strip()

    def _calculate_similarity(self, pred: str, true: str) -> float:
        """Calculate string similarity score (0-1)."""
        pred_norm = self._normalize_for_comparison(pred)
        true_norm = self._normalize_for_comparison(true)

        if not pred_norm or not true_norm:
            return 0.0

        # Exact match
        if pred_norm == true_norm:
            return 1.0

        # Check for substring overlap (contains relationship)
        pred_words = set(pred_norm.split())
        true_words = set(true_norm.split())

        if not pred_words or not true_words:
            return 0.0

        # Jaccard similarity
        intersection = len(pred_words & true_words)
        union = len(pred_words | true_words)
        jaccard = intersection / union if union > 0 else 0.0

        # Check if one contains the other
        pred_contains_true = pred_norm in true_norm or true_norm in pred_norm
        if pred_contains_true:
            return min(1.0, jaccard + 0.3)  # Bonus for containment

        return jaccard

    def compute_metrics(
        self,
        documents_df: pd.DataFrame,
        cluster_labels: np.ndarray,
        pred_labels: dict,
        true_label_column: str = "document_description",
    ) -> dict:
        """Compute performance metrics.

        Args:
            documents_df: Original document DataFrame
            cluster_labels: Cluster assignments array
            pred_labels: Dict mapping cluster_id to predicted label info
            true_label_column: Column with ground truth labels

        Returns:
            Dict with accuracy, precision, recall, F1 scores,
            fuzzy match metrics, confusion matrix, and classification report

        """
        from sklearn.metrics import (
            accuracy_score,
            classification_report,
            confusion_matrix,
            f1_score,
            precision_score,
            recall_score,
        )

        df = documents_df.copy()
        df["_cluster"] = cluster_labels
        df["true_label"] = df[true_label_column].apply(
            lambda x: (
                self._normalize_for_comparison(str(x)) if isinstance(x, str) else ""
            ),
        )

        true_labels = []
        pred_labels_flat = []
        fuzzy_scores = []

        for _, row in df.iterrows():
            cluster_id = int(row["_cluster"])
            if cluster_id == -1:
                continue

            true_label = row["true_label"]
            pred_info = pred_labels.get(cluster_id, {})
            pred_label = pred_info.get("generated_label", "unknown")

            # Normalize predicted label for comparison
            pred_label_norm = self._normalize_for_comparison(pred_label)

            # Calculate fuzzy similarity score
            sim_score = self._calculate_similarity(pred_label_norm, true_label)
            fuzzy_scores.append(sim_score)

            # For strict matching, use normalized versions
            true_labels.append(true_label)
            pred_labels_flat.append(pred_label_norm or "unknown")

        metrics = {
            # Strict accuracy (exact match after normalization)
            "accuracy": accuracy_score(true_labels, pred_labels_flat),
            # Weighted metrics using sklearn
            "precision_weighted": precision_score(
                true_labels,
                pred_labels_flat,
                average="weighted",
                zero_division=0,
            ),
            "recall_weighted": recall_score(
                true_labels,
                pred_labels_flat,
                average="weighted",
                zero_division=0,
            ),
            "f1_weighted": f1_score(
                true_labels,
                pred_labels_flat,
                average="weighted",
                zero_division=0,
            ),
            # Fuzzy match accuracy (more realistic - allows partial matches)
            "accuracy_fuzzy_mean": np.mean(fuzzy_scores),
            "accuracy_fuzzy_at_75": np.mean([s >= 0.75 for s in fuzzy_scores]),
            "accuracy_fuzzy_at_50": np.mean([s >= 0.50 for s in fuzzy_scores]),
            "n_documents": len(true_labels),
        }

        n_clusters_unique = len(set(cluster_labels)) - (
            1 if -1 in cluster_labels else 0
        )
        metrics["n_clusters"] = max(n_clusters_unique, 1)
        metrics["random_baseline"] = 100.0 / max(metrics["n_clusters"], 1)

        # Per-class precision/recall/F1
        unique_classes = sorted(set(true_labels))
        per_class_metrics = {}
        for cls in unique_classes:
            precision = precision_score(
                true_labels,
                pred_labels_flat,
                labels=[cls],
                average="weighted",
                zero_division=0,
            )
            recall = recall_score(
                true_labels,
                pred_labels_flat,
                labels=[cls],
                average="weighted",
                zero_division=0,
            )
            f1 = f1_score(
                true_labels,
                pred_labels_flat,
                labels=[cls],
                average="weighted",
                zero_division=0,
            )
            per_class_metrics[cls] = {
                "precision": precision,
                "recall": recall,
                "f1": f1,
            }
        metrics["per_class_metrics"] = per_class_metrics

        # Confusion matrix
        metrics["confusion_matrix"] = confusion_matrix(
            true_labels,
            pred_labels_flat,
            labels=unique_classes,
        ).tolist()

        # sklearn classification report dict
        metrics["classification_report"] = classification_report(
            true_labels,
            pred_labels_flat,
            output_dict=True,
            zero_division=0,
        )

        self.metrics_ = metrics
        return metrics

    def print_detailed_metrics(self, metrics: dict):
        """Print detailed metrics."""
        print(f"\n{'=' * 60}")
        print("DETAILED BENCHMARK METRICS")
        print(f"{'=' * 60}")

        print("\nStrict Matching (exact normalized labels):")
        print(f"  Accuracy:     {metrics['accuracy'] * 100:.2f}%")
        print(f"  Precision:    {metrics['precision_weighted'] * 100:.2f}%")
        print(f"  Recall:       {metrics['recall_weighted'] * 100:.2f}%")
        print(f"  F1-Score:     {metrics['f1_weighted'] * 100:.2f}%")

        print("\nFuzzy Matching (allows partial matches - more realistic):")
        print(
            f"  Mean similarity score:    {metrics['accuracy_fuzzy_mean'] * 100:.2f}%",
        )
        print(
            f"  >= 75% similarity:        {metrics['accuracy_fuzzy_at_75'] * 100:.2f}%",
        )
        print(
            f"  >= 50% similarity:        {metrics['accuracy_fuzzy_at_50'] * 100:.2f}%",
        )

        print(f"\nN Documents:    {metrics['n_documents']:,}")
        print(f"N Clusters:     {metrics['n_clusters']}")
        print(f"Random Baseline: {metrics.get('random_baseline', 0):.2f}%")
