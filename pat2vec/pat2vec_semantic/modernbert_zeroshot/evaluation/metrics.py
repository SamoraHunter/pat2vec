"""Evaluation metrics for ModernBERT document classification."""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


def compute_classification_metrics(
    y_true: list[str],
    y_pred: list[str],
    labels: list[str] | None = None,
) -> dict[str, float]:
    """Compute classification evaluation metrics.

    Args:
        y_true: Ground truth labels.
        y_pred: Predicted labels.
        labels: Optional list of all possible labels.

    Returns:
        Dict with accuracy, precision, recall, F1 scores.

    """
    try:
        from sklearn.metrics import (
            accuracy_score,
            classification_report,
            confusion_matrix,
            f1_score,
            precision_score,
            recall_score,
        )
    except ImportError:
        logger.warning("sklearn not available, using basic metrics")
        return _basic_metrics(y_true, y_pred)

    if len(y_true) != len(y_pred):
        msg = "y_true and y_pred must have same length"
        raise ValueError(msg)

    accuracy = accuracy_score(y_true, y_pred)

    precision_weighted = precision_score(
        y_true,
        y_pred,
        average="weighted",
        zero_division=0,
    )

    recall_weighted = recall_score(
        y_true,
        y_pred,
        average="weighted",
        zero_division=0,
    )

    f1_weighted = f1_score(
        y_true,
        y_pred,
        average="weighted",
        zero_division=0,
    )

    precision_macro = precision_score(
        y_true,
        y_pred,
        average="macro",
        zero_division=0,
    )

    recall_macro = recall_score(
        y_true,
        y_pred,
        average="macro",
        zero_division=0,
    )

    f1_macro = f1_score(
        y_true,
        y_pred,
        average="macro",
        zero_division=0,
    )

    reports = classification_report(
        y_true,
        y_pred,
        output_dict=True,
        zero_division=0,
    )

    metrics = {
        "accuracy": float(accuracy),
        "precision_weighted": float(precision_weighted),
        "recall_weighted": float(recall_weighted),
        "f1_weighted": float(f1_weighted),
        "precision_macro": float(precision_macro),
        "recall_macro": float(recall_macro),
        "f1_macro": float(f1_macro),
        "classification_report": reports,
    }

    if labels:
        conf_mat = confusion_matrix(y_true, y_pred, labels=labels)
        metrics["confusion_matrix"] = conf_mat.tolist()

    return metrics


def compute_top_k_accuracy(
    ranked_labels: list[list[str]],
    true_labels: list[str],
    k: int = 3,
) -> float:
    """Compute top-k accuracy.

    Args:
        ranked_labels: List of ranked label lists.
        true_labels: Ground truth labels.
        k: Number of top positions to check.

    Returns:
        Top-k accuracy (fraction where true label in top-k).

    """
    correct = 0
    total = len(true_labels)

    for preds, true_label in zip(ranked_labels, true_labels, strict=True):
        if true_label in preds[:k]:
            correct += 1

    return correct / total if total > 0 else 0.0


def compute_multilabel_metrics(
    y_true: list[list[str]],
    y_pred: list[list[str]],
) -> dict[str, float]:
    """Compute multi-label classification metrics.

    Args:
        y_true: List of sets of true labels per sample.
        y_pred: List of sets of predicted labels per sample.

    Returns:
        Dict with micro/macro F1 and other metrics.

    """
    try:
        from sklearn.metrics import (
            f1_score,
            precision_score,
            recall_score,
        )
    except ImportError:
        logger.warning("sklearn not available")
        return {}

    all_labels = set()
    for labels in y_true + y_pred:
        all_labels.update(labels)
    all_labels = sorted(all_labels)

    from sklearn.preprocessing import MultiLabelBinarizer

    mlb = MultiLabelBinarizer(classes=all_labels)

    y_true_bin = mlb.fit_transform(y_true)
    y_pred_bin = mlb.transform(y_pred)

    return {
        "precision_micro": float(
            precision_score(y_true_bin, y_pred_bin, average="micro", zero_division=0),
        ),
        "recall_micro": float(
            recall_score(y_true_bin, y_pred_bin, average="micro", zero_division=0),
        ),
        "f1_micro": float(
            f1_score(y_true_bin, y_pred_bin, average="micro", zero_division=0),
        ),
        "precision_macro": float(
            precision_score(y_true_bin, y_pred_bin, average="macro", zero_division=0),
        ),
        "recall_macro": float(
            recall_score(y_true_bin, y_pred_bin, average="macro", zero_division=0),
        ),
        "f1_macro": float(
            f1_score(y_true_bin, y_pred_bin, average="macro", zero_division=0),
        ),
    }


def _basic_metrics(
    y_true: list[str],
    y_pred: list[str],
) -> dict[str, float]:
    """Basic metrics without sklearn."""
    correct = sum(1 for t, p in zip(y_true, y_pred, strict=True) if t == p)
    total = len(y_true)

    return {
        "accuracy": correct / total if total > 0 else 0.0,
        "precision_weighted": 0.0,
        "recall_weighted": 0.0,
        "f1_weighted": 0.0,
    }


def compute_score_statistics(
    scores: list[float],
) -> dict[str, float]:
    """Compute score distribution statistics.

    Args:
        scores: List of classification confidence scores.

    Returns:
        Dict with mean, median, min, max, std.

    """
    if not scores:
        return {}

    import numpy as np

    scores_arr = np.array(scores)

    return {
        "mean": float(np.mean(scores_arr)),
        "median": float(np.median(scores_arr)),
        "min": float(np.min(scores_arr)),
        "max": float(np.max(scores_arr)),
        "std": float(np.std(scores_arr)) if len(scores) > 1 else 0.0,
    }
