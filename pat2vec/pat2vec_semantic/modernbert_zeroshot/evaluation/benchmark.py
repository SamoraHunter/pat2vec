"""Benchmark utilities for ModernBERT document classification."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import pandas as pd


logger = logging.getLogger(__name__)


def benchmark_from_dataframe(
    df: pd.DataFrame,
    text_column: str = "body_analysed",
    label_column: str = "label",
) -> dict[str, Any]:
    """Benchmark classifier on DataFrame.

    Args:
        df: Document DataFrame with text and ground truth labels.
        text_column: Column containing document text.
        label_column: Column containing true labels.

    Returns:
        Dict with metrics and example classifications.

    """
    from .metrics import compute_classification_metrics

    texts = df[text_column].fillna("").tolist()
    true_labels = df[label_column].tolist()

    predictions = []
    for _text in texts:
        pred = "unknown"
        predictions.append(pred)

    metrics = compute_classification_metrics(true_labels, predictions)

    return {
        "num_samples": len(texts),
        "metrics": metrics,
        "text_column": text_column,
        "label_column": label_column,
    }


def benchmark_with_pipeline(
    df: pd.DataFrame,
    classifier: Any,
    text_column: str = "body_analysed",
    label_column: str = "label",
    mode: str = "single",
) -> dict[str, Any]:
    """Run full pipeline benchmark.

    Args:
        df: Document DataFrame.
        classifier: ModernBertClassifier instance.
        text_column: Text column name.
        label_column: Label column name.
        mode: 'single' or 'multi'.

    Returns:
        Benchmark results with predictions and metrics.

    """
    texts = df[text_column].fillna("").tolist()
    true_labels = df[label_column].tolist()

    predictions = []
    scores_list = []

    for text in texts:
        if mode == "single":
            result = classifier.classify(
                text,
                candidate_labels=list(set(true_labels)),
                multi_label=False,
            )
            pred = result["labels"][0]
            score = float(result["scores"][0])
        else:
            result = classifier.classify(
                text,
                candidate_labels=list(set(true_labels)),
                multi_label=True,
            )
            pred = result["labels"]
            score = max(result["scores"]) if result["scores"] else 0.0

        predictions.append(pred)
        scores_list.append(score)

    from .metrics import compute_classification_metrics, compute_score_statistics

    metrics = compute_classification_metrics(true_labels, predictions)
    score_stats = compute_score_statistics(scores_list)

    return {
        "num_samples": len(texts),
        "predictions": list(zip(predictions, true_labels, strict=True)),
        "metrics": metrics,
        "score_statistics": score_stats,
        "mode": mode,
    }


def benchmark_with_threshold_sweep(
    df: pd.DataFrame,
    classifier: Any,
    label_defs: dict[str, str],
    text_column: str = "body_analysed",
    thresholds: list[float] | None = None,
) -> dict[str, Any]:
    """Benchmark with multiple threshold values.

    Args:
        df: Document DataFrame.
        classifier: Multi-label classifier instance.
        label_defs: Label name to description mapping.
        text_column: Text column name.
        thresholds: Threshold values to test.

    Returns:
        Dict with metrics at each threshold.

    """
    if thresholds is None:
        thresholds = [0.3, 0.5, 0.7, 0.9]

    results = {}

    texts = df[text_column].fillna("").tolist()
    true_labels = df["label"].tolist()

    for threshold in thresholds:
        predictions = []
        for text in texts:
            result = classifier.classify_with_descriptions(
                text,
                label_defs,
                multi_label=True,
            )

            pred_labels = [
                label
                for label, score in zip(
                    result["labels"],
                    result["scores"],
                    strict=True,
                )
                if score >= threshold
            ]

            predictions.append(pred_labels)

        from .metrics import compute_multilabel_metrics

        true_multi = [[label] for label in true_labels]
        pred_multi = [pred or ["none"] for pred in predictions]

        metrics = compute_multilabel_metrics(true_multi, pred_multi)
        results[f"threshold_{threshold}"] = {
            "threshold": threshold,
            "metrics": metrics,
        }

    return results


def benchmark_long_documents(
    df: pd.DataFrame,
    classifier: Any,
    text_column: str = "body_analysed",
    label_defs: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Benchmark handling of long documents with chunking.

    Args:
        df: Document DataFrame.
        classifier: ModernBertClassifier instance.
        text_column: Text column name.
        label_defs: Label definitions (optional).

    Returns:
        Results comparing short vs long document handling.

    """
    texts = df[text_column].fillna("").tolist()
    true_labels = df["label"].tolist()

    short_results = []
    long_results = []

    for i, (text, true_label) in enumerate(zip(texts, true_labels, strict=True)):
        text_len = len(text.split())

        result_fn = long_results.append if text_len > 500 else short_results.append

        try:
            result = classifier.classify_with_descriptions(
                text,
                label_defs or {},
                multi_label=False,
            )

            pred = result["labels"][0]
            score = float(result["scores"][0])

            correct = 1 if pred == true_label else 0

            result_fn(
                {
                    "index": i,
                    "predicted": pred,
                    "true": true_label,
                    "correct": correct,
                    "score": score,
                },
            )
        except Exception as e:
            logger.warning(f"Error classifying document {i}: {e}")

    short_correct = sum(r["correct"] for r in short_results)
    long_correct = sum(r["correct"] for r in long_results)

    return {
        "short_docs": {
            "count": len(short_results),
            "accuracy": short_correct / max(len(short_results), 1),
            "results": short_results[:5],
        },
        "long_docs": {
            "count": len(long_results),
            "accuracy": long_correct / max(len(long_results), 1),
            "results": long_results[:5],
        },
    }
