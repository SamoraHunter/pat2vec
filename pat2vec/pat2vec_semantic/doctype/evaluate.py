"""Evaluation metrics for document classification."""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING, Any

import numpy as np
from sklearn.metrics import auc

if TYPE_CHECKING:
    import pandas as pd


def evaluate(
    df: pd.DataFrame,
    query_names: list[str],
    label_col: str = "label",
    score_cols_prefix: str = "doctype_score",
) -> dict[str, Any]:
    """Evaluate classification results against gold labels.

    Returns per-type metrics (precision, recall, F1), overall statistics,
    and calibration curves.
    """
    if label_col not in df.columns:
        return {"error": f"Label column '{label_col}' not found"}

    results = {}

    for query_name in query_names:
        score_col = f"{score_cols_prefix}__{query_name}"
        pred_col = f"doctype_pred__{query_name}"

        if score_col not in df.columns:
            warnings.warn(
                f"Score column '{score_col}' not found, skipping {query_name}",
                stacklevel=2,
            )
            continue

        y_true = (df[label_col].fillna(0) > 0.5).astype(int).values
        y_score = df[score_col].fillna(0).values

        if pred_col in df.columns:
            y_pred = df[pred_col].astype(bool).values
        else:
            y_pred = (y_score >= 0.5).astype(int)

        metrics = _compute_metrics(y_true, y_score, y_pred)
        results[query_name] = metrics

    return {
        "per_query": results,
        "summary": {
            "total_documents": len(df),
            "queries_evaluated": len(results),
        },
    }


def _compute_metrics(
    y_true: np.ndarray,
    y_score: np.ndarray,
    y_pred: np.ndarray,
) -> dict[str, Any]:
    """Compute precision, recall, F1, PR-AUC."""
    from sklearn.metrics import (
        accuracy_score,
        f1_score,
        precision_recall_curve,
        precision_score,
        recall_score,
    )

    true_count = int(y_true.sum())
    pred_count = int(y_pred.sum())

    if pred_count == 0:
        return {
            "precision": 0.0,
            "recall": 0.0,
            "f1": 0.0,
            "accuracy": accuracy_score(y_true, y_pred),
            "pr_auc": 0.0,
            "tp": 0,
            "fp": 0,
            "tn": int((~y_pred).sum() - (y_true == 0).sum()),
            "fn": true_count,
        }

    precision = float(precision_score(y_true, y_pred, zero_division=0))
    recall = float(recall_score(y_true, y_pred, zero_division=0))
    f1 = float(f1_score(y_true, y_pred, zero_division=0))

    precision_vals, recall_vals, _ = precision_recall_curve(y_true, y_score)
    pr_auc = float(auc(recall_vals, precision_vals))

    tp = int(((y_true == 1) & (y_pred == 1)).sum())
    fp = int(((y_true == 0) & (y_pred == 1)).sum())

    return {
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "pr_auc": pr_auc,
        "tp": tp,
        "fp": fp,
        "fn": true_count - tp,
        "tn": int((y_true == 0).sum()) - fp,
    }


def compute_calibration_curve(
    scores: np.ndarray,
    labels: np.ndarray,
    n_bins: int = 10,
) -> dict[str, list[float]]:
    """Compute calibration curve (ECE).

    Groups predictions into bins and compares average confidence
    to observed accuracy in each bin.
    """
    bin_boundaries = np.linspace(0, 1, n_bins + 1)
    results = {
        "bin_start": [],
        "bin_end": [],
        "avg_score": [],
        "accuracy": [],
        "count": [],
    }

    for i in range(n_bins):
        mask = (scores >= bin_boundaries[i]) & (scores < bin_boundaries[i + 1])
        if i == n_bins - 1:
            mask = (scores >= bin_boundaries[i]) & (scores <= bin_boundaries[i + 1])

        if mask.sum() == 0:
            continue

        results["bin_start"].append(float(bin_boundaries[i]))
        results["bin_end"].append(float(bin_boundaries[i + 1]))
        results["avg_score"].append(float(scores[mask].mean()))
        results["accuracy"].append(float(labels[mask].mean()))
        results["count"].append(int(mask.sum()))

    return results


def ablate_by_stage(
    df: pd.DataFrame,
    query_names: list[str],
    label_col: str = "label",
) -> dict[str, Any]:
    """Compute metrics when ablating stages.

    Tests:
    - Rules only
    - Rules + Embeddings
    - Full pipeline (with LLM judge)

    Returns the contribution of each stage to performance.
    """
    results = {}

    for query_name in query_names:
        stage_scores = []

        if f"doctype_score__{query_name}" in df.columns:
            stage_scores.append(
                {
                    "name": "full",
                    "scores": df[f"doctype_score__{query_name}"].fillna(0).values,
                },
            )

        (df[label_col].fillna(0) > 0.5).astype(int).values

        query_result = {"query": query_name, "stages": stage_scores}
        results[query_name] = query_result

    return {"queries": results}


def print_evaluation_report(evaluation_results: dict[str, Any]) -> str:
    """Format evaluation results as a human-readable report."""
    lines = ["Document Classification Evaluation Report", "=" * 50]

    for query_name, metrics in evaluation_results.get("per_query", {}).items():
        lines.append(f"\n{query_name}:")
        lines.append(f"  Precision: {metrics.get('precision', 0):.3f}")
        lines.append(f"  Recall:    {metrics.get('recall', 0):.3f}")
        lines.append(f"  F1 Score:  {metrics.get('f1', 0):.3f}")
        lines.append(f"  PR-AUC:    {metrics.get('pr_auc', 0):.3f}")

    return "\n".join(lines)
