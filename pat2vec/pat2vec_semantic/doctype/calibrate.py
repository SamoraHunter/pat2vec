"""Score calibration and active learning."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd

if TYPE_CHECKING:
    import pathlib


def isotonic_calibration(scores: np.ndarray, labels: np.ndarray) -> Any:
    """Fit isotonic regression for score calibration.

    Ensures a predicted score of 0.9 corresponds to ~90% precision.
    """
    from sklearn.isotonic import IsotonicRegression

    ir = IsotonicRegression(y_min=0, y_max=1, out_of_bounds="clip")
    ir.fit(scores, labels)
    return ir


def calibrate_scores(
    scores: np.ndarray,
    calibration_model: Any,
) -> np.ndarray:
    """Apply calibration to scores."""
    return calibration_model.predict(scores)


def export_for_labelling(
    df: pd.DataFrame,
    scores_dict: dict[str, np.ndarray],
    n_samples: int = 100,
    strategy: str = "uncertainty",
    query_names: list[str] | None = None,
    output_path: str | pathlib.Path | None = None,
) -> pd.DataFrame:
    """Export documents for manual labeling.

    Args:
        df: Original document DataFrame.
        scores_dict: Dict of {query_name: score_array}.
        n_samples: Number of documents to export.
        strategy: Sampling strategy - "uncertainty", "random", or "stratified".
        query_names: List of query names to consider.
        output_path: Optional path to write CSV.

    Returns:
        DataFrame ready for labeling with uncertainty scores.

    """
    if query_names is None:
        query_names = list(scores_dict.keys())

    scores_df = pd.DataFrame(scores_dict, index=df.index)

    if strategy == "uncertainty":
        avg_scores = scores_df.mean(axis=1)
        abs_deviation = np.abs(avg_scores - 0.5)
        uncertainty_score = 1.0 - abs_deviation
        top_indices = np.argsort(uncertainty_score)[-n_samples:][::-1]
    elif strategy == "stratified":
        import random

        random.seed(42)
        all_indices = df.index.tolist()
        random.shuffle(all_indices)
        top_indices = all_indices[:n_samples]
    else:
        import random

        random.seed(42)
        all_indices = df.index.tolist()
        random.shuffle(all_indices)
        top_indices = all_indices[:n_samples]

    export_df = df.loc[top_indices].copy()

    for query_name in query_names:
        if query_name in scores_dict:
            export_df[f"uncertainty_{query_name}"] = scores_dict[query_name][
                top_indices
            ]

    export_df["label"] = np.nan

    if output_path:
        export_df.to_csv(output_path, index_label="original_index")

    return export_df


def import_labels(df: pd.DataFrame) -> tuple[np.ndarray, list[str]]:
    """Import labels from labeling session.

    Expects a 'label' column with 0/1 or NaN values.
    """
    if "label" not in df.columns:
        msg = "DataFrame must contain 'label' column"
        raise ValueError(msg)

    labels = df["label"].values
    labeled_mask = ~pd.isna(labels)
    return labels, df.index[labeled_mask].tolist()


def fit_calibration_models(
    scores_dict: dict[str, np.ndarray],
    labels: np.ndarray,
) -> tuple[dict[str, Any], float]:
    """Fit calibration models for each query.

    Returns calibration models and overall accuracy.
    """
    calibrated = {}
    correct = 0
    total = len(labels)

    for query_name, scores in scores_dict.items():
        ir = isotonic_calibration(scores, labels)
        calibrated[query_name] = ir

    pred_labels = (labels > 0.5).astype(int)
    correct = int(np.sum(pred_labels == labels))
    accuracy = correct / total if total > 0 else 0.0

    return calibrated, accuracy
