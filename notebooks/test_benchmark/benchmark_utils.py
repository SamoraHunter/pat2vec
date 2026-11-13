"""Utility functions for document classification benchmarking.

Provides standardized train/test splitting, clustering metrics, and evaluation utilities.
"""

import random

import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split

try:
    from sklearn.utils.linear_assignment_ import linear_assignment
except ImportError:
    # For newer scikit-learn versions (>=1.5)
    from scipy.optimize import linear_sum_assignment as linear_assignment


def set_seeds(seed: int = 42) -> None:
    """Set random seeds for reproducibility.

    Args:
        seed: Random seed value (default 42)

    """
    random.seed(seed)
    np.random.seed(seed)


def train_test_split_stratified(
    df: pd.DataFrame,
    label_column: str = "ground_truth_label",
    test_size: float = 0.2,
    random_state: int = 42,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Stratified train/test split to prevent data leakage.

    Args:
        df: Input DataFrame
        label_column: Column containing class labels
        test_size: Proportion of test set (default 0.2)
        random_state: Random seed for reproducibility

    Returns:
        Tuple of (train_df, test_df) DataFrames

    """
    train_df, test_df = train_test_split(
        df,
        test_size=test_size,
        random_state=random_state,
        stratify=df[label_column],
    )
    return train_df.reset_index(drop=True), test_df.reset_index(drop=True)


def calculate_purity(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Calculate clustering purity.

    Purity measures how well clusters correspond to actual document categories
    by finding the best one-to-one mapping between cluster labels and true classes.

    Args:
        y_true: True class labels (integers)
        y_pred: Cluster assignments (integers)

    Returns:
        Clustering purity score (0-1)

    """
    unique_clusters = np.unique(y_pred)
    total_purity = 0

    for cluster in unique_clusters:
        cluster_mask = y_pred == cluster
        if np.sum(cluster_mask) > 0:
            cluster_labels = y_true[cluster_mask]
            label_counts = np.bincount(cluster_labels)
            majority_count = np.max(label_counts)
            total_purity += majority_count

    return total_purity / len(y_true)


def calculate_optimal_matching_accuracy(
    y_true: np.ndarray,
    y_pred: np.ndarray,
) -> tuple[float, dict]:
    """Calculate accuracy with optimal cluster-to-class matching using Hungarian algorithm.

    This finds the global optimum for assigning clusters to classes,
    unlike greedy per-cluster majority voting.

    Args:
        y_true: True class labels (integers)
        y_pred: Cluster assignments (integers)

    Returns:
        Tuple of (accuracy, cluster_to_class_mapping)

    """
    unique_clusters = np.unique(y_pred)
    unique_classes = np.unique(y_true)

    n_clusters = len(unique_clusters)
    n_classes = len(unique_classes)
    n = max(n_clusters, n_classes)

    cost_matrix = np.zeros((n, n))

    for i, cluster in enumerate(unique_clusters):
        for j, cls in enumerate(unique_classes):
            mask = (y_pred == cluster) & (y_true == cls)
            cost_matrix[i, j] = -np.sum(mask)

    assignment = linear_assignment(cost_matrix)

    # Handle both scipy (2024) and old sklearn return formats
    if isinstance(assignment, tuple):
        assignment = np.column_stack(assignment)

    total_correct = 0
    cluster_to_class = {}

    for cluster_idx, class_idx in assignment:
        if cluster_idx < n_clusters and class_idx < n_classes:
            cluster = unique_clusters[cluster_idx]
            cls = unique_classes[class_idx]
            cluster_to_class[cluster] = cls
            mask = (y_pred == cluster) & (y_true == cls)
            total_correct += np.sum(mask)

    accuracy = total_correct / len(y_true)

    return accuracy, cluster_to_class


def calculate_confidence_intervals(
    data: np.ndarray,
    nboot: int = 1000,
    confidence: float = 0.95,
    seed: int = 42,
) -> tuple[float, float, float]:
    """Calculate bootstrap confidence intervals for metrics.

    Args:
        data: Array of metric values from samples
        nboot: Number of bootstrap iterations (default 1000)
        confidence: Confidence level (default 0.95 for 95% CI)
        seed: Random seed for reproducibility

    Returns:
        Tuple of (mean, lower_bound, upper_bound)

    """
    if len(data) < 2:
        return np.nan, np.nan, np.nan

    np.random.seed(seed)
    boot_means = []
    for _ in range(nboot):
        sample = np.random.choice(data, size=len(data), replace=True)
        boot_means.append(np.mean(sample))

    boot_means = np.sort(boot_means)
    lower_idx = int((1 - confidence) / 2 * nboot)
    upper_idx = int((1 + confidence) / 2 * nboot)

    return np.mean(data), boot_means[lower_idx], boot_means[upper_idx]


def calculate_tfidf_kmeans_metrics(
    train_df: pd.DataFrame,
    test_df: pd.DataFrame,
    n_clusters: int | None = None,
    random_state: int = 42,
) -> dict:
    """Calculate TF-IDF + K-means clustering metrics as baseline.

    This is an UNSUPERVISED baseline - uses NO ground truth labels for training.
    Labels are only used afterward to evaluate cluster quality.

    Args:
        train_df: Training DataFrame
        test_df: Test DataFrame (held-out for evaluation)
        n_clusters: Number of clusters (default: number of unique classes)
        random_state: Random seed

    Returns:
        Dictionary with clustering metrics

    """
    if n_clusters is None:
        n_clusters = len(train_df["ground_truth_label"].unique())

    from sklearn.cluster import KMeans
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.metrics import (
        calinski_harabasz_score,
        davies_bouldin_score,
        silhouette_score,
    )

    vectorizer = TfidfVectorizer(max_features=500, stop_words="english")
    tfidf_matrix_train = vectorizer.fit_transform(train_df["body_analysed"].fillna(""))
    tfidf_matrix_test = vectorizer.transform(test_df["body_analysed"].fillna(""))

    kmeans = KMeans(
        n_clusters=n_clusters,
        random_state=random_state,
        n_init=10,
    )
    train_cluster_labels = kmeans.fit_predict(tfidf_matrix_train)
    test_cluster_labels = kmeans.predict(tfidf_matrix_test)

    metrics = {}

    if len(np.unique(test_cluster_labels)) > 1 and len(tfidf_matrix_test) > 1:
        metrics["silhouette_score"] = silhouette_score(
            tfidf_matrix_test,
            test_cluster_labels,
        )
        metrics["davies_bouldin_index"] = davies_bouldin_score(
            tfidf_matrix_test.toarray(),
            test_cluster_labels,
        )
        metrics["calinski_harabasz_index"] = calinski_harabasz_score(
            tfidf_matrix_test.toarray(),
            test_cluster_labels,
        )
    else:
        metrics["silhouette_score"] = np.nan
        metrics["davies_bouldin_index"] = np.nan
        metrics["calinski_harabasz_index"] = np.nan

    label_to_int = {
        label: i for i, label in enumerate(train_df["ground_truth_label"].unique())
    }
    y_true_train_int = train_df["ground_truth_label"].map(label_to_int).values
    purity_train = calculate_purity(y_true_train_int, train_cluster_labels)
    metrics["purity_train"] = purity_train

    metrics["vectorizer"] = vectorizer
    metrics["kmeans_model"] = kmeans

    return metrics


def calculate_tfidf_logistic_regression(
    train_df: pd.DataFrame,
    test_df: pd.DataFrame,
    random_state: int = 42,
) -> dict:
    """Calculate TF-IDF + Logistic Regression supervised baseline.

    This is a SUPERVISED baseline - uses ground truth labels for training.
    Provides an upper bound on performance for comparison with unsupervised methods.

    Args:
        train_df: Training DataFrame
        test_df: Test DataFrame
        random_state: Random seed

    Returns:
        Dictionary with classification metrics

    """
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import (
        accuracy_score,
        f1_score,
        precision_score,
        recall_score,
    )

    vectorizer = TfidfVectorizer(max_features=500, stop_words="english")
    X_train = vectorizer.fit_transform(train_df["body_analysed"].fillna(""))
    X_test = vectorizer.transform(test_df["body_analysed"].fillna(""))

    label_to_int = {
        label: i
        for i, label in enumerate(
            sorted(train_df["ground_truth_label"].unique()),
        )
    }
    y_train = train_df["ground_truth_label"].map(label_to_int).values
    y_test = test_df["ground_truth_label"].map(label_to_int).values

    clf = LogisticRegression(
        random_state=random_state,
        max_iter=1000,
        n_jobs=-1,
        class_weight="balanced",
    )
    clf.fit(X_train, y_train)

    y_pred = clf.predict(X_test)

    return {
        "accuracy": accuracy_score(y_test, y_pred) * 100,
        "precision": precision_score(
            y_test,
            y_pred,
            average="weighted",
            zero_division=0,
        )
        * 100,
        "recall": recall_score(
            y_test,
            y_pred,
            average="weighted",
            zero_division=0,
        )
        * 100,
        "f1_score": f1_score(
            y_test,
            y_pred,
            average="weighted",
            zero_division=0,
        )
        * 100,
        "vectorizer": vectorizer,
        "classifier": clf,
        "y_test": y_test,
        "y_pred": y_pred,
    }
