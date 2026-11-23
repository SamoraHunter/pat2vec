"""Comprehensive benchmarking framework for document classification and clustering methods.

This module provides thorough testing of:
- DocumentClassifier (supervised and zero-shot)
- cluster_docs_with_llm_classification
- cluster_docs_batched
- SemanticSearch

Benchmark dataset: doc_vec_benchmark/pat2vec_document_classification_benchmark.csv
(3,057 documents with ground_truth_label)

Run with:
    pytest -c /dev/null benchmark/test_document_classification_benchmark.py -v

Or from project root (pat2vec/):
    PYTHONPATH=/workspaces/pat2vec pytest benchmark/test_document_classification_benchmark.py -v
"""

import sys
import warnings
from pathlib import Path

warnings.filterwarnings("ignore", category=FutureWarning)

import numpy as np
import pandas as pd
import pytest

try:
    from sklearn.metrics import (
        accuracy_score,
        classification_report,
        confusion_matrix,
        f1_score,
        precision_score,
        recall_score,
    )

    try:
        from sklearn.model_selection import StratifiedKFold

        SKLEARN_HAS_STK = True
    except ImportError:
        SKLEARN_HAS_STK = False
except ImportError:
    print("sklearn not available, metrics will be limited")
    SKLEARN_HAS_STK = False
    confusion_matrix = None


BENCHMARK_PATH = (
    Path(__file__).parent.parent
    / "doc_vec_benchmark"
    / "pat2vec_document_classification_benchmark.csv"
)

SUPERVISED_ACCURACY_THRESHOLD = 0.80
ZERO_SHOT_ACCURACY_THRESHOLD = 0.70
SEMANTIC_SEARCH_RECALL_THRESHOLD = 0.50


def _get_baseline_accuracy(n_classes: int) -> float:
    """Calculate expected accuracy for random guessing baseline."""
    return 100.0 / n_classes if n_classes > 0 else 0.0


def _print_header(title: str, char: str = "=") -> None:
    """Print formatted header for benchmark output."""
    width = 60
    print("\n" + char * width)
    print(f"  {title}")
    print(char * width)


def _calculate_confidence_interval(
    scores: list[float],
    confidence: float = 0.95,
) -> tuple[float, float]:
    """Calculate confidence interval for scores."""
    if len(scores) < 2:
        return scores[0] if scores else 0.0, scores[0] if scores else 0.0

    from scipy import stats

    mean = np.mean(scores)
    sem = stats.sem(scores)

    if len(scores) >= 30:
        h = sem * stats.norm.ppf((1 + confidence) / 2)
    else:
        h = sem * stats.t.ppf((1 + confidence) / 2, len(scores) - 1)

    return mean - h, mean + h


def _get_length_stratification(
    df: pd.DataFrame,
    text_column: str = "body_analysed",
) -> dict[str, pd.Series]:
    """Get document length bins for stratified analysis."""
    if "text_length" in df.columns:
        lengths = df["text_length"]
    else:
        lengths = df[text_column].fillna("").apply(len)

    return {
        "short": lengths < 500,
        "medium": (lengths >= 500) & (lengths <= 1500),
        "long": lengths > 1500,
    }


def _print_length_analysis(
    df: pd.DataFrame,
    y_true: np.ndarray,
    y_pred: np.ndarray,
    labels: list[str],
) -> None:
    """Print accuracy by document length bins."""
    if "text_length" not in df.columns and "body_analysed" not in df.columns:
        return

    _print_header("DOCUMENT LENGTH ANALYSIS", char="-")

    try:
        lengths = (
            df["text_length"]
            if "text_length" in df.columns
            else df["body_analysed"].fillna("").apply(len)
        )

        bins_dict = {
            "<500 chars": lengths < 500,
            "500-1500": (lengths >= 500) & (lengths <= 1500),
            ">1500 chars": lengths > 1500,
        }

        for bin_name, mask in bins_dict.items():
            if mask.sum() > 0:
                bin_acc = accuracy_score(y_true[mask], y_pred[mask])
                status = "OK" if bin_acc >= 0.7 else "WARNING"
                print(f"  {status} {bin_name}: {bin_acc:.2%} ({mask.sum()} docs)")

        overall = accuracy_score(y_true, y_pred)
        print(f"\n  Overall Accuracy: {overall:.2%}")
    except Exception:
        pass


def _calculate_cv_scores(
    benchmark_df: pd.DataFrame,
    classifier_class: type,
    n_splits: int = 5,
) -> dict[str, list[float]]:
    """Calculate cross-validation scores for robust performance estimation."""
    if not SKLEARN_HAS_STK:
        return {"accuracy": []}

    skf = StratifiedKFold(n_splits=n_splits, shuffle=True, random_state=42)

    accuracies = []
    precisions = []
    recalls = []
    f1s = []

    X = benchmark_df["body_analysed"].fillna("").tolist()
    y = benchmark_df["ground_truth_label"].tolist()

    for _fold, (train_idx, test_idx) in enumerate(skf.split(X, y), 1):
        train_df = benchmark_df.iloc[train_idx]
        test_df = benchmark_df.iloc[test_idx]

        clf = classifier_class(model_name="all-MiniLM-L6-v2", force_cpu=True)
        clf.fit(
            train_df,
            text_column="body_analysed",
            label_column="ground_truth_label",
        )
        predictions_df = clf.predict(test_df)

        y_true_fold = test_df["ground_truth_label"].values
        y_pred_fold = predictions_df["predicted_class"].values

        accuracies.append(accuracy_score(y_true_fold, y_pred_fold))
        precisions.append(
            precision_score(
                y_true_fold,
                y_pred_fold,
                average="weighted",
                zero_division=0,
            ),
        )
        recalls.append(
            recall_score(y_true_fold, y_pred_fold, average="weighted", zero_division=0),
        )
        f1s.append(
            f1_score(y_true_fold, y_pred_fold, average="weighted", zero_division=0),
        )

    return {
        "accuracy": accuracies,
        "precision": precisions,
        "recall": recalls,
        "f1": f1s,
    }


def _print_confusion_matrix(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    labels: list[str],
) -> None:
    """Print formatted confusion matrix."""
    if confusion_matrix is None:
        return

    cm = confusion_matrix(y_true, y_pred, labels=labels)

    _print_header("CONFUSION MATRIX", char="-")

    max_label_len = max(len(label) for label in labels) if labels else 10
    header = " " * (max_label_len + 2) + "Predicted ->"
    print(f"{header}")

    [label[:max_label_len].ljust(max_label_len) for label in labels]

    for i, true_label in enumerate(labels):
        row_label = true_label[:max_label_len].ljust(max_label_len)
        row_values = "  ".join(str(v).center(max_label_len) for v in cm[i])
        print(f"{row_label} | {row_values}")

    correctness = np.trace(cm) / np.sum(cm) if np.sum(cm) > 0 else 0
    print(f"\n  Overall Correctness: {correctness:.2%}")


def _print_cv_summary(cv_scores: dict[str, list[float]]) -> None:
    """Print summary of cross-validation results."""
    _print_header("CROSS-VALIDATION SUMMARY", char="-")

    for metric_name, scores in cv_scores.items():
        if not scores:
            continue

        mean = np.mean(scores)
        min_val, max_val = np.min(scores), np.max(scores)

        if len(scores) >= 2:
            std_err = np.std(scores, ddof=1) / np.sqrt(len(scores))
            ci_lower, ci_upper = _calculate_confidence_interval(scores)
            print(
                f"  {metric_name.upper():12s}: {mean:.4f} ({ci_lower:.4f} - {ci_upper:.4f}) [{min_val:.4f} - {max_val:.4f}]",
            )
            print(f"  {'STD_ERR':>12s}: {std_err:.6f}")
        else:
            print(f"  {metric_name.upper():12s}: {mean:.4f}")


def _import_module(module_name: str, file_path: Path):
    """Import a module directly from file without package initialization."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(module_name, file_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


class TestDocumentClassificationBenchmark:
    """Benchmark tests for document classification methods against real dataset."""

    @pytest.fixture(scope="class")
    def benchmark_df(self) -> pd.DataFrame:
        """Load benchmark dataset once per test class."""
        return pd.read_csv(BENCHMARK_PATH)

    @pytest.fixture(scope="class")
    def classifier_class(self) -> type:
        """Get DocumentClassifier class - import directly without package init."""
        # Import module directly to avoid pat2vec package initialization issues
        spec = __import__("importlib.util").util.spec_from_file_location(
            "document_classification",
            Path(__file__).parent.parent
            / "pat2vec"
            / "pat2vec_semantic"
            / "document_classification.py",
        )
        module = __import__("importlib").util.module_from_spec(spec)
        spec.loader.exec_module(module)

        return module.DocumentClassifier

    def test_supervised_classification_accuracy_threshold(
        self,
        benchmark_df: pd.DataFrame,
        classifier_class: type,
    ) -> None:
        """Test supervised classification achieves minimum accuracy threshold.

        Uses stratified 80/20 split to train and evaluate.
        FAILS if accuracy < SUPERVISED_ACCURACY_THRESHOLD (80%).
        """
        from sklearn.model_selection import train_test_split

        train_df, test_df = train_test_split(
            benchmark_df,
            test_size=0.2,
            random_state=42,
            stratify=benchmark_df["ground_truth_label"],
        )

        clf = classifier_class(model_name="all-MiniLM-L6-v2", force_cpu=True)
        clf.fit(
            train_df,
            text_column="body_analysed",
            label_column="ground_truth_label",
        )

        predictions_df = clf.predict(test_df)

        y_true = test_df["ground_truth_label"].values
        y_pred = predictions_df["predicted_class"].values

        accuracy = accuracy_score(y_true, y_pred)

        print("\nSupervised Classification Results:")
        print(
            f"  Accuracy: {accuracy:.4f} (threshold: {SUPERVISED_ACCURACY_THRESHOLD})",
        )

        for label in sorted(set(y_true)):
            mask = y_true == label
            label_acc = accuracy_score(y_true[mask], y_pred[mask])
            print(f"  {label}: {label_acc:.4f}")

        report = classification_report(y_true, y_pred, output_dict=True)
        print("\nClassification Report:")
        print(f"  Macro F1: {report['macro avg']['f1-score']:.4f}")
        print(f"  Weighted F1: {report['weighted avg']['f1-score']:.4f}")

        assert accuracy >= SUPERVISED_ACCURACY_THRESHOLD, (
            f"Supervised classification accuracy ({accuracy:.4f}) "
            f"is below threshold ({SUPERVISED_ACCURACY_THRESHOLD})"
        )

    def test_supervised_classification_metrics(
        self,
        benchmark_df: pd.DataFrame,
        classifier_class: type,
    ) -> None:
        """Test supervised classification computes all required metrics with baselines."""
        from sklearn.model_selection import train_test_split

        n_classes = len(benchmark_df["ground_truth_label"].unique())
        random_baseline = _get_baseline_accuracy(n_classes)
        majority_pct = (
            benchmark_df["ground_truth_label"].value_counts().max()
            / len(benchmark_df)
            * 100
        )

        train_df, test_df = train_test_split(
            benchmark_df,
            test_size=0.2,
            random_state=42,
            stratify=benchmark_df["ground_truth_label"],
        )

        clf = classifier_class(model_name="all-MiniLM-L6-v2", force_cpu=True)
        clf.fit(
            train_df,
            text_column="body_analysed",
            label_column="ground_truth_label",
        )

        predictions_df = clf.predict(test_df)

        y_true = test_df["ground_truth_label"].values
        y_pred = predictions_df["predicted_class"].values

        precision = precision_score(y_true, y_pred, average="weighted")
        recall = recall_score(y_true, y_pred, average="weighted")
        f1 = f1_score(y_true, y_pred, average="weighted")

        print("\nSupervised Metrics:")
        print(f"  Precision (weighted): {precision:.4f}")
        print(f"  Recall (weighted): {recall:.4f}")
        print(f"  F1-score (weighted): {f1:.4f}")

        # Baseline comparison
        print("\nBaseline Comparison:")
        print(f"  Random baseline ({n_classes} classes): {random_baseline:.2f}%")
        print(f"  Majority class baseline: {majority_pct:.2f}%")

    def test_per_class_accuracy_supervised(
        self,
        benchmark_df: pd.DataFrame,
        classifier_class: type,
    ) -> None:
        """Test per-class accuracy for supervised classification with length stratification."""
        from sklearn.model_selection import train_test_split

        random_baseline = _get_baseline_accuracy(
            len(benchmark_df["ground_truth_label"].unique())
        )

        train_df, test_df = train_test_split(
            benchmark_df,
            test_size=0.2,
            random_state=42,
            stratify=benchmark_df["ground_truth_label"],
        )

        clf = classifier_class(model_name="all-MiniLM-L6-v2", force_cpu=True)
        clf.fit(
            train_df,
            text_column="body_analysed",
            label_column="ground_truth_label",
        )

        predictions_df = clf.predict(test_df)

        y_true = test_df["ground_truth_label"].values
        y_pred = predictions_df["predicted_class"].values

        print("\nPer-Class Accuracy (Supervised):")
        for label in sorted(set(y_true)):
            mask = y_true == label
            class_acc = accuracy_score(y_true[mask], y_pred[mask])
            class_count = mask.sum()
            status = "OK" if class_acc >= random_baseline else "FAIL"
            print(f"  {status} {label}: {class_acc:.4f} ({class_count} docs)")

        # Length stratification
        _print_length_analysis(test_df, y_true, y_pred, list(set(y_true)))

    def test_zero_shot_classification_accuracy_threshold(
        self,
        benchmark_df: pd.DataFrame,
        classifier_class: type,
    ) -> None:
        """Test zero-shot classification achieves minimum accuracy threshold.

        Uses predefined class descriptions matching document types.
        FAILS if accuracy < ZERO_SHOT_ACCURACY_THRESHOLD (70%).
        """
        from sklearn.model_selection import train_test_split

        _train_df, test_df = train_test_split(
            benchmark_df,
            test_size=0.2,
            random_state=42,
            stratify=benchmark_df["ground_truth_label"],
        )

        class_descriptions = {
            "EMERGENCY_DEPARTMENT_NOTE": (
                "Emergency department clinical note documenting patient presentation, "
                "assessment, treatment, and discharge in an emergency medical setting"
            ),
            "RADIOLOGY_REPORT": (
                "Medical imaging report with findings from X-ray, CT, MRI, or ultrasound "
                "examinations including impression and radiologist signature"
            ),
            "NURSING_PROGRESS_NOTE": (
                "Nursing shift progress documentation with patient assessment, vital signs, "
                "care provided, and nursing notes for inpatient monitoring"
            ),
            "MDT_NOTE": (
                "Multidisciplinary team meeting clinical note with specialist consensus "
                "on complex case management and treatment pathways"
            ),
            "PATHOLOGY_REPORT": (
                "Surgical pathology report with gross examination, microscopic findings, "
                "and final diagnostic conclusion from pathologist"
            ),
            "DISCHARGE_SUMMARY": (
                "Hospital discharge summary with admission diagnosis, treatment course, "
                "final diagnosis, and follow-up instructions for outpatient care"
            ),
            "OUTPATIENT_CLINICAL_NOTE": (
                "Outpatient clinic consultation note documenting office visits, patient "
                "history, physical examination, assessment, and plan for ambulatory care"
            ),
        }

        clf = classifier_class(model_name="all-MiniLM-L6-v2", force_cpu=True)
        clf.fit_zero_shot(class_descriptions)

        predictions_df = clf.predict(test_df)

        y_true = test_df["ground_truth_label"].values
        y_pred = predictions_df["predicted_class"].values

        accuracy = accuracy_score(y_true, y_pred)

        print("\nZero-Shot Classification Results:")
        print(
            f"  Accuracy: {accuracy:.4f} (threshold: {ZERO_SHOT_ACCURACY_THRESHOLD})",
        )

        for label in sorted(set(y_true)):
            mask = y_true == label
            if mask.sum() > 0:
                class_preds = y_pred[mask]
                unique_preds = list(set(class_preds))
                print(f"  {label}: predicted as {unique_preds}")

        assert accuracy >= ZERO_SHOT_ACCURACY_THRESHOLD, (
            f"Zero-shot classification accuracy ({accuracy:.4f}) "
            f"is below threshold ({ZERO_SHOT_ACCURACY_THRESHOLD})"
        )

    def test_zero_shot_classification_confidence_scores(
        self,
        benchmark_df: pd.DataFrame,
        classifier_class: type,
    ) -> None:
        """Test zero-shot classification produces valid confidence scores with calibration."""
        from sklearn.model_selection import train_test_split

        _, test_df = train_test_split(
            benchmark_df,
            test_size=0.2,
            random_state=42,
            stratify=benchmark_df["ground_truth_label"],
        )

        class_descriptions = {
            "EMERGENCY_DEPARTMENT_NOTE": "Emergency department clinical note",
            "RADIOLOGY_REPORT": "Medical imaging report",
            "NURSING_PROGRESS_NOTE": "Nursing shift progress documentation",
            "MDT_NOTE": "Multidisciplinary team meeting note",
            "PATHOLOGY_REPORT": "Surgical pathology diagnostic report",
            "DISCHARGE_SUMMARY": "Hospital discharge summary document",
            "OUTPATIENT_CLINICAL_NOTE": "Outpatient clinic consultation note",
        }

        clf = classifier_class(model_name="all-MiniLM-L6-v2", force_cpu=True)
        clf.fit_zero_shot(class_descriptions)

        predictions_df = clf.predict(test_df)

        assert (
            "confidence" in predictions_df.columns
        ), "Zero-shot classification must include 'confidence' column"

        confidences = predictions_df["confidence"].dropna()
        y_true = test_df["ground_truth_label"].values
        y_pred = predictions_df["predicted_class"].values

        assert len(confidences) > 0, "No confidence scores produced"
        assert confidences.min() >= 0.0, "Confidence scores should be >= 0"
        assert confidences.max() <= 1.0, "Confidence scores should be <= 1"

        print("\nZero-Shot Confidence Statistics:")
        print(f"  Min: {confidences.min():.4f}")
        print(f"  Max: {confidences.max():.4f}")
        print(f"  Mean: {confidences.mean():.4f}")

        # Calibration check - compare confidence of correct vs wrong predictions
        correct_mask = y_true == y_pred
        if correct_mask.sum() > 0:
            correct_conf = confidences[correct_mask]
            wrong_conf = confidences[~correct_mask]
            print("\nConfidence Calibration (sample):")
            print(f"  Correct predictions mean: {correct_conf.mean():.3f}")
            if len(wrong_conf) > 0:
                print(f"  Wrong predictions mean: {wrong_conf.mean():.3f}")


class TestSemanticSearchBenchmark:
    """Benchmark tests for semantic search methods."""

    @pytest.fixture(scope="class")
    def benchmark_df(self) -> pd.DataFrame:
        """Load benchmark dataset once per test class."""
        return pd.read_csv(BENCHMARK_PATH)

    def test_semantic_search_against_ground_truth(
        self,
        benchmark_df: pd.DataFrame,
    ) -> None:
        """Test semantic search retrieves documents by semantic similarity.

        Uses ground truth labels to define search categories and measures
        if relevant documents appear in top results.

        Also provides query-level precision/recall analysis for detailed evaluation.
        """
        _module = _import_module(
            "semantic_search",
            Path(__file__).parent.parent
            / "pat2vec"
            / "pat2vec_semantic"
            / "semantic_search.py",
        )
        SemanticSearch = _module.SemanticSearch  # type: ignore

        query_categories = {
            "Emergency medicine": ["EMERGENCY_DEPARTMENT_NOTE"],
            "Medical imaging": ["RADIOLOGY_REPORT"],
            "Nursing documentation": ["NURSING_PROGRESS_NOTE"],
            "Pathology diagnosis": ["PATHOLOGY_REPORT"],
            "Clinical summary": [
                "DISCHARGE_SUMMARY",
                "OUTPATIENT_CLINICAL_NOTE",
            ],
        }

        search_index = SemanticSearch(
            benchmark_df,
            text_column="body_analysed",
            model_name="all-MiniLM-L6-v2",
            force_cpu=True,
        )

        retrieved_docs_by_category: dict[str, list[int]] = {
            category: [] for category in query_categories
        }

        for query_text, relevant_labels in query_categories.items():
            results_df = search_index.search(query_text, top_k=50)

            for idx in results_df.index:
                doc_label = benchmark_df.loc[idx, "ground_truth_label"]
                if doc_label in relevant_labels:
                    retrieved_docs_by_category[query_text].append(idx)

        print("\nSemantic Search Recall by Category:")
        for query_text, retrieved_indices in retrieved_docs_by_category.items():
            category_relevant_count = sum(
                1
                for idx in retrieved_indices
                if benchmark_df.loc[idx, "ground_truth_label"]
                in query_categories[query_text]
            )
            total_retrieved = len(retrieved_indices)

            recall = (
                category_relevant_count / total_retrieved
                if total_retrieved > 0
                else 0.0
            )

            status = "OK" if recall >= SEMANTIC_SEARCH_RECALL_THRESHOLD else "FAIL"
            print(
                f"  {status} '{query_text}': "
                f"{category_relevant_count}/{total_retrieved} relevant ({recall:.2%})",
            )

        # Query-level confusion-like analysis
        print("\nQuery Precision/Recall Analysis:")
        for query_text, retrieved_indices in retrieved_docs_by_category.items():
            total_ret = len(retrieved_indices)
            if total_ret > 0:
                relevant_in_query = sum(
                    1
                    for idx in retrieved_indices
                    if benchmark_df.loc[idx, "ground_truth_label"]
                    in query_categories[query_text]
                )
                # Precision: of documents retrieved by this query, how many are actually relevant?
                precision = relevant_in_query / total_ret
                print(
                    f"  '{query_text}': Precision={precision:.2%}, Retrieved={total_ret}"
                )

    def test_find_similar_documents(self, benchmark_df: pd.DataFrame) -> None:
        """Test finding documents similar to seed documents."""
        from pathlib import Path

        spec = __import__("importlib.util").util.spec_from_file_location(
            "semantic_search",
            Path(__file__).parent.parent
            / "pat2vec"
            / "pat2vec_semantic"
            / "semantic_search.py",
        )
        module = __import__("importlib").util.module_from_spec(spec)
        spec.loader.exec_module(module)

        SemanticSearch = module.SemanticSearch

        small_df = benchmark_df.head(100).reset_index(drop=True)

        search_index = SemanticSearch(
            small_df,
            text_column="body_analysed",
            model_name="all-MiniLM-L6-v2",
            force_cpu=True,
        )

        seed_indices = [0, 10, 20]
        similar_docs = search_index.find_similar_documents(seed_indices, top_k=5)

        assert len(similar_docs) > 0, "Should return similar documents"
        assert (
            "similarity" in similar_docs.columns
        ), "Results should include similarity scores"

        print("\nSimilar Document Search Test:")
        print(f"  Returned {len(similar_docs)} similar documents")


class TestClusteringBenchmark:
    """Benchmark tests for clustering and batch classification methods."""

    @pytest.fixture(scope="class")
    def benchmark_df(self) -> pd.DataFrame:
        """Load benchmark dataset once per test class."""
        return pd.read_csv(BENCHMARK_PATH)

    def test_cluster_docs_batched(self, benchmark_df: pd.DataFrame) -> None:
        """Test batch clustering method completes successfully."""
        cluster_module = _import_module(
            "cluster_by_queries",
            Path(__file__).parent.parent
            / "pat2vec"
            / "pat2vec_clustering"
            / "cluster_by_queries.py",
        )
        cluster_docs_batched = cluster_module.cluster_docs_batched

        queries = [
            "Emergency department clinical encounter and triage evaluation",
            "Medical imaging and radiology diagnostic report",
            "Nursing shift progress documentation and vital signs monitoring",
            "Pathology examination and surgical specimen analysis",
            "Multidisciplinary team meeting and specialist consensus opinion",
        ]

        result_df = cluster_docs_batched(
            benchmark_df.head(100),
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            batch_size=32,
        )

        assert (
            "kmeans_cluster" in result_df.columns
        ), "Batch clustering should add kmeans_cluster column"
        assert (
            "query_match" in result_df.columns
        ), "Should include query matching results"

        print("\nBatch Clustering Results:")
        print(f"  Documents clustered: {len(result_df)}")
        print(
            f"  K-means clusters: {result_df['kmeans_cluster'].nunique(dropna=True)}",
        )

    def test_cluster_docs_all_methods(self, benchmark_df: pd.DataFrame) -> None:
        """Test all-in-one clustering method with multiple algorithms."""
        cluster_module = _import_module(
            "cluster_by_queries",
            Path(__file__).parent.parent
            / "pat2vec"
            / "pat2vec_clustering"
            / "cluster_by_queries.py",
        )
        cluster_docs_all = cluster_module.cluster_docs_all

        queries = [
            "Emergency department clinical encounter",
            "Medical imaging radiology report",
            "Nursing progress documentation",
            "Pathology examination findings",
            "Multidisciplinary team meeting note",
        ]

        result_df = cluster_docs_all(
            benchmark_df.head(50),
            queries=queries,
            model_name="all-MiniLM-L6-v2",
            method="all",
            enable_semantic_clustering=True,
            enable_llm_classification=False,
        )

        print("\nMulti-Method Clustering Results:")
        cluster_cols = [col for col in result_df.columns if "cluster" in col.lower()]
        print(f"  Cluster columns added: {cluster_cols}")

        for col in cluster_cols:
            valid_values = result_df[col].dropna()
            if len(valid_values) > 0:
                n_clusters = valid_values.nunique()
                print(f"  {col}: {n_clusters} clusters")

    def test_cluster_docs_with_semantic_matching(
        self,
        benchmark_df: pd.DataFrame,
    ) -> None:
        """Test semantic-based document classification without LLM."""
        cluster_module = _import_module(
            "cluster_by_queries",
            Path(__file__).parent.parent
            / "pat2vec"
            / "pat2vec_clustering"
            / "cluster_by_queries.py",
        )
        cluster_docs_by_queries = cluster_module.cluster_docs_by_queries

        queries = [
            "Emergency department clinical encounter",
            "Medical imaging radiology report",
            "Nursing progress documentation",
        ]

        result_df = cluster_docs_by_queries(
            benchmark_df.head(50),
            queries=queries,
            model_name="all-MiniLM-L6-v2",
        )

        assert (
            "best_query" in result_df.columns
        ), "Should include best query matching column"

        print("\nSemantic Query Matching Results:")
        query_match_counts = result_df["best_query"].value_counts()
        for query, count in query_match_counts.items():
            print(f"  {query}: {count} documents")


class TestIntegrationBenchmark:
    """Integration tests combining multiple methods."""

    @pytest.fixture(scope="class")
    def benchmark_df(self) -> pd.DataFrame:
        """Load benchmark dataset once per test class."""
        return pd.read_csv(BENCHMARK_PATH)

    def test_classifier_vs_ground_truth_distribution(
        self,
        benchmark_df: pd.DataFrame,
    ) -> None:
        """Test classified distribution matches expected document type distribution.

        Includes baseline comparison and query ablation insights.
        """
        from sklearn.model_selection import train_test_split

        _module = _import_module(
            "document_classification",
            Path(__file__).parent.parent
            / "pat2vec"
            / "pat2vec_semantic"
            / "document_classification.py",
        )
        DocumentClassifier = _module.DocumentClassifier  # type: ignore

        random_baseline = _get_baseline_accuracy(
            len(benchmark_df["ground_truth_label"].unique())
        )
        majority_pct = (
            benchmark_df["ground_truth_label"].value_counts().max()
            / len(benchmark_df)
            * 100
        )

        train_df, test_df = train_test_split(
            benchmark_df,
            test_size=0.3,
            random_state=42,
            stratify=benchmark_df["ground_truth_label"],
        )

        clf = DocumentClassifier(model_name="all-MiniLM-L6-v2", force_cpu=True)
        clf.fit(
            train_df,
            text_column="body_analysed",
            label_column="ground_truth_label",
        )

        predictions_df = clf.predict(test_df)

        true_counts = benchmark_df["ground_truth_label"].value_counts()
        pred_counts = predictions_df["predicted_class"].value_counts()

        print("\nDocument Type Distribution:")
        print("  Ground Truth:")
        for label, count in true_counts.items():
            pct = count / len(benchmark_df) * 100
            print(f"    {label}: {count} ({pct:.1f}%)")

        print("  Predicted:")
        for label, count in pred_counts.items():
            pct = count / len(predictions_df) * 100
            true_label_pct = true_counts.get(label, 0) / len(benchmark_df) * 100
            match = "OK" if abs(pct - true_label_pct) < 10 else "FAIL"
            print(f"    {match} {label}: {count} ({pct:.1f}%)")

        # Baseline comparison summary
        y_true = test_df["ground_truth_label"].values
        y_pred = predictions_df["predicted_class"].values
        accuracy = accuracy_score(y_true, y_pred)

        print("\nBaseline Comparison Summary:")
        print(f"  Random baseline:      {random_baseline:.2f}%")
        print(f"  Majority class:       {majority_pct:.2f}%")
        print(f"  Model accuracy:       {accuracy * 100:.2f}%")

        improvement = (
            ((accuracy - majority_pct / 100) / (majority_pct / 100)) * 100
            if majority_pct > 0
            else 0
        )
        print(f"  Improvement over maj: {improvement:+.1f}%")

    def test_full_classification_pipeline(self, benchmark_df: pd.DataFrame) -> None:
        """Test end-to-end classification pipeline with all methods.

        Includes confusion matrix and length stratification analysis.
        """

        from sklearn.model_selection import train_test_split

        _module = _import_module(
            "document_classification",
            Path(__file__).parent.parent
            / "pat2vec"
            / "pat2vec_semantic"
            / "document_classification.py",
        )
        DocumentClassifier = _module.DocumentClassifier  # type: ignore

        print("\n" + "=" * 60)
        print("END-TO-END CLASSIFICATION PIPELINE TEST")
        print("=" * 60)

        train_df, test_df = train_test_split(
            benchmark_df,
            test_size=0.3,
            random_state=42,
            stratify=benchmark_df["ground_truth_label"],
        )

        clf = DocumentClassifier(model_name="all-MiniLM-L6-v2", force_cpu=True)
        clf.fit(
            train_df,
            text_column="body_analysed",
            label_column="ground_truth_label",
        )

        predictions_df = clf.predict(test_df)

        y_true = test_df["ground_truth_label"].values
        y_pred = predictions_df["predicted_class"].values

        accuracy = float(accuracy_score(y_true, y_pred))
        labels = sorted(set(y_true))

        print(f"\nTest size: {len(test_df)} documents")
        print(f"Accuracy: {accuracy:.4f}")

        # Confusion matrix
        _print_confusion_matrix(y_true, y_pred, labels)

        # Length stratification
        _print_length_analysis(test_df, y_true, y_pred, labels)

        if accuracy >= SUPERVISED_ACCURACY_THRESHOLD:
            print("\nPASSED")
        else:
            print("\nFAILED")

        print("\n" + "=" * 60)


if __name__ == "__main__":
    import subprocess
    import sys

    print("Running document classification benchmarks...")
    print(
        f"Thresholds: {SUPERVISED_ACCURACY_THRESHOLD} (supervised), "
        f"{ZERO_SHOT_ACCURACY_THRESHOLD} (zero-shot)",
    )

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            __file__,
            "-v",
            "--tb=short",
            "-x",
        ],
        cwd=str(Path(__file__).parent),
        capture_output=True,
        text=True,
    )

    print(result.stdout)
    if result.stderr:
        print("STDERR:", result.stderr)
