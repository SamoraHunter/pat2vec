"""Main pipeline for document labelling."""

from pathlib import Path

import numpy as np
import pandas as pd


class DocLabeler:
    """Complete pipeline: clustering -> LLM labeling -> benchmarking."""

    def __init__(self, config=None):
        from .config import Config

        self.config = (
            config
            if isinstance(config, dict)
            else (
                config.to_dict() if hasattr(config, "to_dict") else Config().to_dict()
            )
        )

    def load_data(
        self,
        csv_path: str | Path,
        text_column: str = "body_analysed",
    ) -> pd.DataFrame:
        """Load documents from CSV."""
        csv_path = Path(csv_path)
        df = pd.read_csv(csv_path)

        if text_column not in df.columns:
            msg = f"Column '{text_column}' not found. Available columns: {list(df.columns)}"
            raise ValueError(
                msg,
            )

        return df

    def label_documents(
        self,
        csv_path: str | Path | None = None,
        df: pd.DataFrame | None = None,
        text_column: str = "body_analysed",
        true_label_column: str = "document_description",
        cluster_cols: list[str] | None = None,
    ) -> dict:
        """Run complete labelling pipeline.

        Args:
            csv_path: Path to merged batch CSV ( mutually exclusive with df)
            df: DataFrame directly (mutually exclusive with csv_path)
            text_column: Column with document text
            true_label_column: Column with ground truth labels

        Returns:
            Dict with metrics, predictions, and analysis

        """
        from .benchmarking import BenchmarkMetrics
        from .clustering import Clusterer
        from .label_normalizer import normalize_document_description as normalize_label
        from .llm_labeler import LLMLabeler

        if csv_path is not None and df is not None:
            msg = "Cannot specify both csv_path and df. Use one or the other."
            raise ValueError(msg)

        if csv_path is not None:
            df = self.load_data(csv_path, text_column=text_column)
        elif df is not None:
            print(f"Loaded {len(df):,} documents from DataFrame")
        else:
            msg = "Must specify either csv_path or df"
            raise ValueError(msg)

        print(f"Loaded {len(df):,} documents")

        # Normalize true labels to coarse categories
        df["normalized_true_label"] = df[true_label_column].apply(normalize_label)
        print("\nLabel normalization stats:")
        print(f"  Unique raw labels: {df[true_label_column].nunique()}")
        print(f"  Unique normalized labels: {df['normalized_true_label'].nunique()}")

        clusterer = Clusterer(n_clusters=self.config.get("n_clusters"))
        cluster_labels = clusterer.fit_transform(df, text_column=text_column)

        print(f"\nCreated {clusterer.n_clusters_found_} clusters")
        cluster_sizes = (
            pd.Series(cluster_labels).value_counts().sort_values(ascending=False)
        )
        print(f"  Largest cluster: {cluster_sizes.iloc[0]} docs")
        print(f"  Smallest cluster: {cluster_sizes.iloc[-1]} docs")

        labeler = LLMLabeler(self.config)

        use_llm = self.config.get("use_llm_labeling", False)

        cluster_samples = labeler.label_clusters(
            df,
            cluster_labels,
            text_column=text_column,
            desc_column=true_label_column,
        )

        cluster_pred_labels = labeler.generate_cluster_labels(
            cluster_samples,
            use_llm=use_llm,
        )

        benchmark = BenchmarkMetrics()
        metrics = benchmark.compute_metrics(
            df,
            cluster_labels,
            cluster_pred_labels,
            true_label_column="normalized_true_label",
        )

        print(f"\n{'=' * 60}")
        print("BENCHMARK RESULTS (with normalized labels)")
        print("=" * 60)
        print(f"Accuracy: {metrics['accuracy'] * 100:.2f}%")
        print(f"Precision (weighted): {metrics['precision_weighted'] * 100:.2f}%")
        print(f"Recall (weighted): {metrics['recall_weighted'] * 100:.2f}%")
        print(f"F1-Score (weighted): {metrics['f1_weighted'] * 100:.2f}%")
        print("\nFuzzy Matching:")
        print(f"  Mean similarity: {metrics['accuracy_fuzzy_mean'] * 100:.2f}%")
        print(f"  >= 75% match: {metrics['accuracy_fuzzy_at_75'] * 100:.2f}%")

        return {
            "metrics": metrics,
            "clusterer": clusterer,
            "cluster_labels": cluster_labels,
            "cluster_samples": cluster_samples,
            "cluster_predictions": cluster_pred_labels,
            "df_with_clusters": self._add_cluster_column(df, cluster_labels),
        }

    def _add_cluster_column(self, df: pd.DataFrame, labels: np.ndarray) -> pd.DataFrame:
        """Add cluster column to DataFrame."""
        df = df.copy()
        df["_cluster"] = labels
        return df


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Document labelling pipeline")
    parser.add_argument("csv_path", help="Path to merged batch CSV")
    parser.add_argument("--text-col", default="body_analysed", help="Text column name")
    parser.add_argument(
        "--label-col",
        default="document_description",
        help="Label column name",
    )
    parser.add_argument(
        "--n-clusters",
        type=int,
        default=None,
        help="Number of clusters",
    )

    args = parser.parse_args()

    labeler = DocLabeler({"n_clusters": args.n_clusters})
    results = labeler.label_documents(
        args.csv_path,
        text_column=args.text_col,
        true_label_column=args.label_col,
    )

    print(f"\nResults saved. Metrics: {results['metrics']}")
