"""Cross-column correlation analysis for joint distribution validation."""

from typing import Any

import pandas as pd


def compute_correlation_matrix(
    df: pd.DataFrame,
    numeric_columns: list[str] | None = None,
) -> pd.DataFrame:
    """Compute correlation matrix between numeric columns.

    Args:
        df: DataFrame with data
        numeric_columns: List of numeric column names. Auto-detects if None.

    Returns:
        Correlation matrix as DataFrame.

    """
    if not numeric_columns:
        numeric_columns = [
            col
            for col in df.columns
            if pd.api.types.is_numeric_dtype(df[col]) and col != "source_table"
        ]

    numeric_df = df[numeric_columns].copy()
    numeric_df = numeric_df.apply(pd.to_numeric, errors="coerce")

    return numeric_df.corr(method="pearson")


def compare_correlations(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
) -> dict[str, Any]:
    """Compare correlation structure between original and synthetic data.

    Args:
        original_df: Original DataFrame
        cohort: Generated synthetic cohort

    Returns:
        Dict with correlation matrices and comparison metrics.

    """
    import numpy as np

    # Get common numeric columns
    orig_numeric = [
        col
        for col in original_df.columns
        if pd.api.types.is_numeric_dtype(original_df[col]) and col != "source_table"
    ]

    synth_records = []
    for patient in cohort:
        synth_records.extend(patient.get("records", []))

    if not synth_records:
        return {"error": "No synthetic records found"}

    synth_df = pd.DataFrame(synth_records)
    synth_numeric = [
        col
        for col in synth_df.columns
        if pd.api.types.is_numeric_dtype(synth_df[col]) and col != "source_table"
    ]

    common_cols = list(set(orig_numeric) & set(synth_numeric))

    if not common_cols:
        return {"error": "No common numeric columns found"}

    orig_corr = original_df[common_cols].apply(pd.to_numeric, errors="coerce").corr()
    synth_corr = synth_df[common_cols].apply(pd.to_numeric, errors="coerce").corr()

    # Compute difference metrics
    if len(orig_corr) == len(synth_corr):
        diff_matrix = orig_corr.values - synth_corr.values
        mean_abs_diff = np.mean(np.abs(diff_matrix))
        max_abs_diff = np.max(np.abs(diff_matrix))

        return {
            "original_correlation": orig_corr.to_dict(),
            "synthetic_correlation": synth_corr.to_dict(),
            "mean_absolute_difference": float(mean_abs_diff),
            "max_absolute_difference": float(max_abs_diff),
            "common_columns": common_cols,
        }
    return {
        "original_correlation": orig_corr.to_dict(),
        "synthetic_correlation": synth_corr.to_dict(),
        "error": "Column mismatch between original and synthetic data",
        "original_columns": list(orig_corr.columns),
        "synthetic_columns": list(synth_corr.columns),
        "common_columns": common_cols,
    }


def compare_categorical_joint(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
    col1: str = "source_table",
    col2: str = "obscatalogmasteritem_displayname",
) -> dict[str, Any]:
    """Compare joint distribution of two categorical columns.

    Args:
        original_df: Original DataFrame
        cohort: Generated synthetic cohort
        col1: First categorical column
        col2: Second categorical column

    Returns:
        Dict with joint distributions and comparison metrics.

    """
    if col1 not in original_df.columns or col2 not in original_df.columns:
        return {"error": f"Columns {col1} or {col2} not found"}

    # Original joint distribution
    orig_joint = pd.crosstab(
        original_df[col1],
        original_df[col2],
        normalize="index",
    ).to_dict()

    # Synthetic joint distribution
    synth_records = []
    for patient in cohort:
        synth_records.extend(patient.get("records", []))

    if not synth_records:
        return {"error": "No synthetic records found"}

    synth_df = pd.DataFrame(synth_records)

    if col1 not in synth_df.columns or col2 not in synth_df.columns:
        return {"error": f"Columns {col1} or {col2} not found in synthetic data"}

    synth_joint = pd.crosstab(
        synth_df[col1],
        synth_df[col2],
        normalize="index",
    ).to_dict()

    # Compute comparison
    all_cols_orig = set(orig_joint.keys())
    all_cols_synth = set(synth_joint.keys())

    return {
        "original_joint_distribution": orig_joint,
        "synthetic_joint_distribution": synth_joint,
        "column1_values_original": list(all_cols_orig),
        "column2_values_original": list(
            {v for vals in orig_joint.values() for v in vals},
        ),
        "column1_values_synthetic": list(all_cols_synth),
        "column2_values_synthetic": list(
            {v for vals in synth_joint.values() for v in vals},
        ),
    }


def evaluate_distribution_fidelity(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
) -> dict[str, Any]:
    """Comprehensive evaluation of how well synthetic data matches original.

    Args:
        original_df: Original DataFrame
        cohort: Generated synthetic cohort

    Returns:
        Dict with multiple fidelity metrics.

    """
    import numpy as np

    results = {}

    # 1. Source table distribution comparison
    orig_source_counts = original_df["source_table"].value_counts()
    synth_source_counts = pd.Series()

    for patient in cohort:
        for record in patient.get("records", []):
            table = record.get("source_table")
            if table:
                synth_source_counts[table] = synth_source_counts.get(table, 0) + 1

    # Normalize to proportions
    orig_prop = orig_source_counts / len(original_df)
    synth_prop = (
        synth_source_counts / synth_source_counts.sum()
        if synth_source_counts.sum() > 0
        else pd.Series()
    )

    # Compute Kullback-Leibler divergence (approximate)
    common_tables = set(orig_prop.index) & set(synth_prop.index)
    if common_tables:
        orig_common = orig_prop[list(common_tables)]
        synth_common = synth_prop[list(common_tables)]

        # KL-divergence approximation
        kl_div = np.sum(
            np.where(
                (orig_common > 0) & (synth_common > 0),
                orig_common * np.log(orig_common / synth_common),
                0,
            ),
        )

        results["source_table_kl_divergence"] = float(kl_div)

    # 2. Categorical column fidelity
    categorical_cols = ["obscatalogmasteritem_displayname", "document_description"]
    for col in categorical_cols:
        if col not in original_df.columns:
            continue

        orig_top = original_df[col].value_counts(normalize=True).head(10)
        synth_df = pd.DataFrame(
            [
                record
                for patient in cohort
                for record in patient.get("records", [])
                if record.get(col)
            ],
        )

        if len(synth_df) > 0:
            synth_top = synth_df[col].value_counts(normalize=True).head(10)

            # Jaccard similarity of top categories
            orig_top_cats = set(orig_top.index)
            synth_top_cats = set(synth_top.index)

            jaccard = (
                len(orig_top_cats & synth_top_cats)
                / len(orig_top_cats | synth_top_cats)
                if (orig_top_cats | synth_top_cats)
                else 0.0
            )

            results[f"categorical_fidelity_{col}"] = {
                "jaccard_similarity": float(jaccard),
                "top_original_categories": list(orig_top.index[:5]),
                "top_synthetic_categories": (
                    list(synth_top.index[:5]) if len(synth_top) > 0 else []
                ),
            }

    # 3. Record count statistics
    orig_total = len(original_df)
    synth_total = sum(len(patient.get("records", [])) for patient in cohort)

    results["record_count"] = {
        "original": int(orig_total),
        "synthetic": int(synth_total),
        "ratio": float(synth_total / orig_total) if orig_total > 0 else 0.0,
    }

    # 4. Patient count statistics
    orig_patients = original_df["client_idcode"].nunique()
    synth_patients = len(cohort)

    results["patient_count"] = {
        "original": int(orig_patients),
        "synthetic": int(synth_patients),
        "ratio": float(synth_patients / orig_patients) if orig_patients > 0 else 0.0,
    }

    return results


def print_correlation_comparison(
    correlation_results: dict[str, Any],
    show_matrix: bool = True,
) -> None:
    """Print correlation comparison results.

    Args:
        correlation_results: Results from compare_correlations()
        show_matrix: Whether to print full matrices

    """
    print("=" * 70)
    print("CORRELATION STRUCTURE COMPARISON")
    print("=" * 70)

    if "error" in correlation_results:
        print(f"\nError: {correlation_results['error']}")
        return

    print("\nCorrelation Analysis Metrics:")
    print(
        f"  Mean absolute difference: "
        f"{correlation_results.get('mean_absolute_difference', 'N/A'):.4f}",
    )
    print(
        f"  Max absolute difference: "
        f"{correlation_results.get('max_absolute_difference', 'N/A'):.4f}",
    )

    if show_matrix:
        common_cols = correlation_results.get("common_columns", [])
        if common_cols:
            print(f"\nCommon columns analyzed ({len(common_cols)}):")
            for col in common_cols[:10]:
                print(f"  - {col}")
            if len(common_cols) > 10:
                print(f"  ... and {len(common_cols) - 10} more")

        # Print sample of correlation matrices
        if "original_correlation" in correlation_results:
            orig = correlation_results["original_correlation"]
            if isinstance(orig, dict):
                cols = list(orig.keys())
                print(f"\nOriginal correlation matrix ({len(cols)}x{len(cols)}):")
                for col1 in cols[:5]:
                    row_vals = []
                    for col2 in cols[:5]:
                        val = orig.get(col1, {}).get(col2, 0)
                        row_vals.append(f"{val:6.3f}")
                    print(f"  {col1:25s} " + " ".join(row_vals))

        if "synthetic_correlation" in correlation_results:
            synth = correlation_results["synthetic_correlation"]
            if isinstance(synth, dict):
                cols = list(synth.keys())
                print(f"\nSynthetic correlation matrix ({len(cols)}x{len(cols)}):")
                for col1 in cols[:5]:
                    row_vals = []
                    for col2 in cols[:5]:
                        val = synth.get(col1, {}).get(col2, 0)
                        row_vals.append(f"{val:6.3f}")
                    print(f"  {col1:25s} " + " ".join(row_vals))


def print_fidelity_evaluation(
    fidelity_results: dict[str, Any],
) -> None:
    """Print distribution fidelity evaluation.

    Args:
        fidelity_results: Results from evaluate_distribution_fidelity()

    """
    print("=" * 70)
    print("DISTRIBUTION FIDELITY EVALUATION")
    print("=" * 70)

    if "source_table_kl_divergence" in fidelity_results:
        kl = fidelity_results["source_table_kl_divergence"]
        print("\nSource Table Distribution:")
        print(f"  KL Divergence: {kl:.6f} (lower is better)")
        print("  Interpretation:")
        if kl < 0.1:
            print("    ✓ Excellent match")
        elif kl < 0.3:
            print("    △ Moderate divergence - reasonable match")
        else:
            print("    ⚠ High divergence - consider increasing training data")

    if "record_count" in fidelity_results:
        rc = fidelity_results["record_count"]
        print("\nRecord Count:")
        print(f"  Original: {rc['original']:,}")
        print(f"  Synthetic: {rc['synthetic']:,}")
        ratio = rc.get("ratio", 0)
        print(f"  Ratio (synth/original): {ratio:.2f}")

    if "patient_count" in fidelity_results:
        pc = fidelity_results["patient_count"]
        print("\nPatient Count:")
        print(f"  Original: {pc['original']:,}")
        print(f"  Synthetic: {pc['synthetic']:,}")
        ratio = pc.get("ratio", 0)
        print(f"  Ratio (synth/original): {ratio:.2f}")

    for key, value in fidelity_results.items():
        if key.startswith("categorical_fidelity_"):
            col_name = key.replace("categorical_fidelity_", "")
            jaccard = value.get("jaccard_similarity", 0)
            print(f"\nCategorical Column [{col_name}]:")
            print(f"  Jaccard Similarity (top 10): {jaccard:.4f}")
            if "top_original_categories" in value:
                print(
                    f"  Original top: "
                    f"{', '.join(value['top_original_categories'][:3])}",
                )
            if "top_synthetic_categories" in value:
                print(
                    f"  Synthetic top: "
                    f"{', '.join(value['top_synthetic_categories'][:3])}",
                )
