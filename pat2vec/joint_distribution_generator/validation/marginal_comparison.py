"""Metrics for comparing marginal distributions between original and synthetic data.

This module provides functions to validate that synthetic data preserves the statistical
properties of the original data through various comparison metrics.
"""

from typing import Any

import pandas as pd


def compare_source_tables(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
) -> dict[str, int]:
    """Compare source table distribution between original and synthetic data.

    Args:
        original_df: Original DataFrame with source_table column
        cohort: Generated synthetic cohort

    Returns:
        Dict with original counts, synthetic counts, and comparison metrics

    """
    from collections import Counter

    orig_counts = original_df["source_table"].value_counts().to_dict()
    synth_counts = Counter()

    for patient in cohort:
        for record in patient.get("records", []):
            table = record.get("source_table")
            if table:
                synth_counts[table] += 1

    return {
        "original": dict(orig_counts),
        "synthetic": dict(synth_counts),
        "total_original": len(original_df),
        "total_synthetic": sum(synth_counts.values()),
    }


def compare_categorical(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]] | None = None,
    column: str = "",
    top_n: int = 5,
) -> dict[str, Any]:
    """Compare categorical distribution for a specific column.

    Args:
        original_df: Original DataFrame
        cohort: Optional synthetic cohort for comparison
        column: Column name to compare (required if cohort provided)
        top_n: Number of top categories to show

    Returns:
        Dict with original and synthetic distributions

    """
    results = {}

    if column not in original_df.columns:
        return {"error": f"Column '{column}' not found"}

    orig_dist = original_df[column].value_counts(normalize=True).head(top_n).to_dict()
    results["original_top_" + str(top_n)] = {
        str(k): round(v, 4) for k, v in orig_dist.items()
    }

    if cohort:
        synth_counts = {}
        total_synth = 0
        for patient in cohort:
            for record in patient.get("records", []):
                if column in record and record[column] is not None:
                    key = str(record[column])
                    synth_counts[key] = synth_counts.get(key, 0) + 1
                    total_synth += 1

        if total_synth > 0:
            synth_dist = {k: round(v / total_synth, 4) for k, v in synth_counts.items()}
            top_synth = dict(
                sorted(synth_dist.items(), key=lambda x: x[1], reverse=True)[:top_n],
            )
            results["synthetic_top_" + str(top_n)] = top_synth

    return results


def validate_marginal_similarity(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
    categorical_columns: list[str] | None = None,
) -> dict[str, Any]:
    """Validate that synthetic data preserves marginal statistics.

    Args:
        original_df: Original DataFrame
        cohort: Generated synthetic cohort
        categorical_columns: List of categorical columns to compare

    Returns:
        Dict with all comparison metrics

    """
    categorical_columns = categorical_columns or [
        "obscatalogmasteritem_displayname",
        "source_table",
    ]

    results = {
        "source_table_comparison": compare_source_tables(original_df, cohort),
    }

    for col in categorical_columns:
        if col in original_df.columns:
            results[f"categorical_{col}"] = compare_categorical(
                original_df,
                cohort,
                column=col,
            )

    return results


def print_marginal_comparison(comparison_results: dict[str, Any]) -> None:
    """Print marginal comparison results in a readable format.

    Args:
        comparison_results: Results from validate_marginal_similarity()

    """
    print("=" * 70)
    print("MARGINAL STATISTICS COMPARISON")
    print("=" * 70)

    source_comp = comparison_results.get("source_table_comparison", {})
    if source_comp:
        print("\n1. Source Table Distribution:")
        print(f"   Original: {source_comp.get('total_original', 0):,} records")
        for table, count in source_comp.get("original", {}).items():
            total = source_comp["total_original"]
            pct = (count / total * 100) if total > 0 else 0
            print(f"     {table}: {count:,} ({pct:.2f}%)")

        synth_total = source_comp.get("total_synthetic", 0)
        print(f"\n   Synthetic: {synth_total:,} records")
        for table, count in source_comp.get("synthetic", {}).items():
            pct = (count / synth_total * 100) if synth_total > 0 else 0
            print(f"     {table}: {count:,} ({pct:.2f}%)")

    for key, value in comparison_results.items():
        if key.startswith("categorical_"):
            col_name = key.replace("categorical_", "")
            print(f"\n2. Categorical Distribution - {col_name}:")
            orig_dist = value.get("original_top_5", {})
            for item, pct in list(orig_dist.items())[:5]:
                print(f"     {item}: {pct:.4f}")
