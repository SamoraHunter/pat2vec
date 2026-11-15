"""Comprehensive validation suite for joint distribution generator.

This module provides a single entry point for evaluating synthetic data quality
against the original data.
"""

# -*- coding: utf-8 -*-
from typing import Any

import pandas as pd


def validate_joint_distribution(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
    categorical_columns: list[str] | None = None,
    numeric_columns: list[str] | None = None,
) -> dict[str, Any]:
    """Run comprehensive validation on synthetic data.

    Validates:
    1. Marginal distributions (categorical and numeric)
    2. Correlation structures
    3. Per-patient comparisons
    4. Blood test result similarity
    5. Inter-variable relationships

    Args:
        original_df: Original DataFrame from database
        cohort: Generated synthetic patient cohort
        categorical_columns: List of categorical columns to validate
        numeric_columns: List of numeric columns to validate

    Returns:
        Dict with comprehensive validation results across all metrics

    """
    if categorical_columns is None:
        categorical_columns = [
            "obscatalogmasteritem_displayname",
            "source_table",
            "document_description",
        ]

    if numeric_columns is None:
        numeric_columns = ["basicobs_value_numeric", "observation_valuetext_analysed"]

    results = {
        "summary": {},
        "marginal_statistics": {},
        "correlation_analysis": {},
        "per_patient_metrics": {},
        "blood_test_validation": {},
        "relationship_fidelity": {},
    }

    # Run individual validation components using absolute imports
    from pat2vec.joint_distribution_generator.validation import (
        correlation_comparison,
        marginal_comparison,
        per_patient_comparison,
    )

    # 1. Marginal statistics comparison
    results["marginal_statistics"] = marginal_comparison.validate_marginal_similarity(
        original_df,
        cohort,
        categorical_columns=categorical_columns,
    )

    # 2. Correlation structure analysis
    results["correlation_analysis"] = correlation_comparison.compare_correlations(
        original_df,
        cohort,
    )

    # 3. Per-patient fidelity evaluation
    results["per_patient_metrics"] = (
        per_patient_comparison.evaluate_per_patient_fidelity(
            original_df,
            cohort,
            numeric_columns=numeric_columns,
        )
    )

    # 4. Blood test validation (specific focus on blood lab results)
    results["blood_test_validation"] = (
        per_patient_comparison.compare_blood_test_results(
            original_df,
            cohort,
        )
    )

    # 5. Joint categorical distribution comparison
    results["relationship_fidelity"] = (
        per_patient_comparison.compare_categorical_joint_distribution(
            original_df,
            cohort,
            col1="source_table",
            col2="obscatalogmasteritem_displayname",
        )
    )

    # Generate summary scores
    summary_scores = {}

    # Overall fidelity score (average of components)
    per_patient_summary = results["per_patient_metrics"].get("overall_summary", {})
    if per_patient_summary:
        summary_scores["fidelity"] = {
            "mean": per_patient_summary.get("mean_fidelity_score", 0),
        }

    # Correlation preservation score
    corr_analysis = results["correlation_analysis"]
    if "mean_absolute_difference" in corr_analysis:
        mean_diff = corr_analysis["mean_absolute_difference"]
        corr_score = max(0, 1.0 - mean_diff * 2)
        summary_scores["correlation_preservation"] = {
            "score": round(corr_score, 4),
            "mean_abs_diff": round(mean_diff, 4),
        }

    # Blood test similarity score
    blood_test = results["blood_test_validation"]
    if "value_distribution_comparison" in blood_test:
        value_comparisons = blood_test["value_distribution_comparison"]

        average_pct_diff = []
        for values in value_comparisons.values():
            orig_mean = values.get("original", {}).get("mean", 0)
            synth_mean = values.get("synthetic", {}).get("mean", 0)

            if abs(orig_mean) > 1e-8:
                pct_diff = abs(orig_mean - synth_mean) / abs(orig_mean)
                average_pct_diff.append(pct_diff)

        if average_pct_diff:
            avg_pct_diff = sum(average_pct_diff) / len(average_pct_diff)
            blood_score = max(0, 1.0 - avg_pct_diff * 2)
            summary_scores["blood_test_similarity"] = {
                "score": round(blood_score, 4),
                "avg_percent_difference": round(avg_pct_diff * 100, 2),
            }

    # Overall comprehensive score
    if summary_scores:
        all_scores = []
        for value in summary_scores.values():
            if isinstance(value, dict) and "score" in value:
                all_scores.append(value["score"])

        if all_scores:
            overall_score = sum(all_scores) / len(all_scores)

            if overall_score >= 0.8:
                status = "Excellent"
                emoji = "✓"
            elif overall_score >= 0.6:
                status = "Good"
                emoji = "△"
            elif overall_score >= 0.4:
                status = "Moderate"
                emoji = "⚠"
            else:
                status = "Poor"
                emoji = "✗"

            summary_scores["overall"] = {
                "score": round(overall_score, 4),
                "status": status,
                "emoji": emoji,
                "components_validated": list(summary_scores.keys()),
            }

    results["summary"] = summary_scores

    return results


def print_comprehensive_validation(results: dict[str, Any]) -> None:
    """Print comprehensive validation results.

    Args:
        results: Results from validate_joint_distribution()

    """
    print("=" * 80)
    print("COMPREHENSIVE JOINT DISTRIBUTION VALIDATION")
    print("=" * 80)

    summary = results.get("summary", {})

    if "overall" in summary:
        overall = summary["overall"]
        score = overall.get("score", 0)
        status = overall.get("status", "")
        emoji = overall.get("emoji", "")

        print(f"\n{emoji} OVERALL SCORE: {score:.4f} ({status})")
        print("\nComponent Scores:")

        for key, value in summary.items():
            if key != "overall" and isinstance(value, dict) and "score" in value:
                comp_score = value.get("score", 0)
                bar_len = int(comp_score * 40)
                bar = "█" * bar_len + "░" * (40 - bar_len)
                print(f"  {key:25s}: [{bar}] {comp_score:.4f}")

    # Marginal statistics
    marginal = results.get("marginal_statistics", {})
    if marginal:
        source_comp = marginal.get("source_table_comparison", {})
        if source_comp:
            print("\n" + "-" * 80)
            print("SOURCE TABLE DISTRIBUTION")
            print("-" * 80)

            orig_total = source_comp.get("total_original", 0)
            synth_total = source_comp.get("total_synthetic", 0)

            print(f"\nOriginal:   {orig_total:,} records")
            for table, count in source_comp.get("original", {}).items():
                pct = (count / orig_total * 100) if orig_total > 0 else 0
                print(f"  {table}: {count:,} ({pct:.2f}%)")

            print(f"\nSynthetic:  {synth_total:,} records")
            for table, count in source_comp.get("synthetic", {}).items():
                pct = (count / synth_total * 100) if synth_total > 0 else 0
                print(f"  {table}: {count:,} ({pct:.2f}%)")

    # Per-patient metrics
    per_patient = results.get("per_patient_metrics", {})
    if "overall_summary" in per_patient:
        print("\n" + "-" * 80)
        print("PER-PATIENT VALIDATION")
        print("-" * 80)

        summary = per_patient["overall_summary"]
        print("\nFidelity Score:")
        print(f"  Mean:   {summary.get('mean_fidelity_score', 0):.4f}")
        print(f"  Median: {summary.get('median_fidelity_score', 0):.4f}")
        print(f"  Std:    {summary.get('std_fidelity_score', 0):.4f}")

    # Blood test validation
    blood_test = results.get("blood_test_validation", {})
    if "value_distribution_comparison" in blood_test:
        print("\n" + "-" * 80)
        print("BLOOD TEST VALIDATION")
        print("-" * 80)

        for col, values in blood_test["value_distribution_comparison"].items():
            orig = values.get("original", {})
            synth = values.get("synthetic", {})

            if orig and synth:
                orig_mean = orig.get("mean", 0)
                synth_mean = synth.get("mean", 0)

                pct_diff = abs(orig_mean - synth_mean) / (abs(orig_mean) + 1e-8) * 100

                print(f"\n{col}:")
                print(
                    f"  Original:    mean={orig_mean:>10.2f}, std={orig.get('std', 0):>10.2f}, n={orig.get('count', 0)}",
                )
                print(
                    f"  Synthetic:   mean={synth_mean:>10.2f}, std={synth.get('std', 0):>10.2f}, n={synth.get('count', 0)}",
                )

                status = (
                    "✓ Close"
                    if pct_diff < 10
                    else ("△ Moderate" if pct_diff < 30 else "⚠ Large diff")
                )
                print(f"  Difference:  {pct_diff:>10.2f}% {status}")

    # Correlation analysis
    correlation = results.get("correlation_analysis", {})
    if "mean_absolute_difference" in correlation:
        print("\n" + "-" * 80)
        print("CORRELATION ANALYSIS")
        print("-" * 80)

        mean_diff = correlation.get("mean_absolute_difference", 0)
        max_diff = correlation.get("max_absolute_difference", 0)

        corr_score = max(0, 1.0 - mean_diff * 2)
        status = (
            "✓ Excellent"
            if corr_score >= 0.8
            else ("△ Good" if corr_score >= 0.6 else "⚠ Moderate")
        )

        print(f"\nCorrelation Preservation Score: {corr_score:.4f} ({status})")
        print(f"Mean Absolute Difference:   {mean_diff:.4f}")
        print(f"Max Absolute Difference:    {max_diff:.4f}")

    # Relationship fidelity
    relationships = results.get("relationship_fidelity", {})
    if "overall_js_divergence" in relationships:
        print("\n" + "-" * 80)
        print("RELATIONSHIP FIDELITY (Joint Distribution)")
        print("-" * 80)

        jsd_summary = relationships["overall_js_divergence"]
        print("\nJensen-Shannon Divergence:")
        print(f"  Mean:   {jsd_summary.get('mean', 0):.6f} (lower is better)")
        print(f"  Median: {jsd_summary.get('median', 0):.6f}")
        print(f"  Std:    {jsd_summary.get('std', 0):.6f}")
