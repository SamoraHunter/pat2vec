"""Per-patient validation for joint distribution generator.

This module provides functions to compare synthetic patient data against original
data on a per-patient basis, including blood test results and inter-variable relationships.
"""

from typing import Any

import numpy as np
import pandas as pd


def extract_patient_records(df: pd.DataFrame) -> dict[str, list[dict[str, Any]]]:
    """Extract records grouped by patient_idcode.

    Args:
        df: DataFrame with client_idcode column

    Returns:
        Dict mapping patient_idcode to list of record dicts

    """
    patient_records = {}

    for patient_id in df["client_idcode"].unique():
        patient_df = df[df["client_idcode"] == patient_id]
        records = []
        for _, row in patient_df.iterrows():
            records.append(row.to_dict())
        patient_records[patient_id] = records

    return patient_records


def extract_cohort_patient_records(
    cohort: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Extract records from cohort structure grouped by patient.

    Args:
        cohort: List of generated patient dictionaries

    Returns:
        Dict mapping patient_id to list of record dicts

    """
    patient_records = {}

    for patient in cohort:
        patient_id = patient["patient_id"]
        records = patient.get("records", [])
        patient_records[patient_id] = records

    return patient_records


def compare_patient_record_counts(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
) -> dict[str, Any]:
    """Compare record counts per patient between original and synthetic data.

    Args:
        original_df: Original DataFrame
        cohort: Generated synthetic cohort

    Returns:
        Dict with comparison metrics including mean/median/std differences

    """
    orig_counts = original_df["client_idcode"].value_counts()

    synth_record_counts = []
    for patient in cohort:
        record_count = len(patient.get("records", []))
        synth_record_counts.append(record_count)

    count_series = pd.Series(synth_record_counts)

    return {
        "original_patient_count": original_df["client_idcode"].nunique(),
        "synthetic_patient_count": len(cohort),
        "original_records_per_patient": {
            "mean": float(orig_counts.mean()),
            "median": float(orig_counts.median()),
            "std": float(orig_counts.std()),
            "min": int(orig_counts.min()),
            "max": int(orig_counts.max()),
        },
        "synthetic_records_per_patient": {
            "mean": float(count_series.mean()),
            "median": float(count_series.median()),
            "std": float(count_series.std()),
            "min": int(count_series.min()),
            "max": int(count_series.max()),
        },
    }


def compare_blood_test_results(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
    blood_tables: list[str] | None = None,
) -> dict[str, Any]:
    """Compare blood test results between original and synthetic data.

    Focuses on:
    - Blood test item names (e.g., Sodium, Potassium)
    - Numeric values associated with blood tests
    - Per-patient blood test patterns

    Args:
        original_df: Original DataFrame from pat2vec database
        cohort: Generated synthetic cohort
        blood_tables: List of table names that contain blood tests

    Returns:
        Dict with blood test comparison metrics

    """
    if blood_tables is None:
        blood_tables = [
            "basic_observations",
            "raw_data_raw_bloods",
            "blood_tests",
        ]

    orig_blood_df = original_df[original_df["source_table"].isin(blood_tables)].copy()

    synth_records = []
    for patient in cohort:
        for record in patient.get("records", []):
            if record.get("source_table") in blood_tables:
                synth_records.append(record)

    if not synth_records:
        return {
            "error": "No blood test records found in synthetic data",
            "synthetic_patient_count": len(cohort),
        }

    synth_df = pd.DataFrame(synth_records)

    results = {
        "original_blood_tests_count": len(orig_blood_df),
        "synthetic_blood_tests_count": len(synth_df),
        "patient_comparison": {},
        "value_distribution_comparison": {},
    }

    # Get unique blood test items
    if "obscatalogmasteritem_displayname" in orig_blood_df.columns:
        orig_items = set(
            orig_blood_df["obscatalogmasteritem_displayname"].dropna().unique(),
        )
        synth_items = (
            set(synth_df["obscatalogmasteritem_displayname"].dropna().unique())
            if "obscatalogmasteritem_displayname" in synth_df.columns
            else set()
        )

        results["blood_test_items"] = {
            "original_count": len(orig_items),
            "synthetic_count": len(synth_items),
            "overlap": list(orig_items & synth_items),
            "only_original": list(orig_items - synth_items),
            "only_synthetic": list(synth_items - orig_items),
        }

    # Compare numeric values for common blood test items
    _ = set(orig_blood_df.columns) & set(synth_df.columns)

    for value_col in ["basicobs_value_numeric", "observation_valuetext_analysed"]:
        if value_col not in orig_blood_df.columns or value_col not in synth_df.columns:
            continue

        try:
            orig_values = pd.to_numeric(
                orig_blood_df[value_col],
                errors="coerce",
            ).dropna()

            if len(orig_values) > 0:
                synth_values = pd.to_numeric(
                    synth_df[value_col],
                    errors="coerce",
                ).dropna()

                if len(synth_values) > 0:
                    results["value_distribution_comparison"][value_col] = {
                        "original": {
                            "mean": float(orig_values.mean()),
                            "std": float(orig_values.std()),
                            "min": float(orig_values.min()),
                            "max": float(orig_values.max()),
                            "count": len(orig_values),
                        },
                        "synthetic": {
                            "mean": float(synth_values.mean()),
                            "std": float(synth_values.std()),
                            "min": float(synth_values.min()),
                            "max": float(synth_values.max()),
                            "count": len(synth_values),
                        },
                    }
        except Exception:
            pass

    return results


def compare_patient_time_spans(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
    time_columns: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Compare time spans between first and last records per patient.

    Args:
        original_df: Original DataFrame
        cohort: Generated synthetic cohort
        time_columns: Mapping of table names to timestamp columns

    Returns:
        Dict with time span comparison metrics

    """
    if time_columns is None:
        time_columns = {
            "epr_documents": "updatetime",
            "observations": "observationdocument_recordeddtm",
            "basic_observations": "basicobs_entered",
        }

    results = {
        "original_time_spans": {},
        "synthetic_time_spans": {},
    }

    # Original data time spans
    timestamp_cols = [
        c for c in original_df.columns if "time" in c.lower() or "date" in c.lower()
    ]

    if timestamp_cols:
        for col in timestamp_cols[:3]:
            try:
                valid_ts = pd.to_datetime(original_df[col], errors="coerce").dropna()
                if len(valid_ts) > 0:
                    time_span_days = (valid_ts.max() - valid_ts.min()).days
                    results["original_time_spans"][col] = {
                        "first_record": str(valid_ts.min()),
                        "last_record": str(valid_ts.max()),
                        "span_days": float(time_span_days),
                        "record_count": len(valid_ts),
                    }
            except Exception:
                pass

    # Synthetic data time spans
    synth_time_spans = []
    for patient in cohort:
        records = patient.get("records", [])
        if not records:
            continue

        timestamps = []
        for record in records:
            for key, value in record.items():
                if "time" in key.lower() or "date" in key.lower():
                    try:
                        ts = pd.to_datetime(value, errors="coerce")
                        if pd.notna(ts):
                            timestamps.append(ts)
                    except Exception:
                        pass

        if timestamps:
            time_span_days = (max(timestamps) - min(timestamps)).days
            synth_time_spans.append(time_span_days)

    if synth_time_spans:
        results["synthetic_time_spans"] = {
            "mean_span_days": float(pd.Series(synth_time_spans).mean()),
            "median_span_days": float(pd.Series(synth_time_spans).median()),
            "std_span_days": float(pd.Series(synth_time_spans).std()),
            "min_span_days": int(min(synth_time_spans)),
            "max_span_days": int(max(synth_time_spans)),
        }

    return results


def compare_categorical_joint_distribution(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
    col1: str = "source_table",
    col2: str = "obscatalogmasteritem_displayname",
) -> dict[str, Any]:
    """Compare joint distribution of two categorical columns per patient.

    Args:
        original_df: Original DataFrame
        cohort: Generated synthetic cohort
        col1: First categorical column (typically source_table)
        col2: Second categorical column (e.g., obscatalogmasteritem_displayname)

    Returns:
        Dict with joint distribution comparison metrics including JSD

    """
    from scipy.stats import entropy

    orig_records = extract_patient_records(original_df)

    synth_records = {}
    for patient in cohort:
        patient_id = patient["patient_id"]
        records = patient.get("records", [])

        # Convert records to DataFrame-like structure for comparison
        record_dict = []
        for r in records:
            if isinstance(r, dict):
                record_dict.append(r)

        synth_records[patient_id] = record_dict

    results = {
        "original_categorical_combinations": {},
        "synthetic_categorical_combinations": {},
        "distribution_shift_metrics": {},
    }

    # Compute joint distributions per patient for original
    orig_joint_by_patient = {}
    for patient_id, records in orig_records.items():
        if not records:
            continue

        df = pd.DataFrame(records)
        if col1 not in df.columns or col2 not in df.columns:
            continue

        try:
            joint = pd.crosstab(df[col1], df[col2], normalize="all")
            orig_joint_by_patient[patient_id] = joint.to_dict()

            flat_orig = []
            for row_val in joint.index:
                for col_val in joint.columns:
                    val = joint.loc[row_val, col_val]
                    if pd.notna(val) and val > 0:
                        flat_orig.append((str(row_val), str(col_val), float(val)))

            results["original_categorical_combinations"][patient_id] = {
                "total_records": len(records),
                "combinations_count": len(flat_orig),
                "top_combinations": flat_orig[:5],
            }
        except Exception:
            pass

    # Compute joint distributions per patient for synthetic
    synth_joint_by_patient = {}
    for patient_id, records in synth_records.items():
        if not records:
            continue

        df = pd.DataFrame(records)
        if col1 not in df.columns or col2 not in df.columns:
            continue

        try:
            joint = pd.crosstab(df[col1], df[col2], normalize="all")
            synth_joint_by_patient[patient_id] = joint.to_dict()

            flat_synth = []
            for row_val in joint.index:
                for col_val in joint.columns:
                    val = joint.loc[row_val, col_val]
                    if pd.notna(val) and val > 0:
                        flat_synth.append((str(row_val), str(col_val), float(val)))

            results["synthetic_categorical_combinations"][patient_id] = {
                "total_records": len(records),
                "combinations_count": len(flat_synth),
                "top_combinations": flat_synth[:5],
            }

            # Compute JS divergence for this patient
            all_keys_orig = set(flat_orig)
            all_keys_synth = set(flat_synth)
            all_keys = all_keys_orig | all_keys_synth

            p_dist = []
            q_dist = []

            for key in all_keys:
                p_val = 0.0
                q_val = 0.0

                for item in flat_orig:
                    if len(item) >= 3 and tuple(item[:2]) == tuple(key)[:2]:
                        p_val = item[2]
                        break

                for item in flat_synth:
                    if len(item) >= 3 and tuple(item[:2]) == tuple(key)[:2]:
                        q_val = item[2]
                        break

                if p_val > 0 or q_val > 0:
                    p_dist.append(p_val)
                    q_dist.append(q_val)

            if p_dist and q_dist:
                p_norm = (
                    np.array(p_dist) / sum(p_dist)
                    if sum(p_dist) > 0
                    else np.array(p_dist)
                )
                q_norm = (
                    np.array(q_dist) / sum(q_dist)
                    if sum(q_dist) > 0
                    else np.array(q_dist)
                )

                jsd = 0.5 * entropy(p_norm, q_norm) + 0.5 * entropy(q_norm, p_norm)
                results["distribution_shift_metrics"].setdefault(patient_id, {})[
                    "js_divergence"
                ] = float(jsd)

        except Exception:
            pass

    # Overall JS divergence summary
    if results["distribution_shift_metrics"]:
        jsds = [
            m.get("js_divergence", 0)
            for m in results["distribution_shift_metrics"].values()
            if isinstance(m, dict) and "js_divergence" in m
        ]
        results["overall_js_divergence"] = {
            "mean": float(pd.Series(jsds).mean()),
            "median": float(pd.Series(jsds).median()),
            "std": float(pd.Series(jsds).std()),
        }

    return results


def evaluate_per_patient_fidelity(
    original_df: pd.DataFrame,
    cohort: list[dict[str, Any]],
    numeric_columns: list[str] | None = None,
) -> dict[str, Any]:
    """Comprehensive per-patient fidelity evaluation.

    Evaluates:
    1. Record count similarity
    2. Blood test result similarity (for patients with blood tests)
    3. Time span consistency
    4. Categorical distribution matching

    Args:
        original_df: Original DataFrame
        cohort: Generated synthetic cohort
        numeric_columns: List of numeric columns to compare

    Returns:
        Dict with per-patient fidelity scores and overall metrics

    """
    if numeric_columns is None:
        numeric_columns = ["basicobs_value_numeric", "observation_valuetext_analysed"]

    orig_patients = extract_patient_records(original_df)
    synth_patients = extract_cohort_patient_records(cohort)

    common_patients = set(orig_patients.keys()) & set(synth_patients.keys())

    if not common_patients:
        return {
            "per_patient_scores": {},
            "overall_summary": {
                "mean_fidelity_score": 0.0,
                "median_fidelity_score": 0.0,
                "std_fidelity_score": 0.0,
                "min_fidelity_score": 0.0,
                "max_fidelity_score": 0.0,
            },
        }

    # Sample for comparison (use 100 patients or all if fewer)
    sample_size = min(100, len(common_patients))
    sampled_patients = list(common_patients)[:sample_size]

    fidelity_scores = []
    patient_fidelity_map = {}

    for patient_id in sampled_patients:
        orig_recs = orig_patients[patient_id]
        synth_recs = synth_patients[patient_id]

        score_components = {}

        # Component 1: Record count match (0-1 score)
        orig_count = len(orig_recs)
        synth_count = len(synth_recs)

        if orig_count > 0:
            count_ratio = (
                min(synth_count / orig_count, orig_count / synth_count)
                if synth_count > 0
                else 0
            )
            score_components["record_count_score"] = min(count_ratio * 2, 1.0)
        else:
            score_components["record_count_score"] = 0.0

        # Component 2: Blood test value similarity (if available)
        blood_scores = []

        for col in numeric_columns:
            if (
                not orig_recs
                or not synth_recs
                or col not in orig_recs[0]
                or col not in synth_recs[0]
            ):
                continue

            try:
                orig_values = [r.get(col) for r in orig_recs]
                synth_values = [r.get(col) for r in synth_recs]

                orig_numeric = pd.to_numeric(orig_values, errors="coerce").dropna()
                synth_numeric = pd.to_numeric(synth_values, errors="coerce").dropna()

                if len(orig_numeric) > 0 and len(synth_numeric) > 0:
                    # Compute normalized distance between means
                    orig_mean = orig_numeric.mean()
                    synth_mean = synth_numeric.mean()

                    pct_diff = abs(orig_mean - synth_mean) / (abs(orig_mean) + 1e-8)
                    value_score = max(0, 1.0 - pct_diff * 2)
                    blood_scores.append(value_score)
            except Exception:
                pass

        if blood_scores:
            score_components["blood_test_score"] = float(np.mean(blood_scores))
        else:
            score_components["blood_test_score"] = 0.5  # Neutral if no data

        # Component 3: Time span similarity (if available)
        time_scores = []

        for rec in orig_recs:
            for key, val in rec.items():
                if "time" in key.lower():
                    try:
                        ts = pd.to_datetime(val, errors="coerce")
                        if pd.notna(ts):
                            time_scores.append(ts)
                            break
                    except Exception:
                        pass

        synth_time_scores = []
        for rec in synth_recs:
            for key, val in rec.items():
                if "time" in key.lower():
                    try:
                        ts = pd.to_datetime(val, errors="coerce")
                        if pd.notna(ts):
                            synth_time_scores.append(ts)
                            break
                    except Exception:
                        pass

        if time_scores and synth_time_scores:
            orig_span = (
                (max(time_scores) - min(time_scores)).total_seconds() / 86400
                if len(time_scores) > 1
                else 0
            )
            synth_span = (
                (max(synth_time_scores) - min(synth_time_scores)).total_seconds()
                / 86400
                if len(synth_time_scores) > 1
                else 0
            )

            span_score = (
                min(synth_span / orig_span, orig_span / synth_span)
                if orig_span > 0 and synth_span > 0
                else 1.0
            )
            score_components["time_span_score"] = min(span_score * 2, 1.0)
        else:
            score_components["time_span_score"] = 0.5

        # Overall per-patient fidelity score (average of components)
        if score_components:
            patient_fidelity = float(np.mean(list(score_components.values())))
            fidelity_scores.append(patient_fidelity)

        patient_fidelity_map[patient_id] = patient_fidelity

    return {
        "per_patient_scores": {
            p: {"fidelity_score": patient_fidelity_map.get(p, 0.0)}
            for p in sampled_patients
        },
        "overall_summary": {
            "mean_fidelity_score": float(pd.Series(fidelity_scores).mean()),
            "median_fidelity_score": float(pd.Series(fidelity_scores).median()),
            "std_fidelity_score": float(pd.Series(fidelity_scores).std()),
            "min_fidelity_score": float(min(fidelity_scores)),
            "max_fidelity_score": float(max(fidelity_scores)),
        },
    }


def print_per_patient_comparison(
    comparison_results: dict[str, Any],
    show_detailed_patients: int = 5,
) -> None:
    """Print per-patient comparison results.

    Args:
        comparison_results: Results from evaluate_per_patient_fidelity()
        show_detailed_patients: Number of detailed patient examples to show

    """
    print("=" * 70)
    print("PER-PATIENT VALIDATION RESULTS")
    print("=" * 70)

    overall = comparison_results.get("overall_summary", {})

    if overall:
        print("\nOverall Fidelity Score:")
        print(f"  Mean:  {overall.get('mean_fidelity_score', 0):.4f}")
        print(f"  Median: {overall.get('median_fidelity_score', 0):.4f}")
        print(f"  Std:   {overall.get('std_fidelity_score', 0):.4f}")

        score = overall.get("mean_fidelity_score", 0)
        if score >= 0.8:
            status = "✓ Excellent"
        elif score >= 0.6:
            status = "△ Good"
        elif score >= 0.4:
            status = "⚠ Moderate"
        else:
            status = "✗ Poor"

        print(f"  Status: {status}")

    detailed = comparison_results.get("per_patient_scores", {})
    if detailed:
        print(f"\nTop {show_detailed_patients} Patients by Fidelity Score:")

        sorted_patients = sorted(
            detailed.items(),
            key=lambda x: x[1].get("fidelity_score", 0),
            reverse=True,
        )[:show_detailed_patients]

        for i, (patient_id, scores) in enumerate(sorted_patients, 1):
            score = scores.get("fidelity_score", 0)
            bar_len = int(score * 40)
            bar = "█" * bar_len + "░" * (40 - bar_len)
            print(f"  {i}. {patient_id}: [{bar}] {score:.4f}")

    if "blood_test_validation" in comparison_results:
        blood_comp = comparison_results["blood_test_validation"].get(
            "value_distribution_comparison",
            {},
        )
        if blood_comp:
            print("\nBlood Test Value Distribution:")

            for col, values in blood_comp.items():
                orig = values.get("original", {})
                synth = values.get("synthetic", {})

                if orig and synth:
                    orig_mean = orig.get("mean", 0)
                    synth_mean = synth.get("mean", 0)
                    pct_diff = (
                        abs(orig_mean - synth_mean) / (abs(orig_mean) + 1e-8) * 100
                    )

                    print(f"  {col}:")
                    print(
                        f"    Original:   mean={orig_mean:.2f}, std={orig.get('std', 0):.2f}",
                    )
                    print(
                        f"    Synthetic:  mean={synth_mean:.2f}, std={synth.get('std', 0):.2f}",
                    )
                    print(f"    Difference: {pct_diff:.2f}%")
