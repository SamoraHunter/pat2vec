"""Validator for comparing generated data against original distributions."""

import logging
from typing import Any

import pandas as pd
from scipy import stats

logger = logging.getLogger(__name__)


class DistributionValidator:
    """Validates that generated data matches learned distributions."""

    def __init__(self, original_data: pd.DataFrame):
        self.original_data = original_data.copy()
        self.distribution_stats: dict[str, dict[str, Any]] = {}

    def compute_distribution_stats(self, column: str) -> dict[str, Any]:
        """Compute summary statistics for a column."""
        values = self.original_data[column]

        null_count = values.isna().sum()
        total_count = len(values)
        null_percentage = (null_count / total_count * 100) if total_count > 0 else 0.0

        if pd.api.types.is_numeric_dtype(values):
            numeric_values = pd.to_numeric(values, errors="coerce").dropna()
            stats_dict = {
                "type": "numeric",
                "count": len(numeric_values),
                "null_count": int(null_count),
                "null_percentage": float(null_percentage),
                "mean": (
                    float(numeric_values.mean()) if len(numeric_values) > 0 else None
                ),
                "std": float(numeric_values.std()) if len(numeric_values) > 0 else None,
                "min": float(numeric_values.min()) if len(numeric_values) > 0 else None,
                "max": float(numeric_values.max()) if len(numeric_values) > 0 else None,
                "median": (
                    float(numeric_values.median()) if len(numeric_values) > 0 else None
                ),
            }
        elif pd.api.types.is_categorical_dtype(values) or values.dtype == object:
            value_counts = values.value_counts(dropna=True)
            total = len(values.dropna())
            stats_dict = {
                "type": "categorical",
                "count": total,
                "null_count": int(null_count),
                "null_percentage": float(null_percentage),
                "categories": value_counts.index.tolist(),
                "probabilities": (value_counts / total).tolist() if total > 0 else [],
            }
        else:
            stats_dict = {"type": "unknown", "count": len(values)}

        self.distribution_stats[column] = stats_dict
        return stats_dict

    def ks_test(
        self,
        original_col: str,
        generated_values: list[Any],
    ) -> dict[str, Any]:
        """Perform Kolmogorov-Smirnov test for numeric columns."""
        if not pd.api.types.is_numeric_dtype(self.original_data[original_col]):
            return {"test": "N/A", "reason": "Column is not numeric"}

        original_values = pd.to_numeric(
            self.original_data[original_col],
            errors="coerce",
        ).dropna()

        generated_series = pd.Series(generated_values)
        generated_numeric = pd.to_numeric(generated_series, errors="coerce").dropna()

        if len(original_values) < 5 or len(generated_numeric) < 5:
            return {
                "test": "N/A",
                "reason": "Insufficient sample size (need at least 5 values each)",
            }

        try:
            ks_stat, p_value = stats.ks_2samp(
                original_values,
                generated_numeric,
            )
            return {
                "test": "Kolmogorov-Smirnov",
                "statistic": float(ks_stat),
                "p_value": float(p_value),
                "conclusion": (
                    "Distributions are similar"
                    if p_value > 0.05
                    else "Distributions differ significantly"
                ),
            }
        except Exception as e:
            return {"test": "Failed", "error": str(e)}

    def validate_categorical(
        self,
        original_col: str,
        generated_values: list[Any],
    ) -> dict[str, Any]:
        """Validate categorical distribution match."""
        if pd.api.types.is_numeric_dtype(self.original_data[original_col]):
            return {"test": "N/A", "reason": "Column is numeric"}

        original_values = self.original_data[original_col].dropna()
        generated_series = pd.Series(generated_values)

        orig_dist = original_values.value_counts(normalize=True)
        gen_dist = generated_series.value_counts(normalize=True)

        all_categories = set(orig_dist.index) | set(gen_dist.index)
        orig_probs = [orig_dist.get(cat, 0.0) for cat in all_categories]
        gen_probs = [gen_dist.get(cat, 0.0) for cat in all_categories]

        try:
            chi2, p_value = stats.chisquare(
                f_obs=[p * len(generated_series) for p in gen_probs],
                f_exp=[p * len(original_values) for p in orig_probs],
            )
            return {
                "test": "Chi-squared",
                "statistic": float(chi2),
                "p_value": float(p_value),
                "conclusion": (
                    "Distributions are similar"
                    if p_value > 0.05
                    else "Distributions differ significantly"
                ),
            }
        except Exception as e:
            return {"test": "Failed", "error": str(e)}

    def validate_column(
        self,
        column: str,
        generated_values: list[Any],
    ) -> dict[str, Any]:
        """Validate a single column against its distribution."""
        if column not in self.distribution_stats:
            try:
                self.compute_distribution_stats(column)
            except KeyError:
                return {
                    "test": "N/A",
                    "reason": f"Column '{column}' not found in original data",
                }

        stats_info = self.distribution_stats[column]

        if stats_info["type"] == "numeric":
            return self.ks_test(column, generated_values)
        if stats_info["type"] == "categorical":
            return self.validate_categorical(column, generated_values)
        return {"test": "N/A", "reason": f"Unknown column type: {stats_info['type']}"}

    def validate_cohort(
        self,
        original_data: pd.DataFrame,
        generated_cohort: list[dict[str, Any]],
        return_details: bool = False,
    ) -> dict[str, dict[str, Any]]:
        """Validate entire cohort generation."""
        all_validations = {}
        if return_details:
            all_validations["details"] = {}

        original_stats = {}
        for col in original_data.columns:
            try:
                original_stats[col] = self.compute_distribution_stats(col)
            except Exception:
                continue

        generated_flat = []
        for patient in generated_cohort:
            generated_flat.extend(patient.get("records", []))

        all_columns = set()
        if generated_flat:
            for record in generated_flat:
                all_columns.update(record.keys())

        excluded_fields = {
            "patient_id",
            "num_records",
            "record_id",
            "timestamp",
            "client_idcode",
        }
        all_columns -= excluded_fields
        if "source_table" in all_columns:
            all_columns.remove("source_table")

        for col in all_columns:
            if col not in original_stats:
                continue

            generated_values = [
                record.get(col)
                for patient in generated_cohort
                for record in patient.get("records", [])
                if record.get(col) is not None
            ]

            original_null_pct = original_stats[col].get("null_percentage", 0.0)
            generated_null_count = len(generated_flat) - len(generated_values)

            if generated_flat:
                generated_null_pct = (generated_null_count / len(generated_flat)) * 100
            else:
                generated_null_pct = 0.0

            null_diff = abs(original_null_pct - generated_null_pct)
            null_match = null_diff <= 5 or (
                original_null_pct < 5 and generated_null_pct < 5
            )

            val_result = {
                "null_percentage_original": round(original_null_pct, 2),
                "null_percentage_generated": round(generated_null_pct, 2),
                "null_difference": round(null_diff, 2),
                "null_match": null_match,
            }

            if isinstance(col, str) and col in original_stats:
                stats_info = original_stats[col]
                if stats_info["type"] == "numeric":
                    result = self.ks_test(col, generated_values)
                    val_result.update(result)
                    if return_details:
                        val_result["original_stats"] = {
                            "mean": stats_info.get("mean"),
                            "std": stats_info.get("std"),
                            "min": stats_info.get("min"),
                            "max": stats_info.get("max"),
                            "median": stats_info.get("median"),
                        }
                elif stats_info["type"] == "categorical":
                    result = self.validate_categorical(col, generated_values)
                    val_result.update(result)
                    if return_details:
                        val_result["original_categories"] = stats_info.get(
                            "categories",
                            [],
                        )
            else:
                val_result["test"] = "N/A"
                val_result["reason"] = f"Unknown column type or missing stats for {col}"

            all_validations[col] = val_result

            if return_details and col in original_stats:
                all_validations["details"][col] = {
                    "original_data_sample": (
                        original_data[col].dropna().head(5).tolist()
                        if col in original_data.columns
                        else []
                    ),
                    "generated_values_sample": generated_values[:5],
                }

        return all_validations
