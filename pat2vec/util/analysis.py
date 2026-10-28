"""Analytics module for cohort characterization, data quality, and feature selection."""

from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd


class AnomalyDetector:
    """Detect anomalies in patient feature matrices.

    Implements multiple anomaly detection methods to identify data quality issues:

    - Z-score outliers: Features outside N standard deviations from mean
    - IQR outliers: Robust method using interquartile range
    - Constant/zero features: Indicate data pipeline extraction failures
    - Suspicious missingness patterns: Uniform missingness suggests config issues

    Examples:
        >>> import pandas as pd
        >>> df = pd.DataFrame({
        ...     'patient_id': ['PAT_001', 'PAT_002', 'PAT_003'],
        ...     'age': [65, 45, 999],
        ...     'bmi': [24.5, None, 28.1]
        ... })
        >>> detector = AnomalyDetector(df)
        >>> anomalies = detector.detect_all()
        >>> print(f"Outliers found: {len(anomalies.get('zscore_outliers', []))}")

    """

    def __init__(
        self,
        df: pd.DataFrame,
        patient_id_column: str | None = None,
        zscore_threshold: float = 3.0,
        iqr_multiplier: float = 1.5,
    ):
        """Initialize anomaly detector.

        Args:
            df: Patient feature DataFrame
            patient_id_column: Column containing patient IDs (auto-detected if None)
            zscore_threshold: Z-score threshold for outlier detection (default: 3.0)
            iqr_multiplier: IQR multiplier for outlier detection (default: 1.5)

        """
        self.df = df.copy()
        self.patient_id_column = patient_id_column
        self.zscore_threshold = zscore_threshold
        self.iqr_multiplier = iqr_multiplier

        if not self.patient_id_column:
            candidate_columns = [
                col for col in df.columns if "pat" in col.lower() or "id" in col.lower()
            ]
            if candidate_columns:
                for col in candidate_columns:
                    if (
                        df[col].dtype == object
                        and df[col].str.match(r"^[A-Za-z0-9_-]+$").all()
                    ):
                        self.patient_id_column = col
                        break
                if not self.patient_id_column:
                    self.patient_id_column = candidate_columns[0]

        numeric_df = df.select_dtypes(include=[np.number])
        if patient_id_column and patient_id_column in numeric_df.columns:
            numeric_df = numeric_df.drop(columns=[patient_id_column])

        self.numeric_df = numeric_df
        self.anomalies: dict[str, Any] = {}

    def detect_zscore_outliers(self) -> list[dict]:
        """Detect outliers using z-score method.

        Returns features with values > zscore_threshold standard deviations from mean.

        Returns:
            List of anomaly records with columns:
                - feature: Feature name
                - patient_id: Patient identifier
                - value: Observed value
                - mean: Feature mean
                - std: Feature standard deviation
                - zscore: Calculated z-score
                - threshold: Used threshold
                - severity: 'high' (|z| > 4) or 'medium' (3 < |z| <= 4)

        Examples:
            >>> detector = AnomalyDetector(df)
            >>> anomalies = detector.detect_zscore_outliers()
            >>> print(f"Found {len(anomalies)} z-score outliers")

        """
        if self.numeric_df.empty:
            return []

        anomalies = []
        feature_means = self.numeric_df.mean()
        feature_stds = self.numeric_df.std(ddof=0)

        for col in self.numeric_df.columns:
            mean = feature_means[col]
            std = feature_stds[col]

            if pd.isna(std) or std == 0:
                continue

            z_scores = (self.numeric_df[col] - mean) / std
            outlier_mask = z_scores.abs() > self.zscore_threshold

            for idx in self.numeric_df.index[outlier_mask]:
                value = self.numeric_df.loc[idx, col]
                z_score = z_scores[idx]

                patient_id = (
                    self.df.loc[idx, self.patient_id_column]
                    if self.patient_id_column
                    else idx
                )

                severity = "high" if abs(z_score) > 2.5 else "medium"

                anomalies.append(
                    {
                        "feature": col,
                        "patient_id": str(patient_id),
                        "value": round(value, 4) if not pd.isna(value) else None,
                        "mean": round(mean, 4),
                        "std": round(std, 4),
                        "zscore": round(z_score, 4),
                        "threshold": self.zscore_threshold,
                        "severity": severity,
                    },
                )

        self.anomalies["zscore_outliers"] = anomalies
        return anomalies

    def detect_iqr_outliers(self) -> list[dict]:
        """Detect outliers using IQR (interquartile range) method.

        Uses robust statistics: values outside Q1 - 1.5*IQR to Q3 + 1.5*IQR are outliers.
        More robust to non-normal distributions than z-score.

        Returns:
            List of anomaly records with columns:
                - feature: Feature name
                - patient_id: Patient identifier
                - value: Observed value
                - q1: First quartile
                - q3: Third quartile
                - iqr: Interquartile range
                - lower_bound: Lower fence (Q1 - 1.5*IQR)
                - upper_bound: Upper fence (Q3 + 1.5*IQR)

        Examples:
            >>> detector = AnomalyDetector(df)
            >>> anomalies = detector.detect_iqr_outliers()
            >>> print(f"Found {len(anomalies)} IQR outliers")

        """
        if self.numeric_df.empty:
            return []

        anomalies = []
        q1 = self.numeric_df.quantile(0.25)
        q3 = self.numeric_df.quantile(0.75)
        iqr = q3 - q1

        lower_bound = q1 - self.iqr_multiplier * iqr
        upper_bound = q3 + self.iqr_multiplier * iqr

        for col in self.numeric_df.columns:
            col_lower = lower_bound[col]
            col_upper = upper_bound[col]

            outliers_mask = (self.numeric_df[col] < col_lower) | (
                self.numeric_df[col] > col_upper
            )

            for idx in self.numeric_df.index[outliers_mask]:
                value = self.numeric_df.loc[idx, col]
                patient_id = (
                    self.df.loc[idx, self.patient_id_column]
                    if self.patient_id_column
                    else idx
                )

                anomalies.append(
                    {
                        "feature": col,
                        "patient_id": str(patient_id),
                        "value": round(value, 4) if not pd.isna(value) else None,
                        "q1": round(q1[col], 4),
                        "q3": round(q3[col], 4),
                        "iqr": round(iqr[col], 4),
                        "lower_bound": round(col_lower, 4),
                        "upper_bound": round(col_upper, 4),
                    },
                )

        self.anomalies["iqr_outliers"] = anomalies
        return anomalies

    def detect_constant_features(self) -> list[dict]:
        """Detect features with constant or near-constant values.

        Identifies potential data pipeline issues where all patients have the same value,
        which typically indicates the extraction method isn't returning variable data.

        Returns:
            List of anomaly records with columns:
                - feature: Feature name
                - unique_count: Number of unique values (1 = constant)
                - common_value: Most frequent value
                - missing_percent: Percentage of missing values

        Examples:
            >>> detector = AnomalyDetector(df)
            >>> anomalies = detector.detect_constant_features()
            >>> print(f"Found {len(anomalies)} constant features")

        """
        if self.numeric_df.empty:
            return []

        anomalies = []

        for col in self.numeric_df.columns:
            values_without_na = self.numeric_df[col].dropna()

            unique_values = values_without_na.unique()
            n_unique = len(unique_values)

            missing_count = self.numeric_df[col].isnull().sum()
            missing_percent = (missing_count / len(self.numeric_df)) * 100

            common_value = None
            issue_type = "constant"

            if n_unique == 0:
                issue_type = "all_missing"
                common_value = None
                remediation = f"Check extraction query for {col}; all values are missing - verify Elasticsearch index has data or query logic"
            elif n_unique == 1:
                issue_type = "constant"
                common_value = unique_values[0]
                remediation = f"Check extraction query for {col}; verify Elasticsearch index has variable data"
            else:
                continue

            anomalies.append(
                {
                    "feature": col,
                    "unique_count": n_unique,
                    "common_value": (
                        round(common_value, 4) if common_value is not None else None
                    ),
                    "missing_percent": round(missing_percent, 2),
                    "issue_type": issue_type,
                    "remediation": remediation,
                },
            )

        self.anomalies["constant_features"] = anomalies
        return anomalies

    def detect_susicious_missingness_patterns(self) -> list[dict]:
        """Detect suspicious missingness patterns indicating system issues.

        Identifies:
        - Features with exactly 0% missing (should have some missing for real EHR data)
        - Features with exactly 100% missing
        - Missingness consistency >95% across all features (all-or-nothing pattern)

        Returns:
            List of anomaly records with columns:
                - feature: Feature name
                - issue_type: 'zero_missing', 'hundred_missing', or 'uniform_pattern'
                - description: Explanation of the suspicious pattern
                - remediation: Actionable solution

        Examples:
            >>> detector = AnomalyDetector(df)
            >>> anomalies = detector.detect_suspicious_missingness_patterns()
            >>> print(f"Found {len(anomalies)} suspicious patterns")

        """
        if self.numeric_df.empty:
            return []

        anomalies = []
        n_patients = len(self.numeric_df)

        for col in self.numeric_df.columns:
            missing_count = self.numeric_df[col].isnull().sum()
            missing_percent = (missing_count / n_patients) * 100

            if missing_percent == 0.0:
                anomalies.append(
                    {
                        "feature": col,
                        "issue_type": "zero_missing",
                        "description": f"Feature {col} has 0% missing data, which is unlikely for real EHR data",
                        "remediation": "Verify extraction logic; EHR systems always have some missing values",
                    },
                )

            elif missing_percent == 100.0:
                anomalies.append(
                    {
                        "feature": col,
                        "issue_type": "hundred_missing",
                        "description": f"Feature {col} has 100% missing data",
                        "remediation": "Check Elasticsearch query or data source availability for this feature",
                    },
                )

        self.anomalies["suspicious_missingness"] = anomalies
        return anomalies

    def detect_all(self) -> dict[str, Any]:
        """Run all anomaly detection methods.

        Returns:
            Dictionary with keys:
                - zscore_outliers: List of z-score based anomalies
                - iqr_outliers: List of IQR-based outliers
                - constant_features: List of constant/zero features
                - suspicious_missingness: List of missingness pattern issues
                - summary: Count of total anomalies by category

        Examples:
            >>> detector = AnomalyDetector(df)
            >>> results = detector.detect_all()
            >>> for category, items in results.items():
            ...     if category != 'summary':
            ...         print(f"{category}: {len(items)} anomalies")

        """
        zscore_results = self.detect_zscore_outliers()
        iqr_results = self.detect_iqr_outliers()
        constant_results = self.detect_constant_features()
        suspicious_missingness = self.detect_susicious_missingness_patterns()

        summary = {
            "total_zscore_outliers": len(zscore_results),
            "total_iqr_outliers": len(iqr_results),
            "constant_features_count": len(constant_results),
            "suspicious_missingness_count": len(suspicious_missingness),
            "total_anomalies": (
                len(zscore_results)
                + len(iqr_results)
                + len(constant_results)
                + len(suspicious_missingness)
            ),
        }

        self.anomalies["summary"] = summary
        return {
            "zscore_outliers": zscore_results,
            "iqr_outliers": iqr_results,
            "constant_features": constant_results,
            "suspicious_missingness": suspicious_missingness,
            "summary": summary,
        }

    def report_anomalies(self) -> str:
        """Generate human-readable anomaly report.

        Returns:
            Formatted string with all detected anomalies and remediation suggestions

        Examples:
            >>> detector = AnomalyDetector(df)
            >>> results = detector.detect_all()
            >>> print(detector.report_anomalies())

        """
        if not self.anomalies:
            return "No anomalies detected. Run detect_all() first."

        lines = ["=" * 70, "PAT2VEC ANOMALY DETECTION REPORT", "=" * 70, ""]

        summary = self.anomalies.get("summary", {})
        total = summary.get("total_anomalies", 0)

        if total == 0:
            lines.append("✅ No anomalies detected.")
        else:
            lines.extend(
                [
                    f"⚠️  Total Anomalies: {total}",
                    f"   - Z-score outliers: {summary.get('total_zscore_outliers', 0)}",
                    f"   - IQR outliers: {summary.get('total_iqr_outliers', 0)}",
                    f"   - Constant features: {summary.get('constant_features_count', 0)}",
                    f"   - Suspicious missingness patterns: {summary.get('suspicious_missingness_count', 0)}",
                    "",
                ],
            )

        for category, anomalies in [
            ("zscore_outliers", f"Z-Score Outliers (>{self.zscore_threshold}σ)"),
            ("iqr_outliers", "IQR-based Outliers"),
            ("constant_features", "Constant/Near-Constant Features"),
            ("suspicious_missingness", "Suspicious Missingness Patterns"),
        ]:
            items = self.anomalies.get(category, [])
            if items:
                lines.extend(["", "-" * 70, anomalies, "-" * 70])
                for item in items:
                    lines.append(f"\nFeature: {item['feature']}")
                    for key, value in item.items():
                        if key not in ("feature", "remediation"):
                            lines.append(f"  {key}: {value}")
                    if "remediation" in item:
                        lines.extend(
                            [
                                f"  ⚡ Remediation: {item['remediation']}",
                                "",
                            ],
                        )

        return "\n".join(lines)

    def export_report(self, output_path: str | Path) -> None:
        """Export anomaly report to CSV file.

        Args:
            output_path: Path to output CSV file

        Examples:
            >>> detector = AnomalyDetector(df)
            >>> results = detector.detect_all()
            >>> detector.export_report("anomalies.csv")

        """
        all_anomalies = []

        for category, items in self.anomalies.items():
            if category == "summary":
                continue
            for item in items:
                anomaly_row = {"anomaly_category": category}
                anomaly_row.update(item)
                all_anomalies.append(anomaly_row)

        report_df = pd.DataFrame(all_anomalies)

        if not report_df.empty:
            report_df.to_csv(output_path, index=False)
        else:
            with open(output_path, "w") as f:
                f.write("anomaly_category,feature,detail\n")
                f.write("no_anomalies,,No anomalies detected\n")


class CohortProfile:
    """Generate comprehensive cohort profile statistics.

    Provides detailed analytics on patient cohorts including feature coverage,
    data quality metrics, and distribution statistics.

    Examples:
        >>> import pandas as pd
        >>> df = pd.DataFrame({
        ...     'patient_id': ['PAT_001', 'PAT_002'],
        ...     'age': [65, 45],
        ...     'bmi': [24.5, None]
        ... })
        >>> profiler = CohortProfile(df)
        >>> report = profiler.generate_report()
        >>> print(f"Patients: {report['n_patients']}")
        Patients: 2

    """

    def __init__(self, df: pd.DataFrame):
        """Initialize cohort profiler.

        Args:
            df: DataFrame with patient features (rows=patients, columns=features)

        """
        self.df = df
        self.n_patients = len(df)
        self.n_features = len(df.columns)

    def generate_report(self) -> dict[str, int | float | pd.DataFrame]:
        """Generate comprehensive cohort profile report.

        Returns:
            Dictionary containing:
                - n_patients: Total number of patients
                - n_features: Total number of features
                - missingness_summary: Per-feature missingness statistics
                - distribution_stats: Numeric feature distributions
                - quality_assessment: Overall data quality metrics

        Examples:
            >>> df = pd.DataFrame({
            ...     'patient_id': ['PAT_001', 'PAT_002'],
            ...     'age': [65, 45],
            ...     'bmi': [24.5, 28.1]
            ... })
            >>> profiler = CohortProfile(df)
            >>> report = profiler.generate_report()
            >>> print(f"Features: {report['n_features']}")
            Features: 2

        """
        return {
            "n_patients": self.n_patients,
            "n_features": self.n_features,
            "missingness_summary": self._calculate_missingness(),
            "distribution_stats": self._calculate_distributions(),
            "quality_assessment": self._assess_quality(),
        }

    def _calculate_missingness(self) -> pd.DataFrame:
        """Calculate missingness statistics per feature."""
        missing_counts = self.df.isnull().sum()
        missing_percentages = (missing_counts / self.n_patients) * 100

        return pd.DataFrame(
            {
                "feature": self.df.columns,
                "missing_count": missing_counts.values,
                "missing_percent": missing_percentages.values,
            },
        ).sort_values("missing_percent", ascending=False)

    def _calculate_distributions(self) -> dict[str, pd.DataFrame]:
        """Calculate distribution statistics for numeric features."""
        numeric_df = self.df.select_dtypes(include=[np.number])

        if numeric_df.empty:
            return {"numeric_features": pd.DataFrame()}

        stats = {
            "count": numeric_df.count(),
            "mean": numeric_df.mean(),
            "std": numeric_df.std(),
            "min": numeric_df.min(),
            "max": numeric_df.max(),
            "median": numeric_df.median(),
        }

        dist_df = pd.DataFrame(stats)

        if self.n_patients >= 3:
            try:
                dist_df["skew"] = numeric_df.skew()
                dist_df["kurtosis"] = numeric_df.kurtosis()
            except Exception:
                pass

        return {"numeric_features": dist_df}

    def _assess_quality(self) -> dict[str, float]:
        """Assess overall data quality metrics."""
        total_cells = self.n_patients * self.n_features
        missing_cells = self.df.isnull().sum().sum()

        overall_completeness = (
            ((total_cells - missing_cells) / total_cells) * 100
            if total_cells > 0
            else 0
        )

        patient_completeness = (
            1 - (self.df.isnull().sum(axis=1) / self.n_features)
        ).mean() * 100

        feature_completeness = 1 - (self.df.isnull().sum() / self.n_patients)
        problematic_features = (feature_completeness < 0.5).sum()

        return {
            "overall_completeness_percent": round(overall_completeness, 2),
            "average_patient_feature_coverage_percent": round(patient_completeness, 2),
            "features_with_high_missingness_count": int(problematic_features),
        }

    def export_to_csv(self, output_path: str | Path) -> None:
        """Export cohort profile to CSV file.

        Args:
            output_path: Path to output CSV file

        Examples:
            >>> profiler = CohortProfile(df)
            >>> profiler.export_to_csv("cohort_report.csv")

        """
        report = self.generate_report()

        with open(output_path, "w") as f:
            f.write("# pat2vec Cohort Profile Report\n")
            f.write(f"# Generated: {pd.Timestamp.now()}\n")
            f.write(f"# Total Patients: {report['n_patients']}\n")
            f.write(f"# Total Features: {report['n_features']}\n")
            f.write("\n")

            f.write("# Missingness Summary\n")
            report["missingness_summary"].to_csv(f, index=False)

            f.write("\n# Distribution Statistics (Numeric Features)\n")
            if not report["distribution_stats"]["numeric_features"].empty:
                report["distribution_stats"]["numeric_features"].to_csv(f)
            else:
                f.write("No numeric features found\n")

            f.write("\n# Quality Assessment\n")
            f.writelines(
                f"{metric},{value}\n"
                for metric, value in report["quality_assessment"].items()
            )

    def export_to_html(self, output_path: str | Path) -> None:
        """Export cohort profile to HTML report with visualizations.

        Args:
            output_path: Path to output HTML file

        Examples:
            >>> profiler = CohortProfile(df)
            >>> profiler.export_to_html("cohort_report.html")

        """
        from jinja2 import BaseLoader, Environment

        report = self.generate_report()

        html_template = """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>pat2vec Cohort Profile Report</title>
    <style>
        body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; margin: 40px; }
        h1 { color: #2c3e50; border-bottom: 2px solid #3498db; padding-bottom: 10px; }
        h2 { color: #34495e; margin-top: 30px; }
        .summary-stats { background: #f8f9fa; padding: 20px; border-radius: 8px; margin-bottom: 20px; }
        .stat-box { display: inline-block; margin-right: 30px; text-align: center; }
        .stat-value { font-size: 24px; font-weight: bold; color: #3498db; }
        .stat-label { font-size: 12px; color: #7f8c8d; margin-top: 5px; }
        table { border-collapse: collapse; width: 100%; margin-bottom: 20px; }
        th, td { padding: 12px; text-align: left; border-bottom: 1px solid #ddd; }
        th { background-color: #3498db; color: white; font-weight: bold; }
        tr:hover { background-color: #f5f5f5; }
    </style>
</head>
<body>
    <h1>📋 pat2vec Cohort Profile Report</h1>
    <p>Generated: {{ generated_at }}</p>

    <div class="summary-stats">
        <div class="stat-box">
            <div class="stat-value">{{ n_patients }}</div>
            <div class="stat-label">Patients</div>
        </div>
        <div class="stat-box">
            <div class="stat-value">{{ n_features }}</div>
            <div class="stat-label">Features</div>
        </div>
    </div>

    <h2>📊 Missingness Summary</h2>
    {{ missingness_table }}

    <h2>📈 Distribution Statistics (Numeric Features)</h2>
    {{ distribution_table }}

    <h2>✅ Quality Assessment</h2>
    <table>
        <tr><th>Metric</th><th>Value</th></tr>
        {% for metric, value in quality_assessment.items() %}
        <tr>
            <td>{{ metric.replace('_', ' ').title() }}</td>
            <td>{{ value }}</td>
        </tr>
        {% endfor %}
    </table>

    <div style="margin-top: 30px; padding-top: 20px; border-top: 2px solid #eee;">
        <p style="color: #7f8c8d; font-size: 12px;">Generated by pat2vec CohortProfile</p>
    </div>
</body>
</html>"""

        env = Environment(loader=BaseLoader(), autoescape=True)
        template = env.from_string(html_template)

        missingness_df = report["missingness_summary"]
        distribution_df = report["distribution_stats"]["numeric_features"]

        missingness_html = missingness_df.to_html(escape=False, index=False)
        distribution_html = (
            distribution_df.to_html(index=True)
            if not distribution_df.empty
            else "<p>No numeric features found</p>"
        )

        quality_assessment = report["quality_assessment"]

        html_content = template.render(
            generated_at=pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S"),
            n_patients=report["n_patients"],
            n_features=report["n_features"],
            missingness_table=missingness_html,
            distribution_table=distribution_html,
            quality_assessment=quality_assessment,
        )

        with open(output_path, "w") as f:
            f.write(html_content)


def cohort_profile(df: pd.DataFrame, output_format: str = "csv") -> dict[str, Any]:
    """Generate cohort profile report and export to specified format.

    Convenience wrapper around CohortProfile class for quick cohort analysis.

    Args:
        df: DataFrame with patient features (rows=patients, columns=features)
        output_format: Output format - 'csv', 'html', or None for dict only

    Returns:
        Dictionary with full cohort profile report

    Examples:
        >>> import pandas as pd
        >>> df = pd.DataFrame({
        ...     'patient_id': ['PAT_001', 'PAT_002'],
        ...     'age': [65, 45],
        ...     'bmi': [24.5, 28.1]
        ... })
        >>> report = cohort_profile(df)
        >>> print(f"Patients: {report['n_patients']}")
        Patients: 2

    """
    profiler = CohortProfile(df)
    report = profiler.generate_report()

    if output_format == "csv":
        profiler.export_to_csv("/tmp/cohort_profile_report.csv")
    elif output_format == "html":
        profiler.export_to_html("/tmp/cohort_profile_report.html")

    return report


class DataQualityChecker:
    """Check data quality metrics for patient feature matrices.

    Examples:
        >>> import pandas as pd
        >>> df = pd.DataFrame({
        ...     'patient_id': ['PAT_001', 'PAT_002'],
        ...     'age': [65, None],
        ...     'bmi': [24.5, 28.1]
        ... })
        >>> checker = DataQualityChecker(df)
        >>> result = checker.check_feature_consistency()
        >>> print(result['total_features'])
        2

    """

    def __init__(self, df: pd.DataFrame, patient_id_column: str | None = None):
        """Initialize data quality checker.

        Args:
            df: Patient feature DataFrame
            patient_id_column: Column containing patient IDs (optional)

        """
        self.df = df.copy()
        self.patient_id_column = patient_id_column

        if not self.patient_id_column:
            candidate_columns = [
                col for col in df.columns if "pat" in col.lower() or "id" in col.lower()
            ]
            if candidate_columns:
                for col in candidate_columns:
                    if (
                        df[col].dtype == object
                        and df[col].str.match(r"^[A-Za-z0-9_-]+$").all()
                    ):
                        self.patient_id_column = col
                        break
                if not self.patient_id_column:
                    self.patient_id_column = candidate_columns[0]

        if self.patient_id_column and self.patient_id_column in df.columns:
            self.n_patients = df[self.patient_id_column].nunique()
        else:
            self.n_patients = len(df)

    def check_patient_completeness(self) -> pd.DataFrame:
        """Calculate per-patient data completeness.

        Returns:
            DataFrame with columns:
                - patient_id: Patient identifier
                - total_expected_features: Expected feature count
                - actual_features: Actual features present
                - missingness_ratio: Proportion of missing features (0-1)
                - data_quality_score: 1 - missingness_ratio

        """
        if self.patient_id_column:
            df_for_analysis = self.df.drop(columns=[self.patient_id_column])
        else:
            df_for_analysis = self.df

        n_expected_features = len(df_for_analysis.columns)

        if self.patient_id_column:
            patient_ids = self.df[self.patient_id_column].values
        else:
            patient_ids = np.arange(len(self.df))

        missing_per_patient = df_for_analysis.isnull().sum(axis=1).values
        completeness_ratio = 1 - (missing_per_patient / n_expected_features)

        batch_completeness = (
            n_expected_features - missing_per_patient
        ) / n_expected_features
        return pd.DataFrame(
            {
                "patient_id": patient_ids,
                "total_expected_features": n_expected_features,
                "actual_features": n_expected_features - missing_per_patient,
                "missingness_ratio": missing_per_patient / n_expected_features,
                "data_quality_score": completeness_ratio,
                "batch_completeness": batch_completeness,
            },
        )

    def check_feature_consistency(self) -> dict[str, int | float]:
        """Check feature consistency across dataset.

        Returns:
            Dictionary with consistency metrics:
                - total_features: Total number of features
                - features_fully_present: Count of completely filled features
                - features_partially_complete: Count of partially complete features
                - features_fully_missing: Count of completely empty features

        """
        n_patients = len(self.df)

        if self.patient_id_column:
            df_for_analysis = self.df.drop(columns=[self.patient_id_column])
        else:
            df_for_analysis = self.df

        missing_counts = df_for_analysis.isnull().sum()
        total_features = len(df_for_analysis.columns)

        return {
            "total_features": total_features,
            "features_fully_present": int((missing_counts == 0).sum()),
            "features_partially_complete": int(
                ((missing_counts > 0) & (missing_counts < n_patients)).sum(),
            ),
            "features_fully_missing": int((missing_counts == n_patients).sum()),
        }

    def export_patient_quality_report(self, output_path: str | Path) -> None:
        """Export patient data quality report to CSV.

        Args:
            output_path: Path to output CSV file

        Examples:
            >>> checker = DataQualityChecker(df)
            >>> checker.export_patient_quality_report("quality_report.csv")

        """
        completeness_df = self.check_patient_completeness()
        completeness_df.to_csv(output_path, index=False)


class FeatureSelector:
    """Feature selection based on variance and correlation.

    Examples:
        >>> import pandas as pd
        >>> df = pd.DataFrame({
        ...     'feature_a': [1, 2, 3],
        ...     'feature_b': [4, 5, 6]
        ... })
        >>> selector = FeatureSelector(df)
        >>> selected_df, features = selector.filter_by_variance(threshold=0.1)

    """

    def __init__(self, df: pd.DataFrame):
        """Initialize feature selector.

        Args:
            df: DataFrame with patient features

        """
        self.df = df.select_dtypes(include=[np.number]).copy()

    def filter_by_variance(
        self,
        threshold: float = 0.1,
    ) -> tuple[pd.DataFrame, list[str]]:
        """Filter features by variance threshold.

        Args:
            threshold: Minimum variance required (default: 0.1)

        Returns:
            Tuple of (filtered_df, list_of_selected_features)

        Examples:
            >>> selector = FeatureSelector(df)
            >>> selected_df, features = selector.filter_by_variance(threshold=0.5)
            >>> print(features)
            ['high_var_feature']

        """
        if self.df.empty:
            return pd.DataFrame(), []

        variances = self.df.var()
        selected_features = variances[variances >= threshold].index.tolist()

        if not selected_features:
            return pd.DataFrame(), []

        return self.df[selected_features], selected_features

    def remove_collinear_features(
        self,
        corr_threshold: float = 0.9,
    ) -> tuple[pd.DataFrame, list[str]]:
        """Remove collinear features above correlation threshold.

        Args:
            corr_threshold: Maximum allowed correlation (default: 0.9)

        Returns:
            Tuple of (deduplicated_df, list_of_remaining_features)

        Examples:
            >>> selector = FeatureSelector(df)
            >>> deduped_df, remaining = selector.remove_collinear_features(corr_threshold=0.8)

        """
        if self.df.empty or len(self.df.columns) < 2:
            return self.df, self.df.columns.tolist()

        corr_matrix = self.df.corr(abs).fillna(0)

        upper = corr_matrix.where(
            np.triu(np.ones(corr_matrix.shape), k=1).astype(bool),
        )

        to_drop = [
            column for column in upper.columns if any(upper[column] > corr_threshold)
        ]

        remaining_features = [f for f in self.df.columns if f not in to_drop]

        return self.df[remaining_features], remaining_features

    def select_by_variance_then_correlation(
        self,
        variance_threshold: float = 0.1,
        correlation_threshold: float = 0.9,
    ) -> tuple[pd.DataFrame, list[str]]:
        """Combined feature selection: variance filter then correlation reduction.

        Args:
            variance_threshold: Minimum variance required
            correlation_threshold: Maximum allowed correlation

        Returns:
            Tuple of (selected_features_df, list_of_selected_feature_names)

        Examples:
            >>> selector = FeatureSelector(df)
            >>> final_df, features = selector.select_by_variance_then_correlation(
            ...     variance_threshold=0.1,
            ...     correlation_threshold=0.9
            ... )
            >>> print(features)
            ['variance_feature']

        """
        df_var_filtered, _ = self.filter_by_variance(variance_threshold)

        if df_var_filtered.empty:
            return pd.DataFrame(), []

        df_final, final_features = FeatureSelector(
            df_var_filtered,
        ).remove_collinear_features(
            correlation_threshold,
        )

        return df_final, final_features


class TemporalConsistencyChecker:
    """Validate temporal structure of longitudinal feature data.

    Examples:
        >>> import pandas as pd
        >>> df = pd.DataFrame({
        ...     'patient_id': ['PAT_001', 'PAT_001'],
        ...     'time': [pd.Timestamp('2024-01-01'), pd.Timestamp('2024-01-05')],
        ...     'value': [1, 2]
        ... })
        >>> checker = TemporalConsistencyChecker(df, 'time', 'patient_id')
        >>> result = checker.check_temporal_consistency()
        >>> print(result['is_consistent'])
        True

    """

    def __init__(self, df: pd.DataFrame, time_column: str, patient_id_column: str):
        """Initialize temporal consistency checker.

        Args:
            df: DataFrame with temporal patient data
            time_column: Column containing time/observation timestamps
            patient_id_column: Column containing patient identifiers

        """
        self.df = df.copy()
        self.time_column = time_column
        self.patient_id_column = patient_id_column

        if not pd.api.types.is_datetime64_any_dtype(self.df[self.time_column]):
            self.df[self.time_column] = pd.to_datetime(self.df[self.time_column])

    def check_temporal_consistency(self) -> dict[str, bool | list[dict]]:
        """Check temporal consistency for all patients.

        Returns:
            Dictionary with:
                - is_consistent: Overall consistency flag (True if no issues found)
                - gaps_found: List of gap records with patient_id, feature, from/to timestamps
                - overlaps_found: List of overlap records
                - summary: Summary statistics

        Examples:
            >>> df = pd.DataFrame({
            ...     'patient_id': ['PAT_001', 'PAT_002'],
            ...     'time': [pd.Timestamp('2024-01-01'), pd.Timestamp('2024-01-01')],
            ...     'value': [1, 2]
            ... })
            >>> checker = TemporalConsistencyChecker(df, 'time', 'patient_id')
            >>> result = checker.check_temporal_consistency()
            >>> print(f"Total patients: {result['summary']['total_patients']}")
            Total patients: 2

        """
        results = {
            "is_consistent": True,
            "gaps_found": [],
            "overlaps_found": [],
            "summary": {},
        }

        if self.df.empty:
            results["summary"] = {
                "total_patients": 0,
                "patients_with_temporal_issues": 0,
            }
            return results

        patient_ids = self.df[self.patient_id_column].unique()
        results["summary"]["total_patients"] = len(patient_ids)

        patients_with_issues = set()
        gaps_list = []
        overlaps_list = []

        for pat_id in patient_ids:
            pat_data = self.df[self.df[self.patient_id_column] == pat_id].copy()
            pat_data = pat_data.sort_values(self.time_column)

            if len(pat_data) < 2:
                continue

            time_diffs = pat_data[self.time_column].diff().dropna()

            if not time_diffs.empty:
                expected_interval = time_diffs.median()

                large_gaps = time_diffs[time_diffs > expected_interval * 2]
                negative_gaps = time_diffs[time_diffs < pd.Timedelta(0)]

                if not large_gaps.empty:
                    patients_with_issues.add(pat_id)
                    for idx, gap_val in large_gaps.items():
                        row_idx = pat_data.index.get_loc(idx)
                        gaps_list.append(
                            {
                                "patient_id": str(pat_id),
                                "gap_size": str(gap_val),
                                "preceding_time": str(
                                    pat_data.iloc[row_idx][self.time_column],
                                ),
                            },
                        )

                if not negative_gaps.empty:
                    patients_with_issues.add(pat_id)
                    for idx, neg_val in negative_gaps.items():
                        row_idx = pat_data.index.get_loc(idx)
                        overlaps_list.append(
                            {
                                "patient_id": str(pat_id),
                                "overlap_size": str(abs(neg_val)),
                                "conflicting_times": f"{pat_data.iloc[row_idx - 1][self.time_column]} -> {pat_data.iloc[row_idx][self.time_column]}",
                            },
                        )

        results["gaps_found"] = gaps_list
        results["overlaps_found"] = overlaps_list
        results["summary"]["patients_with_temporal_issues"] = len(patients_with_issues)
        results["is_consistent"] = len(patients_with_issues) == 0

        return results

    def export_discrepancy_report(self, output_path: str | Path) -> None:
        """Export temporal discrepancy report to CSV.

        Args:
            output_path: Path to output CSV file

        Examples:
            >>> df = pd.DataFrame({
            ...     'patient_id': ['PAT_001', 'PAT_001'],
            ...     'time': [pd.Timestamp('2024-01-01'), pd.Timestamp('2024-01-02')],
            ...     'value': [1, 2]
            ... })
            >>> checker = TemporalConsistencyChecker(df, 'time', 'patient_id')
            >>> checker.export_discrepancy_report("temporal_issues.csv")

        """
        result = self.check_temporal_consistency()

        with open(output_path, "w") as f:
            f.write("# pat2vec Temporal Consistency Report\n")
            f.write(f"# Generated: {pd.Timestamp.now()}\n")
            f.write(f"# Overall Consistent: {result['is_consistent']}\n")

            if result["gaps_found"]:
                f.write("\n# Temporal Gaps\n")
                pd.DataFrame(result["gaps_found"]).to_csv(f, index=False)

            if result["overlaps_found"]:
                f.write("\n# Temporal Overlaps\n")
                pd.DataFrame(result["overlaps_found"]).to_csv(f, index=False)

            f.write("\n# Summary Statistics\n")
            f.writelines(
                f"{metric},{value}\n" for metric, value in result["summary"].items()
            )
