"""Analytics module for cohort characterization, data quality, and feature selection."""

from pathlib import Path

import numpy as np
import pandas as pd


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
