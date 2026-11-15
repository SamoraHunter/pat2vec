"""Temporal dependency analysis for cross-table relationships."""

import logging
from typing import Any

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)


class TemporalDependencyAnalyzer:
    """Analyzes temporal dependencies between different event types.

    This class learns:
    - Which tables typically follow each other in a patient timeline
    - Average time gaps between specific table transitions
    - Conditional distributions for generating realistic sequences.
    """

    def __init__(self):
        self.transition_probs: dict[str, dict[str, float]] = {}
        self.transition_time_gaps: dict[tuple[str, str], list[float]] = {}

    def analyze_transitions(
        self,
        df: pd.DataFrame,
        id_column: str = "client_idcode",
        time_column: str | None = None,
    ) -> dict[str, Any]:
        """Analyze temporal dependencies between event types.

        Args:
            df: DataFrame with patient records
            id_column: Patient ID column
            time_column: Timestamp column

        Returns:
            Transition probabilities and statistics.

        """
        results = {
            "transition_probabilities": {},
            "average_time_gaps_hours": {},
            "time_gap_distributions": {},
        }

        # Auto-detect timestamp column
        time_col = self._find_time_column(df)

        if not time_col or "source_table" not in df.columns:
            logger.warning("Missing required columns for transition analysis")
            return results

        # Group by patient and analyze sequences
        grouped = df.groupby(id_column)

        transitions: dict[str, list[str]] = {}
        time_gaps: dict[tuple[str, str], list[float]] = {}

        for _, patient_df in grouped:
            timeline = self._build_timeline(patient_df, time_col)

            if len(timeline) < 2:
                continue

            for i in range(1, len(timeline)):
                prev_table = timeline[i - 1]["source_table"]
                curr_table = timeline[i]["source_table"]

                # Track sequence
                if prev_table not in transitions:
                    transitions[prev_table] = []
                transitions[prev_table].append(curr_table)

                # Track time gap
                time_diff = timeline[i]["timestamp"] - timeline[i - 1]["timestamp"]
                gap_hours = abs(time_diff.total_seconds()) / 3600

                key = (prev_table, curr_table)
                if key not in time_gaps:
                    time_gaps[key] = []
                time_gaps[key].append(gap_hours)

        # Compute transition probabilities
        for prev_table, next_tables in transitions.items():
            total = len(next_tables)
            results["transition_probabilities"][prev_table] = {
                table: count / total
                for table, count in pd.Series(next_tables).value_counts().items()
            }

        # Compute time gap statistics
        for key, gaps in time_gaps.items():
            if gaps:
                mean_gap = float(np.mean(gaps))
                std_gap = float(np.std(gaps))
                min_gap = float(min(gaps))
                max_gap = float(max(gaps))

                results["average_time_gaps_hours"][f"{key[0]}_{key[1]}"] = mean_gap

                cv = std_gap / max(mean_gap, 0.01)

                if cv < 0.5:
                    dist_type = "normal"
                elif cv < 2.0:
                    dist_type = "lognormal"
                else:
                    dist_type = "exponential"

                results["time_gap_distributions"][f"{key[0]}_{key[1]}"] = {
                    "type": dist_type,
                    "mean_hours": mean_gap,
                    "std_hours": std_gap,
                    "min_hours": max(0.1, min_gap),
                    "max_hours": max_gap * 10 if max_gap > 0 else mean_gap * 10,
                }

        self.transition_probs = results["transition_probabilities"]
        self.transition_time_gaps = time_gaps

        return results

    def _find_time_column(self, df: pd.DataFrame) -> str | None:
        """Find timestamp column."""
        potential_columns = [
            "timestamp",
            "updatetime",
            "observationdocument_recordeddtm",
            "basicobs_entered",
            "encounter_datetime",
            "result_datetime",
        ]

        for col in potential_columns:
            if col in df.columns:
                try:
                    pd.to_datetime(df[col], errors="raise")
                    return col
                except Exception:
                    continue

        return None

    def _build_timeline(
        self,
        patient_df: pd.DataFrame,
        time_col: str,
    ) -> list[dict[str, Any]]:
        """Build timeline for a patient."""
        timeline = []

        for _, row in patient_df.iterrows():
            try:
                ts = pd.to_datetime(row[time_col])
                timeline.append(
                    {
                        "timestamp": ts,
                        "source_table": row.get("source_table"),
                    },
                )
            except Exception:
                continue

        timeline.sort(key=lambda x: x["timestamp"])
        return timeline

    def get_next_table_distribution(
        self,
        current_table: str,
    ) -> dict[str, float] | None:
        """Get probability distribution for next table given current one.

        Args:
            current_table: Current event type/table

        Returns:
            Dictionary of {next_table: probability} or None if no data.

        """
        return self.transition_probs.get(current_table)

    def get_time_gap_parameters(
        self,
        from_table: str,
        to_table: str,
    ) -> dict[str, Any] | None:
        """Get time gap parameters for a table transition.

        Args:
            from_table: Source table
            to_table: Target table

        Returns:
            Distribution parameters or default values.

        """
        key = f"{from_table}_{to_table}"

        if (
            hasattr(self, "_cached_time_gap_params")
            and key in self._cached_time_gap_params
        ):
            return self._cached_time_gap_params[key]

        if not hasattr(self, "_cached_time_gap_params"):
            self._cached_time_gap_params = {}
            for (prev_tbl, next_tbl), gaps in self.transition_time_gaps.items():
                param_key = f"{prev_tbl}_{next_tbl}"
                mean_gap = float(np.mean(gaps)) if gaps else 24.0
                cv = np.std(gaps) / max(mean_gap, 0.01) if gaps else 1.0

                if cv < 0.5:
                    dist_type = "normal"
                elif cv < 2.0:
                    dist_type = "lognormal"
                else:
                    dist_type = "exponential"

                self._cached_time_gap_params[param_key] = {
                    "type": dist_type,
                    "mean_hours": mean_gap,
                    "std_hours": float(np.std(gaps)) if gaps else 24.0,
                    "min_hours": float(min(gaps)) if gaps else 0.1,
                    "max_hours": float(max(gaps)) if gaps else mean_gap * 10,
                }

        return self._cached_time_gap_params.get(key)
