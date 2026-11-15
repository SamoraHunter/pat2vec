"""Patient timeline analysis for modeling patient records over time."""

import logging
from typing import Any

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)


class PatientTimelineAnalyzer:
    """Analyzes patient timelines to learn temporal patterns.

    This class processes patient data andmodel the following aspects:
    - Time between events in different tables
    - Temporal ordering of event types
    - Duration patterns within a patient's timeline
    """

    def __init__(self):
        self.timeline_stats: dict[str, dict[str, Any]] = {}
        self.event_type_patterns: dict[str, list[dict[str, Any]]] = {}

    def analyze_patient_timelines(
        self,
        df: pd.DataFrame,
        id_column: str = "client_idcode",
        time_columns: dict | None = None,
    ) -> dict[str, Any]:
        """Analyze temporal patterns from patient data.

        Args:
            df: DataFrame with patient records
            id_column: Patient ID column name
            time_columns: Optional mapping of {table: timestamp_column}

        Returns:
            Dictionary with timeline statistics and patterns.

        """
        results = {
            "patient_count": df[id_column].nunique(),
            "total_records": len(df),
            "record_density": {},
            "time_gap_stats": {},
            "event_sequences": [],
        }

        if time_columns is None:
            # Auto-detect timestamp column for each table
            time_columns = self._detect_time_columns(df)

        # Group by patient ID and analyze each timeline
        grouped = df.groupby(id_column)
        gap_durations = []

        for patient_id, patient_df in grouped:
            timeline = self._build_patient_timeline(
                patient_df,
                id_column=id_column,
                time_columns=time_columns,
            )

            if len(timeline) < 2:
                continue

            # Calculate gaps between consecutive events
            for i in range(1, len(timeline)):
                time_diff = timeline[i]["timestamp"] - timeline[i - 1]["timestamp"]
                gap_seconds = abs(time_diff.total_seconds())
                gap_durations.append(gap_seconds)

            results["event_sequences"].append(
                {
                    "patient_id": patient_id,
                    "record_count": len(timeline),
                    "time_span_hours": (
                        (
                            (
                                timeline[-1]["timestamp"] - timeline[0]["timestamp"]
                            ).total_seconds()
                            / 3600
                        )
                        if len(timeline) > 1
                        else 0
                    ),
                },
            )

        # Compute statistics on time gaps
        valid_durations = [g for g in gap_durations if not np.isnan(g)]

        if valid_durations:
            results["time_gap_stats"] = {
                "mean_hours": float(np.mean(valid_durations) / 3600),
                "median_hours": float(np.median(valid_durations) / 3600),
                "std_hours": float(np.std(valid_durations) / 3600),
                "min_hours": float(np.min(valid_durations) / 3600),
                "max_hours": float(np.max(valid_durations) / 3600),
            }

        # Record density per table
        results["record_density"] = (
            df.groupby("source_table")
            .size()
            .reset_index(name="count")
            .to_dict(orient="records")
        )

        self.timeline_stats = results
        return results

    def _detect_time_columns(self, df: pd.DataFrame) -> dict[str, str]:
        """Detect timestamp columns for each table."""
        time_map = {}

        # Check for common timestamp patterns per source_table
        for table in df["source_table"].unique():
            table_df = df[df["source_table"] == table]

            if "updatetime" in table_df.columns:
                time_map[table] = "updatetime"
            elif "observationdocument_recordeddtm" in table_df.columns:
                time_map[table] = "observationdocument_recordeddtm"
            elif "basicobs_entered" in table_df.columns:
                time_map[table] = "basicobs_entered"
            elif "result_datetime" in table_df.columns:
                time_map[table] = "result_datetime"
            elif "encounter_datetime" in table_df.columns:
                time_map[table] = "encounter_datetime"
            else:
                # Find any column that looks like a timestamp
                for col in table_df.columns:
                    try:
                        pd.to_datetime(table_df[col], errors="raise")
                        time_map[table] = col
                        break
                    except (ValueError, TypeError):
                        continue

        return time_map

    def _find_time_column(self, df: pd.DataFrame) -> str | None:
        """Find a suitable timestamp column in the DataFrame."""
        potential_columns = [
            "timestamp",
            "updatetime",
            "observationdocument_recordeddtm",
            "basicobs_entered",
            "encounter_datetime",
            "result_datetime",
            "note_datetime",
            "appointment_datetime",
            "recorded_date",
            "created_at",
        ]

        for col in potential_columns:
            if col in df.columns:
                try:
                    pd.to_datetime(df[col], errors="raise")
                    return col
                except (ValueError, TypeError):
                    continue

        # Fallback: find any datetime-like column
        for col in df.columns:
            try:
                pd.to_datetime(df[col], errors="raise")
                logger.info(f"Auto-detected timestamp column: {col}")
                return col
            except (ValueError, TypeError):
                continue

        return None

    def _build_patient_timeline(
        self,
        patient_df: pd.DataFrame,
        id_column: str = "client_idcode",
        time_columns: dict | None = None,
    ) -> list[dict[str, Any]]:
        """Build a chronological timeline for a single patient.

        Args:
            patient_df: DataFrame rows for one patient
            id_column: Patient ID column name (unused but kept for API consistency)
            time_columns: Mapping of table to timestamp column

        Returns:
            List of events sorted by timestamp.

        """
        if time_columns is None:
            time_columns = self._detect_time_columns(patient_df)

        timeline = []

        for _, row in patient_df.iterrows():
            source_table = row.get("source_table")
            time_col = time_columns.get(source_table)

            if not time_col or time_col not in row.index:
                continue

            try:
                ts_str = str(row[time_col])
                # Handle various timestamp formats
                if "T" in ts_str:
                    ts = pd.to_datetime(ts_str)
                else:
                    ts = pd.to_datetime(ts_str, errors="raise")

                event = {
                    "timestamp": ts,
                    "source_table": source_table,
                    "data": row.to_dict(),
                }
                timeline.append(event)
            except Exception as e:
                logger.debug(f"Skipping record with invalid timestamp: {e}")

        # Sort by timestamp
        timeline.sort(key=lambda x: x["timestamp"])
        return timeline

    def get_time_gap_distribution(self) -> dict[str, float]:
        """Get time gap distribution for sampling.

        Returns dictionary with distribution parameters.
        """
        if not self.timeline_stats.get("time_gap_stats"):
            return {
                "type": "exponential",
                "mean_hours": 24.0,
                "median_hours": 16.6,
            }

        stats = self.timeline_stats["time_gap_stats"]
        mean_hours = stats["mean_hours"] or 24.0

        # Learn distribution type based on statistics
        cv = (
            (stats["std_hours"] / max(mean_hours, 0.001))
            if stats.get("std_hours")
            else 1.0
        )

        if cv < 0.5:
            dist_type = "normal"
        elif cv < 2.0:
            dist_type = "lognormal"
        else:
            dist_type = "exponential"

        return {
            "type": dist_type,
            "mean_hours": mean_hours,
            "median_hours": stats.get("median_hours", mean_hours * 0.7),
            "std_hours": stats.get("std_hours", mean_hours * 0.5),
            "min_hours": max(0.1, stats.get("min_hours", 1.0)),
            "max_hours": stats.get("max_hours", mean_hours * 10),
        }
