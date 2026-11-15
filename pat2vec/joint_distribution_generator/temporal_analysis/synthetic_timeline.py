"""Synthetic timeline generation using learned temporal patterns."""

import logging
from datetime import datetime, timedelta
from typing import Any

import numpy as np

logger = logging.getLogger(__name__)


class SyntheticTimelineGenerator:
    """Generates synthetic patient timelines with realistic temporal patterns.

    This generator uses learned transition probabilities and time gap distributions
    to create realistic sequences of events across different tables.
    """

    def __init__(
        self,
        transition_probs: dict[str, dict[str, float]],
        time_gap_params: dict[str, dict[str, Any]],
    ):
        """Initialize with learned temporal patterns.

        Args:
            transition_probs: {prev_table: {next_table: probability}}
            time_gap_params: {(from, to): {"mean_hours": ..., "type": ...}}

        """
        self.transition_probs = transition_probs
        self.time_gap_params = time_gap_params

    def generate_timeline(
        self,
        n_events: int = 5,
        start_date: datetime | None = None,
        random_state: int | None = None,
    ) -> list[dict[str, Any]]:
        """Generate a synthetic patient timeline.

        Args:
            n_events: Number of events to generate
            start_date: Optional starting datetime (defaults to random)
            random_state: Random seed

        Returns:
            List of event dictionaries with timestamps and event types.

        """
        if random_state is not None:
            np.random.seed(random_state)

        if start_date is None:
            # Random start date within past 2 years
            days_offset = np.random.randint(365, 730)
            start_date = datetime.now() - timedelta(days=days_offset)

        timeline = []
        current_date = start_date

        # Pick initial table based on common starting points
        tables_with_transitions = list(self.transition_probs.keys())

        if not tables_with_transitions:
            # Fallback: use generic events
            event_types = ["observations", "basic_observations"]
        else:
            event_types = tables_with_transitions

        current_table = np.random.choice(event_types)

        for _i in range(n_events):
            event = {
                "timestamp": current_date,
                "source_table": current_table,
            }

            timeline.append(event)

            if current_table in self.transition_probs:
                next_probs = self.transition_probs[current_table]

                if len(next_probs) > 0:
                    next_tables = list(next_probs.keys())
                    probs = list(next_probs.values())

                    total_prob = sum(probs)
                    if total_prob > 0:
                        probs = [p / total_prob for p in probs]

                    current_table = np.random.choice(next_tables, p=probs)
                else:
                    all_tables = [*event_types, "observations", "basic_observations"]
                    current_table = np.random.choice(all_tables)

            gap_key = f"{timeline[-1]['source_table']}_{current_table}"

            if gap_key in self.time_gap_params:
                gap_hours = self._sample_gap(self.time_gap_params[gap_key])
            else:
                gap_hours = np.random.exponential(24.0)

            current_date += timedelta(hours=gap_hours)

        return timeline

    def _sample_gap(self, params: dict[str, Any]) -> float:
        """Sample a time gap from learned distribution."""
        dist_type = params.get("type", "exponential")

        if dist_type == "normal":
            mean, std = params["mean_hours"], params["std_hours"]
            return max(0.1, np.random.normal(mean, std))
        if dist_type == "lognormal":
            # Use exponential as approximation for simplicity
            return np.random.exponential(params["mean_hours"])
        # exponential or default
        return np.random.exponential(params["mean_hours"])

    def generate_cohort(
        self,
        n_patients: int = 100,
        avg_events_per_patient: int = 5,
        random_state: int | None = None,
    ) -> list[list[dict[str, Any]]]:
        """Generate a cohort of synthetic patient timelines.

        Args:
            n_patients: Number of patients to generate
            avg_events_per_patient: Average number of events per patient
            random_state: Random seed

        Returns:
            List of timelines (each timeline is a list of events).

        """
        cohort = []

        for i in range(n_patients):
            event_count = int(
                np.random.poisson(avg_events_per_patient) or avg_events_per_patient,
            )
            event_count = max(1, event_count)

            patient_timeline = self.generate_timeline(
                n_events=event_count,
                random_state=(random_state + i if random_state else None),
            )

            cohort.append(patient_timeline)

        return cohort
