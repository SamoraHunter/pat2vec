"""Joint sampler for generating synthetic patient records."""

import logging
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)


class JointSampler:
    """Generates synthetic patient data following learned joint distributions.

    Args:
        distribution_sampler: DistributionSampler instance with learned distributions.
        correlation_matrix: Optional correlation matrix for cross-column dependencies.

    """

    def __init__(
        self,
        distribution_sampler,
        correlation_matrix: pd.DataFrame | None = None,
    ):
        self.distribution_sampler = distribution_sampler
        self.correlation_matrix = (
            correlation_matrix if correlation_matrix is not None else pd.DataFrame()
        )
        # Keep track of record IDs - use a shared counter across the instance
        self.patient_counter = 0

    def generate_patient_record(
        self,
        columns: list[str],
        categorical_columns: list[str] | None = None,
        base_date: datetime | None = None,
        random_state: int | None = None,
    ) -> dict[str, Any]:
        """Generate a single patient record."""
        rng = np.random.default_rng(random_state)

        record = {"record_id": f"REC_{self.patient_counter:08d}"}
        self.patient_counter += 1

        categorical_columns = categorical_columns or []

        for col in columns:
            if col == "timestamp":
                record[col] = base_date or datetime.now()
            elif col == "source_table":
                record[col] = "generated"
            else:
                samples = self.distribution_sampler.sample(
                    col,
                    n_samples=1,
                    rng=rng,
                )
                record[col] = samples[0] if samples else None

        return record

    def generate_patient(
        self,
        num_records: int = 5,
        columns: list[str] | None = None,
        categorical_columns: list[str] | None = None,
        source_tables: list[str] | None = None,
        time_span_days: int = 365,
        random_state: int | None = None,
    ) -> dict[str, Any]:
        """Generate all records for a single patient."""
        rng = np.random.default_rng(random_state)

        categorical_columns = categorical_columns or []
        source_tables = source_tables or ["observations", "basic_observations"]

        start_date = datetime.now() - pd.Timedelta(days=rng.integers(0, 730))
        end_date = start_date + pd.Timedelta(days=time_span_days)

        patient_counter = self.patient_counter
        records = []
        for i in range(num_records):
            timestamp = self._generate_timestamp(start_date, end_date, rng=rng)

            record = {
                "record_id": f"REC_{patient_counter:08d}_{i:04d}",
                "client_idcode": f"PAT_{patient_counter:06d}",
                "timestamp": timestamp,
                "source_table": (
                    source_tables[i % len(source_tables)]
                    if source_tables
                    else "generated"
                ),
            }

            all_cols = list((columns or []) + categorical_columns)
            for col in set(all_cols):
                if col == "timestamp":
                    continue
                samples = self.distribution_sampler.sample(
                    col,
                    n_samples=1,
                    rng=rng,
                )
                record[col] = samples[0] if samples else None

            records.append(record)

        patient_data = {
            "patient_id": f"PAT_{self.patient_counter:06d}",
            "num_records": len(records),
            "records": records,
            "time_range": {
                "start": start_date.isoformat(),
                "end": end_date.isoformat(),
            },
        }

        self.patient_counter += 1
        return patient_data

    def generate_cohort(
        self,
        num_patients: int = 100,
        records_per_patient: int = 5,
        columns: list[str] | None = None,
        categorical_columns: list[str] | None = None,
        **kwargs,
    ) -> list[dict[str, Any]]:
        """Generate cohort of synthetic patients."""
        # Reset patient counter at start for deterministic results
        self.patient_counter = 0
        cohort = []
        base_seed = kwargs.get("random_state")

        for i in range(num_patients):
            patient_seed = (base_seed + i) if base_seed is not None else None
            rng = np.random.default_rng(patient_seed)

            num_recs = int(rng.poisson(records_per_patient) or records_per_patient)
            patient = self.generate_patient(
                num_records=max(1, num_recs),
                columns=columns,
                categorical_columns=categorical_columns,
                random_state=patient_seed,
            )
            cohort.append(patient)

        return cohort

    def _generate_timestamp(
        self,
        start_date: datetime,
        end_date: datetime,
        rng: np.random.Generator | None = None,
    ) -> datetime:
        """Generate a random timestamp within a date range."""
        if rng is None:
            rng = np.random.default_rng()
        total_seconds = int((end_date - start_date).total_seconds())
        random_second = rng.integers(0, max(total_seconds, 1))
        return start_date + pd.Timedelta(seconds=random_second)
