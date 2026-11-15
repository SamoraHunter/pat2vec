"""Tests for joint sampler."""

import numpy as np
import pandas as pd
from datetime import datetime

from pat2vec.joint_distribution_generator.sampling.distribution_sampler import (
    DistributionSampler,
)
from pat2vec.joint_distribution_generator.sampling.joint_sampler import JointSampler


class TestJointSampler:
    """Tests for JointSampler."""

    def test_initialization(self):
        """Test sampler initialization."""
        sampler = DistributionSampler()
        joint_sampler = JointSampler(sampler)
        assert joint_sampler.distribution_sampler == sampler
        assert isinstance(joint_sampler.correlation_matrix, pd.DataFrame)

    def test_generate_patient_record(self):
        """Test generating a single patient record."""
        data = pd.DataFrame(
            {
                "category": ["A", "B"],
                "value": [1.0, 2.0],
            }
        )
        sampler = DistributionSampler()
        sampler.learn_from_data(data, "category", categorical_columns=["category"])
        sampler.learn_from_data(data, "value")
        joint_sampler = JointSampler(sampler)
        record = joint_sampler.generate_patient_record(
            columns=["category", "value"],
            categorical_columns=["category"],
        )
        assert "record_id" in record
        assert "category" in record
        assert "value" in record

    def test_generate_patient(self):
        """Test generating a patient with multiple records."""
        data = pd.DataFrame(
            {
                "obscatalogmasteritem": ["A", "B"],
                "observation_valuetext_analysed": [1.0, 2.0],
                "source_table": ["table1", "table2"],
            }
        )
        sampler = DistributionSampler()
        sampler.learn_from_data(
            data, "obscatalogmasteritem", categorical_columns=["obscatalogmasteritem"]
        )
        sampler.learn_from_data(data, "observation_valuetext_analysed")
        joint_sampler = JointSampler(sampler)
        patient = joint_sampler.generate_patient(
            num_records=3,
            columns=["obscatalogmasteritem"],
            categorical_columns=["source_table"],
            source_tables=["table1", "table2"],
        )
        assert "patient_id" in patient
        assert "num_records" in patient
        assert len(patient["records"]) == 3

    def test_generate_cohort(self):
        """Test generating a cohort of patients."""
        data = pd.DataFrame(
            {
                "cat": ["A", "B"],
                "value": [1.0, 2.0],
                "source_table": ["t1", "t2"],
            }
        )
        sampler = DistributionSampler()
        sampler.learn_from_data(data, "cat", categorical_columns=["cat"])
        sampler.learn_from_data(data, "value")
        joint_sampler = JointSampler(sampler)
        cohort = joint_sampler.generate_cohort(
            num_patients=3,
            records_per_patient=2,
            columns=["cat"],
            categorical_columns=["source_table"],
        )
        assert len(cohort) == 3
        for patient in cohort:
            assert "records" in patient

    def test_generate_timestamp(self):
        """Test timestamp generation."""
        start = datetime(2023, 1, 1)
        end = datetime(2023, 1, 2)
        joint_sampler = JointSampler(DistributionSampler())
        rng = np.random.default_rng(42)
        timestamp = joint_sampler._generate_timestamp(start, end, rng=rng)
        assert start <= timestamp <= end
