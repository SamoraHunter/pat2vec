"""Tests for distribution sampler."""

import numpy as np
import pandas as pd
import pytest

from pat2vec.joint_distribution_generator.sampling.distribution_sampler import (
    DistributionSampler,
)


class TestDistributionSampler:
    """Tests for DistributionSampler."""

    def test_initialization(self):
        """Test sampler initialization."""
        sampler = DistributionSampler()
        assert sampler.distributions == {}

    def test_learn_categorical(self):
        """Test learning categorical distribution."""
        data = pd.DataFrame({"category": ["A", "B", "A", "C", "A"]})
        sampler = DistributionSampler()
        sampler.learn_from_data(data, "category", categorical_columns=["category"])
        assert "category" in sampler.distributions
        assert sampler.distributions["category"]["type"] == "categorical"

    def test_learn_numeric(self):
        """Test learning numeric distribution."""
        data = pd.DataFrame({"value": [1.0, 2.0, 3.0, 4.0, 5.0]})
        sampler = DistributionSampler()
        sampler.learn_from_data(data, "value")
        assert "value" in sampler.distributions
        assert sampler.distributions["value"]["type"] == "numeric"

    def test_sample_categorical(self):
        """Test sampling from categorical distribution."""
        data = pd.DataFrame({"category": ["A", "B", "A", "C", "A"]})
        sampler = DistributionSampler()
        sampler.learn_from_data(data, "category", categorical_columns=["category"])
        samples = sampler.sample("category", n_samples=5)
        assert len(samples) == 5
        assert all(s in ["A", "B", "C"] for s in samples if s is not None)

    def test_sample_numeric(self):
        """Test sampling from numeric distribution."""
        data = pd.DataFrame({"value": [10.0, 20.0, 30.0]})
        sampler = DistributionSampler()
        sampler.learn_from_data(data, "value")
        samples = sampler.sample("value", n_samples=5)
        assert len(samples) == 5

    def test_sample_unseen_column(self):
        """Test sampling from unseen column returns None."""
        data = pd.DataFrame({"category": ["A", "B"]})
        sampler = DistributionSampler()
        samples = sampler.sample("unseen", n_samples=3)
        assert all(s is None for s in samples)

    def test_sample_with_random_state(self):
        """Test reproducible sampling with random state."""
        data = pd.DataFrame({"category": ["A", "B", "C"]})
        sampler = DistributionSampler()
        sampler.learn_from_data(data, "category", categorical_columns=["category"])
        rng1 = np.random.default_rng(42)
        samples1 = sampler.sample("category", n_samples=5, rng=rng1)
        rng2 = np.random.default_rng(42)
        samples2 = sampler.sample("category", n_samples=5, rng=rng2)
        assert samples1 == samples2

    def test_sample_with_null_probability(self):
        """Test sampling respects null probability."""
        data = pd.DataFrame({"value": [1.0, 2.0, None, None]})
        sampler = DistributionSampler()
        sampler.learn_from_data(data, "value")
        # Should have ~50% nulls
        samples = sampler.sample("value", n_samples=100)
        null_count = sum(1 for s in samples if s is None)
        assert 30 < null_count < 70

    def test_correlations_dict_exists(self):
        """Test correlations dictionary exists."""
        data = pd.DataFrame({"value1": [1.0, 2.0], "value2": [3.0, 4.0]})
        sampler = DistributionSampler()
        sampler._compute_correlations(data, categorical_columns=[])
        assert hasattr(sampler, "correlations")
