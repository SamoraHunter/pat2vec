"""Copula synthesizer for multi-table data."""

import logging

import pandas as pd

logger = logging.getLogger(__name__)


class CopulasSynthesizer:
    """Copula-based synthesizer.

    Requires: pip install copulas
    """

    def __init__(self):
        self.model = None
        self.columns = None

    def fit(self, data):
        """Fit copula model to data."""
        try:
            from copulas.multivariate import GaussianMultivariate
        except ImportError:
            logger.error("copulas not installed")
            raise

        if not isinstance(data, pd.DataFrame):
            data = pd.DataFrame(data)

        self.columns = data.columns.tolist()
        numeric_data = data.select_dtypes(include=["number"]).dropna()

        if len(numeric_data.columns) == 0:
            msg = "No numeric columns found"
            raise ValueError(msg)

        self.model = GaussianMultivariate()
        self.model.fit(numeric_data)

    def sample(self, num_rows: int):
        """Generate synthetic data."""
        if self.model is None:
            msg = "Must call fit() first"
            raise RuntimeError(msg)

        return self.model.sample(num_rows)
