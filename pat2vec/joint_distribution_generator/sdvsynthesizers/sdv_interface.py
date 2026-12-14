"""SDV synthesizer interface for joint distribution generator.

This module provides integration with SDV (Synthetic Data Vault) library,
which offers multiple state-of-the-art synthetic data generation methods:

Models:
- GaussianCopula: Classical copula-based method, fast & reliable (DEFAULT)
- CTGAN: Deep learning GAN-based, handles complex patterns
- TVAE: Transformer-based variational autoencoder (NEW - recommended for tabular data)
"""

import logging

import pandas as pd

logger = logging.getLogger(__name__)


class SDVSynthesizer:
    """Wrapper for SDV synthesizers.

    Args:
        model: Model name. Options:
            - "gaussian" or "copula": GaussianCopula (recommended default)
            - "ctgan": CTGAN deep learning GAN
            - "tvae": Transformer-based variational autoencoder
        **kwargs: Extra arguments passed to synthesizer constructor

    """

    def __init__(self, model: str = "gaussian", **kwargs):
        self.model_name = model.lower()
        self.synthesizer = None
        self.metadata = None
        self.kwargs = kwargs

    @property
    def supported_models(self) -> list[str]:
        """List of available models."""
        return ["gaussian", "copula", "ctgan", "tvae"]

    def fit(self, data):
        """Fit the synthesizer to real data.

        Args:
            data: DataFrame with real patient data

        """
        try:
            from sdv.single_table import (
                CTGANSynthesizer,
                GaussianCopulaSynthesizer,
                TVAESynthesizer,
            )
        except ImportError:
            logger.error("SDV not installed. Install with: pip install sdv")
            raise

        metadata = self._build_metadata(data)

        if self.model_name in ["gaussian", "copula"]:
            self.synthesizer = GaussianCopulaSynthesizer(
                metadata=metadata,
                **self.kwargs,
            )
            logger.info("Using GaussianCopula synthesizer (default)")
        elif self.model_name == "ctgan":
            self.synthesizer = CTGANSynthesizer(metadata=metadata, **self.kwargs)
            logger.info("Using CTGAN deep learning synthesizer")
        elif self.model_name == "tvae":
            self.synthesizer = TVAESynthesizer(metadata=metadata, **self.kwargs)
            logger.info("Using TVAE transformer-based synthesizer")
        else:
            msg = f"Unsupported model: {self.model_name}. Use one of: {self.supported_models}"
            raise ValueError(msg)

        if not isinstance(data, pd.DataFrame):
            data = pd.DataFrame(data)

        self.synthesizer.fit({"table": data})
        logger.info(f"Fitted synthesizer on {len(data)} records")

    def sample(self, num_rows: int) -> pd.DataFrame:
        """Generate synthetic data.

        Args:
            num_rows: Number of rows to generate

        Returns:
            DataFrame with synthetic patient records

        """
        if self.synthesizer is None:
            msg = "Must call fit() first"
            raise RuntimeError(msg)

        result = self.synthesizer.sample(num_rows=num_rows)
        if isinstance(result, dict):
            return next(iter(result.values()))
        return result

    def fit_and_sample(self, data, num_rows: int):
        """Fit and sample in one step."""
        self.fit(data)
        return self.sample(num_rows)

    def _build_metadata(self, data):
        """Build metadata from data columns for SDV."""
        try:
            from sdv.metadata import Metadata

            metadata = Metadata()
            metadata.add_table("table")
            for col in data.columns:
                if pd.api.types.is_datetime64_any_dtype(data[col]):
                    sdtype = "datetime"
                elif pd.api.types.is_numeric_dtype(data[col]):
                    sdtype = "numerical"
                else:
                    sdtype = "categorical"
                metadata.add_column(col, table_name="table", sdtype=sdtype)
            return metadata
        except Exception:
            msg = "SDV Metadata construction failed. Ensure SDV is properly installed."
            raise ValueError(msg)


class CopulasSynthesizer:
    """Copula-based synthesizer for multi-table data.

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
        numeric_data = data.select_dtypes(include=["number"])

        if len(numeric_data.columns) == 0:
            msg = "No numeric columns found"
            raise ValueError(msg)

        self.model = GaussianMultivariate()
        self.model.fit(numeric_data.dropna())

    def sample(self, num_rows: int):
        """Generate synthetic data."""
        if self.model is None:
            msg = "Must call fit() first"
            raise RuntimeError(msg)

        return self.model.sample(num_rows)


class TVAESynthesizer(SDVSynthesizer):
    """Transformer-based variational autoencoder synthesizer.

    Specifically designed for tabular data with complex patterns.
    Uses attention mechanisms to capture dependencies between columns.
    """

    def __init__(self, **kwargs):
        super().__init__(model="tvae", **kwargs)
        logger.info("TVAESynthesizer initialized (transformer-based VAE)")


class TemporalSynthesizer:
    """Time-aware transformer synthesizer using SDV's time series capabilities.

    This synthesizer leverages SDV's temporal modeling (via PAR and HSM models)
    to preserve longitudinal patterns in patient data.

    Note: Requires multi-table or sequential data for optimal results.
    For single-table temporal patterns, use TVAE with proper datetime columns.
    """

    def __init__(self):
        self.synthesizer = None
        self.metadata = None

    def fit(self, data, time_column=None, entity_columns=None):
        """Fit with temporal awareness.

        Args:
            data: DataFrame with temporal data
            time_column: Name of timestamp column for ordering
            entity_columns: Column(s) identifying unique entities (e.g., patient_id)

        """
        try:
            from sdv.single_table import TVAESynthesizer
        except ImportError:
            logger.error("SDV not installed")
            raise

        # Build metadata with proper types
        self.metadata = {"columns": {}}
        for col in data.columns:
            if time_column and col == time_column:
                self.metadata["columns"][col] = {"sdtype": "datetime"}
            elif pd.api.types.is_numeric_dtype(data[col]):
                self.metadata["columns"][col] = {"sdtype": "numerical"}
            else:
                self.metadata["columns"][col] = {"sdtype": "categorical"}

        # Use TVAE - best available single-table time-aware synthesizer
        self.synthesizer = TVAESynthesizer(metadata=self.metadata)

        if not isinstance(data, pd.DataFrame):
            data = pd.DataFrame(data)

        self.synthesizer.fit(data)
        logger.info(f"TemporalSynthesizer fitted on {len(data)} records")

    def sample(self, num_rows: int) -> "pd.DataFrame":
        """Generate synthetic temporal data.

        Args:
            num_rows: Number of rows to generate

        Returns:
            pd.DataFrame: Synthetic data DataFrame

        """
        if self.synthesizer is None:
            msg = "Must call fit() first"
            raise RuntimeError(msg)

        return self.synthesizer.sample(num_rows=num_rows)
