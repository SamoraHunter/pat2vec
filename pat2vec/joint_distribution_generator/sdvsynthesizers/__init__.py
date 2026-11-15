"""SDV-based synthesizer integration for joint distribution generator.

This module provides integration with SDV (Synthetic Data Vault) library,
which offers multiple state-of-the-art synthetic data generation methods:

Models:
- GaussianCopula: Classical copula-based method, fast & reliable
- TVAE: Transformer-based variational autoencoder (time-aware)
- CTGAN: Deep learning GAN for complex patterns
- Copulas: Multi-table copula modeling

Temporal Methods:
- TemporalSynthesizer: Time-aware transformer synthesis
"""

from .sdv_interface import (
    CopulasSynthesizer,
    SDVSynthesizer,
    TemporalSynthesizer,
    TVAESynthesizer,
)

__all__ = [
    "CopulasSynthesizer",
    "SDVSynthesizer",
    "TVAESynthesizer",
    "TemporalSynthesizer",
]
