"""Distribution fitter for parametric distribution modeling."""

import logging
from typing import Any

import numpy as np
import pandas as pd
from scipy import stats

logger = logging.getLogger(__name__)


class DistributionFitter:
    """Fits various probability distributions to data and selects the best fit."""

    def __init__(self, data: np.ndarray):
        self.data = data
        self.fitted_distributions: dict[str, dict[str, Any]] = {}
        self.best_fit: dict[str, Any] | None = None

    def fit_all(self) -> dict[str, dict[str, Any]]:
        """Fit multiple distributions and store results."""
        distributions = [
            ("normal", stats.norm),
            ("exponential", stats.expon),
            ("lognorm", stats.lognorm),
            ("gamma", stats.gamma),
            ("beta", stats.beta),
            ("uniform", stats.uniform),
        ]

        for name, dist in distributions:
            try:
                params = self._fit_distribution(dist)
                if params is not None:
                    goodness_of_fit = self._goodness_of_fit(name, dist, params)
                    self.fitted_distributions[name] = {
                        "params": params,
                        "goodness_of_fit": goodness_of_fit,
                    }
            except Exception as e:
                logger.debug(f"Failed to fit {name}: {e}")

        if self.fitted_distributions:
            self.best_fit = min(
                self.fitted_distributions.items(),
                key=lambda x: (
                    x[1]["goodness_of_fit"]
                    if isinstance(x[1]["goodness_of_fit"], float)
                    else float("inf")
                ),
            )

        return self.fitted_distributions

    def _fit_distribution(self, dist) -> tuple | None:
        """Fit a single distribution to the data."""
        try:
            if len(self.data) < 2:
                logger.debug("Insufficient data for distribution fitting")
                return None

            params = dist.fit(self.data)

            # Validate parameters are reasonable
            if any(
                p is None or (isinstance(p, float) and (np.isnan(p) or np.isinf(p)))
                for p in params
            ):
                logger.debug(f"Invalid parameters for distribution: {params}")
                return None

            return params
        except Exception:
            return None

    def _goodness_of_fit(
        self,
        name: str,
        dist,
        params: tuple,
    ) -> float:
        """Compute goodness of fit using Kolmogorov-Smirnov test."""
        try:
            if len(self.data) < 2 or len(params) == 0:
                return float("inf")

            # Check for degenerate distributions (zero variance for normal)
            if name == "normal" and params[1] <= 0:
                return float("inf")

            _ks_stat, p_value = stats.kstest(self.data, name, args=params)

            if pd.isna(p_value) or np.isnan(p_value):
                return float("inf")

            return 1 - p_value
        except Exception:
            return float("inf")

    def sample_from_best_fit(
        self,
        n_samples: int,
        random_state: int | None = None,
    ) -> np.ndarray:
        """Sample from the best-fitting distribution."""
        if not self.fitted_distributions:
            msg = "No distributions fitted. Call fit_all() first."
            raise ValueError(msg)

        if self.best_fit is None:
            msg = "Best fit not determined."
            raise ValueError(msg)

        dist_name, fit_result = self.best_fit
        params = fit_result["params"]

        if len(params) == 0:
            return np.random.normal(0, 1, n_samples)

        rng = np.random.default_rng(random_state)

        if dist_name == "normal":
            mean, std = params[0], params[1]
            if std <= 0:
                return np.full(n_samples, mean)
            return rng.normal(mean, std, n_samples)
        if dist_name == "exponential":
            loc, scale = (
                params[0] if len(params) >= 2 else 0,
                (params[1] if len(params) >= 2 else 1),
            )
            return rng.exponential(scale, n_samples)
        if dist_name == "lognorm":
            shape, loc, scale = (params + (0,) * 3)[:3]
            if shape <= 0:
                return np.full(n_samples, np.exp(loc))
            return stats.lognorm.rvs(
                shape,
                loc=loc,
                scale=scale,
                size=n_samples,
                random_state=rng,
            )
        if dist_name == "beta":
            a, b = params[0], params[1]
            return rng.beta(a, b, n_samples)
        if dist_name == "gamma":
            shape, loc, scale = (params + (0,) * 3)[:3]
            return rng.gamma(shape, scale, n_samples)
        if dist_name == "uniform":
            min_val, max_val = self.data.min(), self.data.max()
            if min_val >= max_val:
                return np.full(n_samples, min_val)
            return rng.uniform(min_val, max_val, n_samples)
        msg = f"Sampling not implemented for {dist_name}"
        raise NotImplementedError(msg)

    def get_distribution_summary(self) -> dict[str, Any]:
        """Get summary of all fitted distributions."""
        if not self.fitted_distributions:
            return {}

        summary = {
            "distributions_fitted": list(self.fitted_distributions.keys()),
            "n_distributions": len(self.fitted_distributions),
        }

        if self.best_fit:
            dist_name, fit_result = self.best_fit
            summary["best_distribution"] = {
                "name": dist_name,
                "score": fit_result["goodness_of_fit"],
                "params": fit_result["params"],
            }

        return summary
