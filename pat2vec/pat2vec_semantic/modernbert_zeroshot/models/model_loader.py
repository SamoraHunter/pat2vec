#!/usr/bin/env python3
"""Model loading and configuration for ModernBERT zero-shot classification."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

os.environ["TORCH_COMPILE_DISABLE"] = "1"
os.environ["TORCHDYNAMO_DISABLE"] = "1"

os.environ["TORCH_COMPILE_DISABLE"] = "1"
os.environ["TORCHDYNAMO_DISABLE"] = "1"

MODEL_NAME = "MoritzLaurer/ModernBERT-large-zeroshot-v2.0"


def get_device() -> int:
    """Detect available computation device."""
    try:
        import torch

        if torch.cuda.is_available():
            logger.info("CUDA detected, using GPU for ModernBERT")
            return 0
    except ImportError:
        pass
    logger.info("Using CPU for ModernBERT (GPU not available)")
    return -1


def _find_local_model() -> Path | None:
    """Search for a valid local model directory (ignoring broken symlinks)."""
    from tqdm import tqdm

    parents = Path(__file__).resolve().parents
    project_roots = [Path.cwd()]
    if len(parents) > 4:
        project_roots.append(parents[4])
    elif len(parents) > 0:
        project_roots.append(parents[-1])

    possible_paths = [
        "models/MoritzLaurer/ModernBERT-large-zeroshot-v2.0",
        "models/modernbert",
    ]

    logger.debug(
        f"Searching for local model in project roots: {[str(p) for p in project_roots]}",
    )

    for root in tqdm(
        project_roots,
        desc="Searching for local model",
        leave=False,
    ):
        for path_str in possible_paths:
            candidate = root / path_str
            if (
                candidate.exists()
                and candidate.is_dir()
                and (candidate / "config.json").is_file()
            ):
                resolved = candidate.resolve()
                logger.info(f"Found local ModernBERT model at: {resolved}")
                return resolved

    hf_cache = Path.home() / ".cache" / "huggingface" / "hub"
    if not hf_cache.is_dir():
        logger.debug("HF cache directory not found")
        return None

    logger.debug(f"Searching HF cache for ModernBERT models at: {hf_cache}")
    snapshots = list(hf_cache.glob("models--*ModernBERT*"))
    logger.debug(f"Found {len(snapshots)} potential model directories in HF cache")

    for snapshot_dir in tqdm(
        snapshots,
        desc="Checking HF cache models",
        leave=False,
    ):
        snapshots_root = snapshot_dir / "snapshots"
        if not snapshots_root.is_dir():
            continue
        for snapshot in snapshots_root.iterdir():
            if (
                snapshot.exists()
                and snapshot.is_dir()
                and (snapshot / "config.json").is_file()
            ):
                resolved = snapshot.resolve()
                logger.info(f"Found ModernBERT model in HF cache: {resolved}")
                return resolved

    logger.debug("No valid local model found")
    return None


def _build_pipeline(
    model_source: str,
    device: int,
    cache_dir: str | Path | None = None,
    local_files_only: bool = True,
) -> Any:
    """Instantiate zero-shot pipeline with explicit local/Hub control."""
    from transformers import pipeline

    model_kwargs: dict[str, Any] = {"local_files_only": local_files_only}
    if cache_dir is not None:
        model_kwargs["cache_dir"] = str(cache_dir)

    return pipeline(
        task="zero-shot-classification",
        model=model_source,
        device=device,
        model_kwargs=model_kwargs,
    )


def load_classifier_model(
    model_name: str = MODEL_NAME,
    cache_dir: str | Path | None = None,
    model_path: Path | str | None = None,
) -> Any:
    """Load ModernBERT zero-shot classification pipeline.

    - If `model_path` is provided: loads strictly from disk (`local_files_only=True`).
      Raises immediately if missing, broken symlink, or missing `config.json`.
    - If `model_path` is None: checks local/HF cache (`local_files_only=True`), and
      only downloads from Hugging Face Hub if no valid local model exists.
    """
    try:
        import transformers  # noqa: F401
    except ImportError as e:
        msg = (
            "transformers package required. Install with: "
            "pip install -U transformers torch accelerate"
        )
        raise ImportError(msg) from e

    logger.info(f"Loading ModernBERT model: {model_name}")
    device = get_device()

    if cache_dir is not None:
        os.environ["HF_HOME"] = str(cache_dir)

    if model_path is not None:
        raw_path = Path(model_path).expanduser()
        if raw_path.is_symlink() and not raw_path.exists():
            try:
                target = raw_path.readlink(raw_path)
            except OSError:
                target = "<unknown>"
            msg = (
                f"Model path is a broken symlink: {raw_path} -> {target}. "
                "Update the symlink to point to the real model directory or pass the real path."
            )
            raise FileNotFoundError(msg)

        if not raw_path.exists():
            msg = f"Model path does not exist: {raw_path}"
            raise FileNotFoundError(msg)

        resolved_path = raw_path.resolve()
        if not resolved_path.is_dir():
            msg = f"Model path is not a directory: {resolved_path}"
            raise NotADirectoryError(msg)

        config_json = resolved_path / "config.json"
        if not config_json.is_file():
            msg = f"config.json not found in model directory: {resolved_path}"
            raise FileNotFoundError(msg)

        logger.info(f"Loading ModernBERT from local path: {resolved_path}")
        try:
            classifier = _build_pipeline(
                model_source=str(resolved_path),
                device=device,
                cache_dir=cache_dir,
                local_files_only=True,
            )
            logger.info("ModernBERT model loaded successfully")
            return classifier
        except Exception as e:
            msg = f"Failed to load ModernBERT from local path '{resolved_path}': {e}"
            raise RuntimeError(msg) from e

    logger.info("Searching for local model...")
    local_model = _find_local_model()
    if local_model is not None:
        logger.info(f"Loading ModernBERT from local cache/directory: {local_model}")
        try:
            classifier = _build_pipeline(
                model_source=str(local_model),
                device=device,
                cache_dir=cache_dir,
                local_files_only=True,
            )
            logger.info("ModernBERT model loaded successfully")
            return classifier
        except Exception as e:
            msg = f"Failed to load local ModernBERT from '{local_model}': {e}"
            raise RuntimeError(msg) from e

    logger.info(
        f"No local ModernBERT found; loading from Hugging Face Hub: {model_name}",
    )
    try:
        classifier = _build_pipeline(
            model_source=model_name,
            device=device,
            cache_dir=cache_dir,
            local_files_only=False,
        )
        logger.info("ModernBERT model loaded successfully")
        return classifier
    except Exception as e:
        msg = f"Failed to load ModernBERT from Hugging Face Hub '{model_name}': {e}"
        raise RuntimeError(msg) from e


def get_model_version() -> str:
    """Get the current model version identifier."""
    return MODEL_NAME.rsplit("-", maxsplit=1)[-1]
