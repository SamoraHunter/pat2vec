import logging
import os
import sys
from pathlib import Path
from typing import Any, Union

logger = logging.getLogger(__name__)

try:
    from medcat.cat import CAT

    MEDCAT_AVAILABLE = True
except ImportError as e:
    MEDCAT_AVAILABLE = False
    logger.error(f"MedCAT is NOT available: {e}")
    CAT = None

from pat2vec.util.get_dummy_data_medcat_annotation import dummy_CAT


def _detect_cuda_failure(error_msg: str) -> bool:
    """Check if error indicates CUDA device issue."""
    error_lower = str(error_msg).lower()
    cuda_patterns = [
        "torch.cuda.device_count",
        "deserialize object on cuda",
        "device but torch.cuda",
        "gpu",
    ]
    return any(kw in error_lower for kw in cuda_patterns)


def get_cat(config_obj: Any) -> Union["CAT", dummy_CAT] | None:  # type: ignore
    """Loads and returns a MedCAT model instance based on configuration.

    This function determines which MedCAT model to load based on the provided

    configuration object. It supports several loading strategies:

    1.  **Dummy Model**: If `config_obj.testing` and `config_obj.dummy_medcat_model`
        are `True`, it returns a `dummy_CAT` instance for testing without a real model.
    2.  **Automatic Path Detection**: If `config_obj.override_medcat_model_path` is
        set to "auto", it searches `sys.path` for a `medcat_models` directory and
        loads the first `.zip` model pack found.
    3.  **Explicit Path**: It checks for a model path in this order:
        a.  `medcat_path` variable imported from a local `paths.py` file.
        b.  `config_obj.override_medcat_model_path`.
    4.  **No Model**: If `config_obj.medcat` is `False`, it returns `None`.

    Args:
    ----
        config_obj: The configuration object containing settings like `testing`,
            `medcat`, and model paths.

    Returns:
    -------
        An instance of a MedCAT `CAT` object, a `dummy_CAT` object for testing,
        or `None` if MedCAT processing is disabled.

    Raises:
    ------
        ValueError: If MedCAT is enabled but no valid model path can be found.
        RuntimeError: If MedCAT is enabled but the library fails to load or the
            model fails to load (hard failure with detailed debugging info).

    """
    logger.debug(
        f"Config-{config_obj.config_id} - testing: {config_obj.testing}, medcat: {config_obj.medcat}, dummy_medcat_model: {config_obj.dummy_medcat_model}",
    )
    logger.debug(f"Override MedCAT model path: {config_obj.override_medcat_model_path}")

    if config_obj.verbosity >= 1:
        logger.info(
            f"[Config-{config_obj.config_id}] Override MedCAT model path: {config_obj.override_medcat_model_path}",
        )

    if config_obj.testing:
        if config_obj.dummy_medcat_model:
            logger.info("Returning dummy_CAT for testing.")
            return dummy_CAT()

    model_path = None

    if config_obj.medcat:
        logger.debug("MedCAT is enabled in configuration")

        if not MEDCAT_AVAILABLE:
            error_msg = (
                f"CRITICAL [Config-{config_obj.config_id}]: MedCAT library is NOT available but 'medcat=True' in configuration.\n"
                f"  - MedCAT import failed with error (see above)\n"
                f"  - testing: {config_obj.testing}\n"
                f"  - medcat: {config_obj.medcat}\n"
                f"  - dummy_medcat_model: {config_obj.dummy_medcat_model}\n"
                "  - Solution: Install MedCAT or set medcat=False / dummy_medcat_model=True for testing.\n"
                "  - This is a hard failure - program cannot continue."
            )
            logger.critical(error_msg)
            raise RuntimeError(error_msg)

        medcat_path = None

        # Check if the file exists
        if os.path.exists("paths.py") and config_obj.override_medcat_model_path is None:
            if config_obj.verbosity >= 1:
                logger.info("paths.py file found, importing medcat_path...")
            # If the file exists, try to import the variable
            try:
                from paths import medcat_path

                logger.info(
                    "Variable 'medcat_path' imported successfully from 'paths.py' file.",
                )
                # Now you can use medcat_path variable here
                logger.info(f"medcat_path from paths.py: {medcat_path}")
            except ImportError:
                logger.error(
                    "Error: Could not import 'medcat_path' from 'paths.py' file.",
                )
        else:
            logger.info("The 'paths.py' file does not exist or is being overridden.")

        path_found = False

        if config_obj.override_medcat_model_path == "auto":
            if config_obj.verbosity >= 1:
                logger.info(
                    "override_medcat_model_path is set to 'auto'. Searching sys.path.",
                )
            # Search for 'medcat_models/' in each directory in sys.path
            for directory in sys.path:
                medcat_models_path = os.path.join(directory, "medcat_models")
                if os.path.exists(medcat_models_path):
                    files_in_dir = [
                        entry.name for entry in Path(medcat_models_path).iterdir()
                    ]
                    zip_files = [file for file in files_in_dir if file.endswith(".zip")]
                    if zip_files:
                        model_path = os.path.join(medcat_models_path, zip_files[0])
                    else:
                        # Handle case where no zip files are found
                        logger.warning(f"No .zip files found in {medcat_models_path}.")
                else:
                    # Handle case where medcat_models_path doesn't exist
                    logger.debug(f"Path does not exist: {medcat_models_path}")
                if model_path:
                    path_found = True  # type: ignore
                    break  # type: ignore
            else:
                logger.warning(
                    "Directory 'medcat_models/' not found in any directory in sys.path.",  # type: ignore
                )

        if not path_found:
            if medcat_path is not None or medcat_path == "auto":
                model_path = medcat_path
            elif config_obj.override_medcat_model_path is not None:
                model_path = config_obj.override_medcat_model_path
            elif config_obj.testing:
                model_path = "medcat_models/medcat_model_pack_422d1d38fc58f158.zip"

        if model_path is not None:
            if config_obj.verbosity > 0:
                logger.info(
                    f"[Config-{config_obj.config_id}] Loading MedCAT model from: {model_path}",
                )

            import warnings

            medcat_logger = logging.getLogger("medcat")
            original_level = medcat_logger.level
            medcat_logger.setLevel(logging.ERROR)

            try:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore")
                    return CAT.load_model_pack(model_path)
            except Exception as e:
                error_msg_full = (
                    f"CRITICAL [Config-{config_obj.config_id}]: Failed to load MedCAT model from '{model_path}'.\n"
                    f"  - Error type: {type(e).__name__}\n"
                    f"  - Error message: {e}\n"
                    f"  - Full path exists check: {os.path.exists(model_path)}\n"
                    f"  - testing: {config_obj.testing}\n"
                    f"  - medcat: {config_obj.medcat}\n"
                    f"  - dummy_medcat_model: {config_obj.dummy_medcat_model}\n"
                )

                if _detect_cuda_failure(e):
                    backup_env = os.environ.get("CUDA_VISIBLE_DEVICES", None)

                    logger.warning(
                        f"[Config-{config_obj.config_id}] Detected GPU-related error during MedCAT model loading. "
                        "The model package may have been saved with CUDA-specific metadata that cannot be loaded in CPU-only mode.",
                    )

                    if backup_env is not None:
                        os.environ["CUDA_VISIBLE_DEVICES"] = backup_env
                    logger.warning(
                        f"[Config-{config_obj.config_id}] Continuing without MedCAT. "
                        "NLP annotation features will not be available. "
                        "Set dummy_medcat_model=True to use a dummy model for testing.",
                    )
                    return None
                error_msg_full += (
                    "  - This is a hard failure - program cannot continue.\n"
                    "  - Solution: Ensure MedCAT model pack exists and is valid, or use dummy_medcat_model=True for testing."
                )
                logger.critical(error_msg_full)
                raise RuntimeError(error_msg_full) from e
            finally:
                medcat_logger.setLevel(original_level)
        # Handle the case where none of the conditions matched
        error_msg = (
            f"No valid model path found in configuration [Config-{config_obj.config_id}].\n"
            f"  - testing: {config_obj.testing}\n"
            f"  - medcat: {config_obj.medcat}\n"
            f"  - dummy_medcat_model: {config_obj.dummy_medcat_model}\n"
            f"  - override_medcat_model_path: {config_obj.override_medcat_model_path}\n"
            "  - This is a hard failure - program cannot continue.\n"
            "  - Solution: Provide a valid MedCAT model path or use dummy_medcat_model=True for testing."
        )
        logger.critical(error_msg)
        raise ValueError(error_msg)
    return None
