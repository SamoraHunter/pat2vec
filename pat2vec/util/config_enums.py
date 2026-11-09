"""Configuration mode definitions for pat2vec."""

from enum import Enum


class DeploymentMode(Enum):
    """Simplified deployment modes.

    Replaces the confusing multiple bool flags (testing, testing_elastic, dummy_medcat_model)
    with a single clear mode selection.
    """

    DEVELOPMENT = "development"
    STAGING = "staging"
    PRODUCTION = "production"


class StorageBackend(Enum):
    """Storage backend options."""

    DATABASE = "database"
    FILESYSTEM = "filesystem"
    # Backward compatibility alias
    FILE = "file"

    @classmethod
    def has_value(cls, value: str) -> bool:
        return value in {member.value for member in cls}


def deployment_mode_from_flags(
    testing: bool = False,
    testing_elastic: bool = False,
    dummy_medcat_model: bool = False,
) -> DeploymentMode:
    """Convert old flag values to new mode enum.

    Args:
        testing: If True, using test/dummy data
        testing_elastic: If True, testing with Elasticsearch

    Returns:
        Appropriate DeploymentMode based on flags

    """
    if not testing:
        return DeploymentMode.PRODUCTION
    if testing and testing_elastic:
        return DeploymentMode.STAGING
    return DeploymentMode.DEVELOPMENT


def mode_to_flags(mode: DeploymentMode) -> dict:
    """Convert DeploymentMode back to flag dictionary.

    Args:
        mode: The deployment mode

    Returns:
        Dictionary of boolean flags for backward compatibility

    """
    if mode == DeploymentMode.PRODUCTION:
        return {"testing": False, "testing_elastic": False}
    if mode == DeploymentMode.STAGING:
        return {"testing": True, "testing_elastic": True}
    # DEVELOPMENT
    return {"testing": True, "testing_elastic": False}
